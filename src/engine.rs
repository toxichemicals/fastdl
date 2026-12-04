//! Download engine.
//!
//! * The file is split into many small pieces (1-16 MiB) kept in a queue.
//! * A pool of workers pulls pieces; each piece is one HTTP `Range` request.
//! * A controller measures throughput and hill-climbs the number of active
//!   connections (more connections only while they actually add speed).
//! * "Schedule Pause" = workers finish their current piece, take no new one,
//!   state is saved. Resume (here or on another OS) skips finished pieces.

use crate::meta::{Meta, sanitize_filename};
use anyhow::{Context, Result, anyhow, bail};
use futures_util::StreamExt;
use reqwest::{Client, StatusCode, header};
use std::collections::VecDeque;
use std::io::SeekFrom;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::io::{AsyncSeekExt, AsyncWriteExt, BufWriter};
use tokio::task::JoinSet;

const MAX_WORKERS: usize = 32;
const START_WORKERS: usize = 4;
const MAX_RETRIES: u32 = 6;
const STALL_TIMEOUT: Duration = Duration::from_secs(30);
const TUNE_WINDOW_TICKS: u32 = 3; // seconds per measurement window
const HOLD_WINDOWS: u32 = 10; // windows to stay put after a decision
const WRITE_BUF: usize = 256 * 1024;

/// User-configurable ceiling of simultaneous connections per file (set from the UI).
pub static MAX_CONNS_PER_FILE: AtomicUsize = AtomicUsize::new(16);

pub fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Status {
    Probing,
    Downloading,
    Pausing,
    Paused,
    Completed,
    Failed,
}

impl Status {
    pub fn label(self) -> &'static str {
        match self {
            Status::Probing => "Contacting server...",
            Status::Downloading => "Downloading",
            Status::Pausing => "Pausing (finishing current pieces)...",
            Status::Paused => "Paused",
            Status::Completed => "Completed",
            Status::Failed => "Failed",
        }
    }

    pub fn is_active(self) -> bool {
        matches!(self, Status::Probing | Status::Downloading | Status::Pausing)
    }
}

/// State shared between the engine tasks and the UI.
pub struct Shared {
    pub dir: PathBuf,
    pub name: Mutex<String>,
    pub status: Mutex<Status>,
    pub error: Mutex<Option<String>>,
    pub meta_path: Mutex<Option<PathBuf>>,
    pub total: AtomicU64,
    /// Bytes of finished pieces + bytes of in-flight pieces (can shrink on retry).
    pub downloaded: AtomicU64,
    /// Monotonic count of every byte received (used for speed).
    pub received: AtomicU64,
    pub speed: AtomicU64,
    pub workers_active: AtomicUsize,
    pub workers_target: AtomicUsize,
    pub resumable: AtomicBool,
    pub pause_requested: AtomicBool,
    pub abort: AtomicBool,
}

impl Shared {
    fn new(dir: PathBuf, name: String, status: Status) -> Self {
        Shared {
            dir,
            name: Mutex::new(name),
            status: Mutex::new(status),
            error: Mutex::new(None),
            meta_path: Mutex::new(None),
            total: AtomicU64::new(0),
            downloaded: AtomicU64::new(0),
            received: AtomicU64::new(0),
            speed: AtomicU64::new(0),
            workers_active: AtomicUsize::new(0),
            workers_target: AtomicUsize::new(0),
            resumable: AtomicBool::new(false),
            pause_requested: AtomicBool::new(false),
            abort: AtomicBool::new(false),
        }
    }

    /// A paused entry restored from a state file (used at app start-up).
    pub fn paused_from_meta(meta_path: PathBuf, meta: &Meta) -> Arc<Shared> {
        let dir = meta_path.parent().map(Path::to_path_buf).unwrap_or_default();
        let sh = Shared::new(dir, meta.file_name.clone(), Status::Paused);
        sh.total.store(meta.total_size.unwrap_or(0), Relaxed);
        sh.downloaded.store(meta.done_bytes(), Relaxed);
        sh.resumable.store(true, Relaxed);
        *lock(&sh.meta_path) = Some(meta_path);
        Arc::new(sh)
    }

    pub fn status(&self) -> Status {
        *lock(&self.status)
    }

    fn set_status(&self, s: Status) {
        *lock(&self.status) = s;
    }

    /// Finish the pieces in flight, start no new ones, save state, go to Paused.
    pub fn schedule_pause(&self) {
        self.pause_requested.store(true, Relaxed);
        let mut st = lock(&self.status);
        if *st == Status::Downloading {
            *st = Status::Pausing;
        }
    }

    /// Abort in-flight pieces immediately (they are re-downloaded on resume).
    pub fn stop_now(&self) {
        self.pause_requested.store(true, Relaxed);
        self.abort.store(true, Relaxed);
        let mut st = lock(&self.status);
        if *st == Status::Downloading {
            *st = Status::Pausing;
        }
    }
}

#[derive(Clone)]
pub enum Source {
    New { url: String, dir: PathBuf },
    Resume { meta_path: PathBuf },
}

enum Outcome {
    Completed,
    Paused,
}

/// Spawn a download (new or resumed) on the tokio runtime.
pub fn start(rt: &tokio::runtime::Handle, client: Client, src: Source) -> Arc<Shared> {
    let (dir, label) = match &src {
        Source::New { url, dir } => (dir.clone(), url.clone()),
        Source::Resume { meta_path } => (
            meta_path.parent().map(Path::to_path_buf).unwrap_or_default(),
            meta_path
                .file_stem()
                .map(|s| s.to_string_lossy().into_owned())
                .unwrap_or_default(),
        ),
    };
    let sh = Arc::new(Shared::new(dir, label, Status::Probing));
    if let Source::Resume { meta_path } = &src {
        *lock(&sh.meta_path) = Some(meta_path.clone());
    }
    let task_sh = sh.clone();
    rt.spawn(async move {
        match run(client, src, task_sh.clone()).await {
            Ok(Outcome::Completed) => task_sh.set_status(Status::Completed),
            Ok(Outcome::Paused) => task_sh.set_status(Status::Paused),
            Err(e) => {
                *lock(&task_sh.error) = Some(format!("{e:#}"));
                task_sh.set_status(Status::Failed);
            }
        }
        task_sh.workers_active.store(0, Relaxed);
        task_sh.speed.store(0, Relaxed);
    });
    sh
}

struct Ctx {
    client: Client,
    url: String,
    validator: Option<String>,
    part_path: PathBuf,
    meta_path: Option<PathBuf>,
    sh: Arc<Shared>,
    meta: Mutex<Meta>,
    queue: Mutex<VecDeque<usize>>,
    remaining: AtomicUsize,
    dirty: AtomicBool,
    cap: AtomicUsize,
    n_workers: usize,
    fatal: Mutex<Option<String>>,
    last_backoff: Mutex<Instant>,
}

impl Ctx {
    /// Called on 429 / 5xx / connection errors: shrink the connection cap.
    fn back_off(&self) {
        let mut last = lock(&self.last_backoff);
        if last.elapsed() < Duration::from_secs(2) {
            return;
        }
        *last = Instant::now();
        let cur = self.sh.workers_target.load(Relaxed);
        let lowered = (cur * 3 / 4).max(1);
        self.cap.store(lowered, Relaxed);
        self.sh.workers_target.store(lowered, Relaxed);
    }
}

async fn run(client: Client, src: Source, sh: Arc<Shared>) -> Result<Outcome> {
    let (meta, meta_path, dir) = match src {
        Source::New { url, dir } => {
            let p = probe(&client, &url).await?;
            tokio::fs::create_dir_all(&dir)
                .await
                .context("cannot create download folder")?;
            let name = unique_name(&dir, &p.name);
            let ranged = p.ranges && p.size.is_some();
            let total = p.size.unwrap_or(0);
            let piece_size = (total / 64).clamp(1 << 20, 16 << 20);
            let pieces = if ranged { total.div_ceil(piece_size) as usize } else { 0 };
            let meta = Meta {
                version: Meta::VERSION,
                url,
                file_name: name.clone(),
                total_size: p.size,
                accepts_ranges: ranged,
                etag: p.etag,
                last_modified: p.last_modified,
                piece_size,
                done: vec![false; pieces],
            };
            let part = Meta::part_path(&dir, &name);
            let file = tokio::fs::File::create(&part)
                .await
                .context("cannot create .part file")?;
            if ranged {
                file.set_len(total)
                    .await
                    .context("cannot preallocate file (disk full?)")?;
            }
            drop(file);
            let mp = if ranged {
                let mp = Meta::state_path(&dir, &name);
                meta.save(&mp).await?;
                Some(mp)
            } else {
                None
            };
            (meta, mp, dir)
        }
        Source::Resume { meta_path } => {
            let meta = Meta::load(&meta_path)?;
            let dir = meta_path.parent().map(Path::to_path_buf).unwrap_or_default();
            let p = probe(&client, &meta.url).await?;
            if !p.ranges {
                bail!("the server no longer supports range requests");
            }
            if p.size != meta.total_size {
                bail!("the remote file size changed; it is a different file now");
            }
            if let (Some(a), Some(b)) = (&p.etag, &meta.etag) {
                if a != b {
                    bail!("the remote file changed (ETag differs)");
                }
            }
            let part = Meta::part_path(&dir, &meta.file_name);
            let len = tokio::fs::metadata(&part)
                .await
                .with_context(|| format!("{} is missing next to the state file", part.display()))?
                .len();
            if Some(len) != meta.total_size {
                bail!("the .part file has the wrong size ({len} bytes); copy it again");
            }
            (meta, Some(meta_path), dir)
        }
    };

    let part_path = Meta::part_path(&dir, &meta.file_name);
    *lock(&sh.name) = meta.file_name.clone();
    sh.total.store(meta.total_size.unwrap_or(0), Relaxed);
    sh.resumable.store(meta.accepts_ranges, Relaxed);
    *lock(&sh.meta_path) = meta_path.clone();
    sh.downloaded.store(meta.done_bytes(), Relaxed);
    if sh.pause_requested.load(Relaxed) {
        sh.set_status(Status::Pausing);
    } else {
        sh.set_status(Status::Downloading);
    }

    if !meta.accepts_ranges {
        return single_stream(&client, &meta, &part_path, &sh, &dir).await;
    }

    let pending: VecDeque<usize> = meta
        .done
        .iter()
        .enumerate()
        .filter(|(_, d)| !**d)
        .map(|(i, _)| i)
        .collect();
    let n_workers = MAX_WORKERS.min(pending.len());
    let start_n = START_WORKERS
        .min(MAX_CONNS_PER_FILE.load(Relaxed))
        .min(n_workers)
        .max(1);
    sh.workers_target.store(start_n, Relaxed);

    let ctx = Arc::new(Ctx {
        client,
        url: meta.url.clone(),
        validator: meta.validator(),
        part_path,
        meta_path: meta_path.clone(),
        sh: sh.clone(),
        remaining: AtomicUsize::new(pending.len()),
        queue: Mutex::new(pending),
        meta: Mutex::new(meta),
        dirty: AtomicBool::new(false),
        cap: AtomicUsize::new(MAX_WORKERS),
        n_workers,
        fatal: Mutex::new(None),
        last_backoff: Mutex::new(
            Instant::now()
                .checked_sub(Duration::from_secs(5))
                .unwrap_or_else(Instant::now),
        ),
    });

    if ctx.remaining.load(Relaxed) > 0 {
        let mut set = JoinSet::new();
        for w in 0..ctx.n_workers {
            set.spawn(worker(ctx.clone(), w));
        }
        let tuner = tokio::spawn(controller(ctx.clone()));
        while set.join_next().await.is_some() {}
        tuner.abort();
    }

    // Always persist progress (also after failures, so the user can resume).
    let snapshot = lock(&ctx.meta).clone();
    if let Some(mp) = &ctx.meta_path {
        let _ = snapshot.save(mp).await;
    }
    let fatal = lock(&ctx.fatal).take();
    if let Some(msg) = fatal {
        bail!("{msg}");
    }
    if ctx.remaining.load(Relaxed) == 0 {
        finalize(&dir, &snapshot, ctx.meta_path.as_deref()).await?;
        Ok(Outcome::Completed)
    } else {
        Ok(Outcome::Paused)
    }
}

async fn finalize(dir: &Path, meta: &Meta, meta_path: Option<&Path>) -> Result<()> {
    let part = Meta::part_path(dir, &meta.file_name);
    let dest = dir.join(&meta.file_name);
    tokio::fs::rename(&part, &dest)
        .await
        .context("cannot rename .part file to its final name")?;
    if let Some(mp) = meta_path {
        let _ = tokio::fs::remove_file(mp).await;
    }
    Ok(())
}

// ---------------------------------------------------------------- probing

struct Probe {
    size: Option<u64>,
    ranges: bool,
    etag: Option<String>,
    last_modified: Option<String>,
    name: String,
}

/// `GET` with `Range: bytes=0-0` works on servers that reject HEAD and tells us
/// at once whether ranges are supported (206) and the total size (Content-Range).
async fn probe(client: &Client, url: &str) -> Result<Probe> {
    let resp = client
        .get(url)
        .header(header::RANGE, "bytes=0-0")
        .send()
        .await
        .context("request failed")?;
    let status = resp.status();
    let headers = resp.headers().clone();
    let final_url = resp.url().clone();
    let (size, ranges) = if status == StatusCode::PARTIAL_CONTENT {
        let total = headers
            .get(header::CONTENT_RANGE)
            .and_then(|v| v.to_str().ok())
            .and_then(parse_content_range_total);
        (total, total.is_some())
    } else if status.is_success() {
        (resp.content_length(), false)
    } else {
        bail!("server answered HTTP {status}");
    };
    drop(resp); // closes the connection without reading a possibly huge body

    let from_header = headers
        .get(header::CONTENT_DISPOSITION)
        .and_then(|v| v.to_str().ok())
        .and_then(name_from_disposition);
    let from_url = final_url
        .path_segments()
        .and_then(|mut s| s.next_back())
        .filter(|s| !s.is_empty())
        .map(|s| {
            percent_encoding::percent_decode_str(s)
                .decode_utf8_lossy()
                .into_owned()
        });
    let name = sanitize_filename(&from_header.or(from_url).unwrap_or_default());

    let text = |h: header::HeaderName| {
        headers
            .get(h)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
    };
    Ok(Probe {
        size,
        ranges,
        etag: text(header::ETAG),
        last_modified: text(header::LAST_MODIFIED),
        name,
    })
}

/// "bytes 0-0/12345" -> 12345 ("*" -> None)
fn parse_content_range_total(v: &str) -> Option<u64> {
    v.rsplit('/').next()?.trim().parse().ok()
}

/// "bytes 100-199/1000" -> 100
fn parse_content_range_start(v: &str) -> Option<u64> {
    v.trim()
        .strip_prefix("bytes ")?
        .split('-')
        .next()?
        .trim()
        .parse()
        .ok()
}

fn name_from_disposition(v: &str) -> Option<String> {
    let mut plain = None;
    for part in v.split(';').map(str::trim) {
        let lower = part.to_ascii_lowercase();
        if lower.starts_with("filename*=") {
            let val = part[10..].trim().trim_matches('"');
            let enc = val.rsplit("''").next().unwrap_or(val);
            return Some(
                percent_encoding::percent_decode_str(enc)
                    .decode_utf8_lossy()
                    .into_owned(),
            );
        } else if lower.starts_with("filename=") {
            plain = Some(part[9..].trim().trim_matches('"').to_string());
        }
    }
    plain
}

fn unique_name(dir: &Path, name: &str) -> String {
    let taken = |n: &str| {
        dir.join(n).exists()
            || Meta::state_path(dir, n).exists()
            || Meta::part_path(dir, n).exists()
    };
    if !taken(name) {
        return name.to_string();
    }
    let p = Path::new(name);
    let stem = p
        .file_stem()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| name.to_string());
    let ext = p
        .extension()
        .map(|e| format!(".{}", e.to_string_lossy()))
        .unwrap_or_default();
    (1u32..)
        .map(|i| format!("{stem} ({i}){ext}"))
        .find(|c| !taken(c))
        .unwrap_or_else(|| name.to_string())
}

// ---------------------------------------------------------------- workers

enum PieceError {
    Aborted,
    Retryable(anyhow::Error),
    Fatal(anyhow::Error),
}

async fn worker(ctx: Arc<Ctx>, id: usize) {
    loop {
        if ctx.sh.abort.load(Relaxed) || ctx.sh.pause_requested.load(Relaxed) {
            return;
        }
        if ctx.remaining.load(Relaxed) == 0 {
            return;
        }
        // Parked by the adaptive controller: stay alive but idle.
        if id >= ctx.sh.workers_target.load(Relaxed) {
            tokio::time::sleep(Duration::from_millis(250)).await;
            continue;
        }
        let next = { lock(&ctx.queue).pop_front() };
        let Some(idx) = next else {
            return; // every remaining piece is already in flight elsewhere
        };

        ctx.sh.workers_active.fetch_add(1, Relaxed);
        let res = download_piece(&ctx, idx).await;
        ctx.sh.workers_active.fetch_sub(1, Relaxed);

        match res {
            Ok(()) => {
                {
                    lock(&ctx.meta).done[idx] = true;
                }
                ctx.remaining.fetch_sub(1, Relaxed);
                ctx.dirty.store(true, Relaxed);
            }
            Err(PieceError::Aborted) => return,
            Err(PieceError::Fatal(e)) | Err(PieceError::Retryable(e)) => {
                {
                    let mut f = lock(&ctx.fatal);
                    if f.is_none() {
                        *f = Some(format!("{e:#}"));
                    }
                }
                ctx.sh.abort.store(true, Relaxed); // stop everyone, state gets saved
                return;
            }
        }
    }
}

async fn download_piece(ctx: &Ctx, idx: usize) -> Result<(), PieceError> {
    let mut attempt = 0u32;
    loop {
        match try_piece(ctx, idx).await {
            Ok(()) => return Ok(()),
            Err(PieceError::Retryable(e)) => {
                attempt += 1;
                if attempt > MAX_RETRIES {
                    return Err(PieceError::Fatal(e.context("too many retries")));
                }
                ctx.back_off();
                let delay = Duration::from_millis(500 * 2u64.pow(attempt.min(5)));
                tokio::time::sleep(delay).await;
                if ctx.sh.abort.load(Relaxed) {
                    return Err(PieceError::Aborted);
                }
            }
            Err(other) => return Err(other),
        }
    }
}

fn rollback(ctx: &Ctx, written: u64) {
    ctx.sh.downloaded.fetch_sub(written, Relaxed);
}

async fn try_piece(ctx: &Ctx, idx: usize) -> Result<(), PieceError> {
    use PieceError::*;
    let (start, end) = { lock(&ctx.meta).piece_range(idx) };
    let expected = end - start + 1;

    let mut req = ctx
        .client
        .get(&ctx.url)
        .header(header::RANGE, format!("bytes={start}-{end}"));
    if let Some(v) = &ctx.validator {
        req = req.header(header::IF_RANGE, v.as_str());
    }
    let resp = req.send().await.map_err(|e| Retryable(e.into()))?;

    let status = resp.status();
    if status != StatusCode::PARTIAL_CONTENT {
        return Err(
            if status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
                Retryable(anyhow!("HTTP {status}"))
            } else {
                Fatal(anyhow!(
                    "HTTP {status}: server ignored the range request or the file changed"
                ))
            },
        );
    }
    if let Some(cr) = resp
        .headers()
        .get(header::CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
    {
        if parse_content_range_start(cr) != Some(start) {
            return Err(Fatal(anyhow!("unexpected Content-Range: {cr}")));
        }
    }

    let file = tokio::fs::OpenOptions::new()
        .write(true)
        .open(&ctx.part_path)
        .await
        .map_err(|e| Fatal(anyhow!(e).context("cannot open .part file")))?;
    let mut w = BufWriter::with_capacity(WRITE_BUF, file);
    w.seek(SeekFrom::Start(start))
        .await
        .map_err(|e| Fatal(e.into()))?;

    let mut stream = resp.bytes_stream();
    let mut written = 0u64;
    loop {
        if ctx.sh.abort.load(Relaxed) {
            rollback(ctx, written);
            return Err(Aborted);
        }
        let next = match tokio::time::timeout(STALL_TIMEOUT, stream.next()).await {
            Ok(n) => n,
            Err(_) => {
                rollback(ctx, written);
                return Err(Retryable(anyhow!("connection stalled")));
            }
        };
        let Some(item) = next else { break };
        let chunk = match item {
            Ok(c) => c,
            Err(e) => {
                rollback(ctx, written);
                return Err(Retryable(e.into()));
            }
        };
        let len = chunk.len() as u64;
        if written + len > expected {
            rollback(ctx, written);
            return Err(Fatal(anyhow!("server sent more data than requested")));
        }
        if let Err(e) = w.write_all(&chunk).await {
            rollback(ctx, written);
            return Err(Fatal(anyhow!(e).context("write failed (disk full?)")));
        }
        written += len;
        ctx.sh.downloaded.fetch_add(len, Relaxed);
        ctx.sh.received.fetch_add(len, Relaxed);
    }

    if written != expected {
        rollback(ctx, written);
        return Err(Retryable(anyhow!(
            "short read: got {written} of {expected} bytes"
        )));
    }
    // Data must be on disk before the piece is recorded as done.
    if let Err(e) = w.flush().await {
        rollback(ctx, written);
        return Err(Fatal(e.into()));
    }
    if let Err(e) = w.get_ref().sync_data().await {
        rollback(ctx, written);
        return Err(Fatal(e.into()));
    }
    Ok(())
}

// ------------------------------------------------- adaptive concurrency

/// Hill climbing: add connections while each step gains >10% throughput,
/// fall back to the best count when it doesn't, hold, then re-probe later
/// (conditions change). Never exceeds `cap` (lowered on 429/5xx/errors).
struct Tuner {
    best_speed: f64,
    best_n: usize,
    hold: u32,
}

impl Tuner {
    fn new(start: usize) -> Self {
        Tuner { best_speed: 0.0, best_n: start, hold: 0 }
    }

    fn step(&mut self, speed: f64, cur: usize, cap: usize) -> usize {
        let cap = cap.max(1);
        if cur > cap {
            self.best_n = self.best_n.min(cap);
            return cap;
        }
        if self.hold > 0 {
            if speed < self.best_speed * 0.5 {
                // network conditions changed drastically: start over
                self.hold = 0;
                self.best_speed = speed;
            } else {
                self.hold -= 1;
                if cur == self.best_n {
                    self.best_speed = 0.7 * self.best_speed + 0.3 * speed;
                }
                return self.best_n.min(cap);
            }
        }
        let inc = if cur < 8 { 2 } else { 4 };
        if speed > self.best_speed * 1.10 {
            self.best_speed = speed;
            self.best_n = cur;
            let next = (cur + inc).min(cap);
            if next == cur {
                self.hold = HOLD_WINDOWS;
            }
            next
        } else if cur > self.best_n {
            // the extra connections did not help: go back and hold
            self.hold = HOLD_WINDOWS;
            self.best_n
        } else {
            // steady at best_n: refresh the baseline and probe upwards
            self.best_n = cur;
            self.best_speed = speed;
            let next = (cur + inc).min(cap);
            if next == cur {
                self.hold = HOLD_WINDOWS;
            }
            next
        }
    }
}

async fn controller(ctx: Arc<Ctx>) {
    let first = tokio::time::Instant::now() + Duration::from_secs(1);
    let mut tick = tokio::time::interval_at(first, Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let mut last = ctx.sh.received.load(Relaxed);
    let mut ema = 0.0f64;
    let mut win_bytes = 0u64;
    let mut win_ticks = 0u32;
    let mut seconds = 0u32;
    let mut tuner = Tuner::new(ctx.sh.workers_target.load(Relaxed));

    loop {
        tick.tick().await;
        let now = ctx.sh.received.load(Relaxed);
        let delta = now.saturating_sub(last);
        last = now;
        ema = if ema == 0.0 { delta as f64 } else { 0.6 * ema + 0.4 * delta as f64 };
        ctx.sh.speed.store(ema as u64, Relaxed);

        win_bytes += delta;
        win_ticks += 1;
        if win_ticks >= TUNE_WINDOW_TICKS {
            let speed = win_bytes as f64 / win_ticks as f64;
            win_bytes = 0;
            win_ticks = 0;
            let cur = ctx.sh.workers_target.load(Relaxed);
            let remaining = ctx.remaining.load(Relaxed);
            let paused = ctx.sh.pause_requested.load(Relaxed) || ctx.sh.abort.load(Relaxed);
            // Skip tuning in the tail, where fewer pieces than connections remain.
            if !paused && remaining >= cur {
                let cap = ctx
                    .cap
                    .load(Relaxed)
                    .min(ctx.n_workers)
                    .min(MAX_CONNS_PER_FILE.load(Relaxed));
                let next = tuner.step(speed, cur, cap);
                ctx.sh.workers_target.store(next.clamp(1, ctx.n_workers.max(1)), Relaxed);
            }
        }

        seconds += 1;
        if seconds % 15 == 0 {
            // let the cap recover slowly after a back-off
            let c = ctx.cap.load(Relaxed);
            if c < MAX_WORKERS {
                ctx.cap.store(c + 1, Relaxed);
            }
        }

        if ctx.dirty.swap(false, Relaxed) {
            if let Some(mp) = &ctx.meta_path {
                let snapshot = lock(&ctx.meta).clone();
                let _ = snapshot.save(mp).await;
            }
        }
    }
}

// ------------------------------------------- fallback: no range support

/// Servers without range support (or unknown size) get a single stream.
/// This cannot be resumed, so "Schedule Pause" has no effect and "Stop now" fails the job.
async fn single_stream(
    client: &Client,
    meta: &Meta,
    part: &Path,
    sh: &Shared,
    dir: &Path,
) -> Result<Outcome> {
    let resp = client.get(&meta.url).send().await?.error_for_status()?;
    let file = tokio::fs::File::create(part).await?;
    let mut w = BufWriter::with_capacity(WRITE_BUF, file);
    let mut stream = resp.bytes_stream();
    sh.downloaded.store(0, Relaxed);
    sh.workers_active.store(1, Relaxed);
    sh.workers_target.store(1, Relaxed);

    let mut window_start = Instant::now();
    let mut window_bytes = 0u64;
    loop {
        if sh.abort.load(Relaxed) {
            bail!("stopped; this server does not support resuming, the partial file was kept as .part");
        }
        let next = tokio::time::timeout(STALL_TIMEOUT, stream.next())
            .await
            .map_err(|_| anyhow!("connection stalled"))?;
        let Some(chunk) = next else { break };
        let chunk = chunk?;
        w.write_all(&chunk).await?;
        let len = chunk.len() as u64;
        sh.downloaded.fetch_add(len, Relaxed);
        sh.received.fetch_add(len, Relaxed);
        window_bytes += len;
        let elapsed = window_start.elapsed();
        if elapsed >= Duration::from_secs(1) {
            sh.speed
                .store((window_bytes as f64 / elapsed.as_secs_f64()) as u64, Relaxed);
            window_start = Instant::now();
            window_bytes = 0;
        }
    }
    w.flush().await?;
    w.get_ref().sync_data().await?;
    drop(w);
    tokio::fs::rename(part, dir.join(&meta.file_name)).await?;
    Ok(Outcome::Completed)
}

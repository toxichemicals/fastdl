//! Portable on-disk state. Nothing in here is OS specific: no absolute paths,
//! only a URL, a bare file name and a per-piece completion bitmap. Copy
//! `<name>.part` + `<name>.fastdl` to any OS and the download resumes.

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

pub const STATE_EXT: &str = "fastdl";
const FORMAT_VERSION: u32 = 1;

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Meta {
    pub version: u32,
    pub url: String,
    /// Bare, sanitized file name (valid on Windows, macOS and Linux).
    pub file_name: String,
    pub total_size: Option<u64>,
    pub accepts_ranges: bool,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub piece_size: u64,
    /// One entry per piece, stored in JSON as a string of '0'/'1'.
    #[serde(with = "bits")]
    pub done: Vec<bool>,
}

mod bits {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(v: &[bool], s: S) -> Result<S::Ok, S::Error> {
        let text: String = v.iter().map(|b| if *b { '1' } else { '0' }).collect();
        s.serialize_str(&text)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<bool>, D::Error> {
        let text = String::deserialize(d)?;
        Ok(text.chars().map(|c| c == '1').collect())
    }
}

impl Meta {
    pub const VERSION: u32 = FORMAT_VERSION;

    pub fn piece_count(&self) -> usize {
        self.done.len()
    }

    /// Inclusive byte range of piece `i`.
    pub fn piece_range(&self, i: usize) -> (u64, u64) {
        let total = self.total_size.unwrap_or(0);
        let start = i as u64 * self.piece_size;
        let end = (start + self.piece_size).min(total) - 1;
        (start, end)
    }

    pub fn done_bytes(&self) -> u64 {
        (0..self.done.len())
            .filter(|&i| self.done[i])
            .map(|i| {
                let (s, e) = self.piece_range(i);
                e - s + 1
            })
            .sum()
    }

    /// Value for the `If-Range` header: strong ETag if we have one, else Last-Modified.
    pub fn validator(&self) -> Option<String> {
        match &self.etag {
            Some(tag) if !tag.starts_with("W/") => Some(tag.clone()),
            _ => self.last_modified.clone(),
        }
    }

    pub fn state_path(dir: &Path, name: &str) -> PathBuf {
        dir.join(format!("{name}.{STATE_EXT}"))
    }

    pub fn part_path(dir: &Path, name: &str) -> PathBuf {
        dir.join(format!("{name}.part"))
    }

    /// Atomic save: write a temp file, then rename over the real one.
    pub async fn save(&self, path: &Path) -> Result<()> {
        let json = serde_json::to_vec_pretty(self)?;
        let mut tmp = path.as_os_str().to_owned();
        tmp.push(".tmp");
        let tmp = PathBuf::from(tmp);
        tokio::fs::write(&tmp, json).await.context("writing state file")?;
        tokio::fs::rename(&tmp, path).await.context("replacing state file")?;
        Ok(())
    }

    pub fn load(path: &Path) -> Result<Meta> {
        let bytes = std::fs::read(path).with_context(|| format!("reading {}", path.display()))?;
        let meta: Meta = serde_json::from_slice(&bytes).context("state file is corrupt")?;
        if meta.version != FORMAT_VERSION {
            bail!("unsupported state file version {}", meta.version);
        }
        Ok(meta)
    }
}

/// Make a server-provided name safe on every OS.
pub fn sanitize_filename(raw: &str) -> String {
    let replaced: String = raw
        .chars()
        .map(|c| if c.is_control() || "<>:\"/\\|?*".contains(c) { '_' } else { c })
        .collect();
    let mut s = replaced
        .trim()
        .trim_end_matches(|c: char| c == '.' || c == ' ')
        .to_string();
    if s.is_empty() {
        s = "download".to_string();
    }
    if s.chars().count() > 180 {
        s = s.chars().take(180).collect();
    }
    // Windows reserved device names (CON, NUL, COM1, ...), harmless elsewhere.
    let stem = s.split('.').next().unwrap_or("").to_ascii_uppercase();
    let numbered = stem.len() == 4
        && (stem.starts_with("COM") || stem.starts_with("LPT"))
        && matches!(stem.chars().last(), Some('1'..='9'));
    if matches!(stem.as_str(), "CON" | "PRN" | "AUX" | "NUL") || numbered {
        s.insert(0, '_');
    }
    s
}

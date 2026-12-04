# FastDL

Cross-platform (Windows / Linux / macOS) multi-part downloader in Rust 2024.

    cargo run --release

Needs Rust 1.85+. On Linux, eframe needs the usual windowing libs
(libxkbcommon, libwayland, libx11/xcb, libgl); the folder picker uses the XDG portal.

## Adding many links / multi-part archives
1. Paste links (or any text/HTML containing links) into **Add links**.
2. Pick an extraction rule or write your own regex. The link is taken from the named
   group `(?P<url>...)`, else capture group 1, else the whole match. Presets:
   any http(s) link, archive/media files only, HTML href/src.
3. **Grab links** shows a preview. With *Group multi-part archives* on, these are
   recognised and put in one package each, sorted by part number, with a warning for
   missing parts:
   `name.part01.rar`, `name.7z.001`, `name.rar` + `name.r00 ...`, `name.z01 ... name.zip`.
4. **Add to queue**. *Files at once* limits how many files download in parallel;
   *Connections per file* caps the adaptive connection count of each file.

## How a download works
- File is cut into 1-16 MiB pieces; each piece is one HTTP Range request.
- A controller measures throughput every 3 s and hill-climbs the connection count
  while each step gains >10%, reverts when it doesn't, re-probes periodically.
  429/5xx/errors lower the cap. HTTP/1.1 is forced so each worker has its own TCP connection.
- Pieces are fsync'd before being recorded as done; state is saved atomically.

## Switching OS
1. **Schedule Pause** (per package, or "all"): in-flight pieces finish, nothing new
   starts, everything is saved.
2. Copy the package folder (contains `*.part`, `*.fastdl` and `<package>.fastdlq`),
   or share it with Syncthing/Dropbox/USB.
3. On the other OS: **Open package / .fastdl file...**, pick the `.fastdlq`, press **Resume package**.
The package file lists every URL (including ones not started yet) and has no OS paths.
Files are re-validated against the server (size/ETag) on resume.

## Limits
- Servers without Range support fall back to one stream, which cannot be resumed.
- No auth/cookies/custom headers, checksums or archive extraction yet
  (see `probe()` / `try_piece()` in `src/engine.rs` for where to add headers).

//! Link grabbing: pull URLs out of pasted text with a regex, then group
//! multi-part archives (part1.rar, .zip.001, .r00, .z01 ...) into packages
//! and warn about missing parts.

use regex::{Regex, RegexBuilder};
use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;

/// Built-in extraction rules. A rule's link is, in order of preference:
/// the named group `url`, else capture group 1, else the whole match.
pub const PRESETS: [(&str, &str); 3] = [
    ("Any http(s) link", r#"https?://[^\s<>"'`\\]+"#),
    (
        "Archive / media files only",
        r#"(https?://[^\s<>"'`]+?\.(?:rar|zip|7z|tar|gz|bz2|xz|iso|mkv|mp4|avi|mp3|flac|pdf|exe|r\d{2}|z\d{2}|\d{3})(?:\?[^\s<>"'`]*)?)(?:[\s<>"'`]|$)"#,
    ),
    ("HTML href/src attributes", r#"(?:href|src)\s*=\s*["']([^"']+)["']"#),
];

pub struct GrabbedItem {
    pub url: String,
    pub file_name: String,
}

pub struct GrabbedPackage {
    pub name: String,
    pub items: Vec<GrabbedItem>,
    pub warnings: Vec<String>,
    pub enabled: bool,
}

pub fn extract_urls(text: &str, pattern: &str) -> Result<Vec<String>, regex::Error> {
    let re = RegexBuilder::new(pattern).case_insensitive(true).build()?;
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for caps in re.captures_iter(text) {
        let found = caps
            .name("url")
            .or_else(|| caps.get(1))
            .or_else(|| caps.get(0));
        let Some(m) = found else { continue };
        if let Some(url) = clean_url(m.as_str()) {
            if seen.insert(url.clone()) {
                out.push(url);
            }
        }
    }
    Ok(out)
}

fn clean_url(raw: &str) -> Option<String> {
    let decoded = raw.trim().replace("&amp;", "&");
    let s = decoded.trim_end_matches(|c: char| {
        matches!(c, '.' | ',' | ';' | ':' | '!' | '?' | ')' | ']' | '}' | '>' | '\'' | '"')
    });
    let parsed = reqwest::Url::parse(s).ok()?;
    if parsed.scheme() == "http" || parsed.scheme() == "https" {
        Some(s.to_string())
    } else {
        None
    }
}

pub fn file_name_of(url: &str) -> String {
    reqwest::Url::parse(url)
        .ok()
        .and_then(|u| u.path_segments().and_then(|mut s| s.next_back().map(str::to_owned)))
        .map(|s| percent_encoding::percent_decode_str(&s).decode_utf8_lossy().into_owned())
        .unwrap_or_default()
}

// ------------------------------------------------------ part detection

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// name.part01.rar, name.7z.001
    Numbered,
    /// name.rar + name.r00, name.r01 ...
    RarVol,
    /// name.z01, name.z02 ... + name.zip (last)
    ZipVol,
}

const ZIP_MAIN: u32 = 10_000;

fn build(p: &str) -> Regex {
    RegexBuilder::new(p)
        .case_insensitive(true)
        .build()
        .expect("built-in regex is valid")
}

static RULES: LazyLock<Vec<(Regex, Kind)>> = LazyLock::new(|| {
    vec![
        (
            build(r"^(?P<base>.+?)[._\- ]?(?:part|pt)(?P<n>\d{1,4})(?P<ext>\.[a-z0-9]{2,5})$"),
            Kind::Numbered,
        ),
        (build(r"^(?P<base>.+)\.(?P<n>\d{3})$"), Kind::Numbered),
        (build(r"^(?P<base>.+)\.r(?P<n>\d{2})$"), Kind::RarVol),
        (build(r"^(?P<base>.+)\.z(?P<n>\d{2})$"), Kind::ZipVol),
    ]
});
static MAIN_RAR: LazyLock<Regex> = LazyLock::new(|| build(r"^(?P<base>.+)\.rar$"));
static MAIN_ZIP: LazyLock<Regex> = LazyLock::new(|| build(r"^(?P<base>.+)\.zip$"));

/// -> (group key, part index, kind, display name)
fn detect(name: &str) -> Option<(String, u32, Kind, String)> {
    for (re, kind) in RULES.iter() {
        if let Some(c) = re.captures(name) {
            let base = c["base"].to_string();
            let n: u32 = c["n"].parse().ok()?;
            let lower = base.to_lowercase();
            return Some(match kind {
                Kind::Numbered => {
                    let ext = c.name("ext").map(|m| m.as_str().to_lowercase()).unwrap_or_default();
                    (format!("n|{lower}{ext}"), n, *kind, base)
                }
                Kind::RarVol => (format!("r|{lower}"), n + 1, *kind, base),
                Kind::ZipVol => (format!("z|{lower}"), n, *kind, base),
            });
        }
    }
    if let Some(c) = MAIN_RAR.captures(name) {
        let base = c["base"].to_string();
        return Some((format!("r|{}", base.to_lowercase()), 0, Kind::RarVol, base));
    }
    if let Some(c) = MAIN_ZIP.captures(name) {
        let base = c["base"].to_string();
        return Some((format!("z|{}", base.to_lowercase()), ZIP_MAIN, Kind::ZipVol, base));
    }
    None
}

fn gaps(kind: Kind, idxs: &[u32]) -> Vec<String> {
    let mut out = Vec::new();
    match kind {
        Kind::Numbered => {
            let max = idxs.last().copied().unwrap_or(0);
            if max <= 5000 {
                for i in 1..=max {
                    if !idxs.contains(&i) {
                        out.push(format!("part {i}"));
                    }
                }
            }
        }
        Kind::RarVol => {
            let max = idxs.last().copied().unwrap_or(0);
            for i in 0..=max {
                if !idxs.contains(&i) {
                    out.push(if i == 0 { ".rar".to_string() } else { format!(".r{:02}", i - 1) });
                }
            }
        }
        Kind::ZipVol => {
            let max = idxs.iter().copied().filter(|&i| i < ZIP_MAIN).max().unwrap_or(0);
            for i in 1..=max {
                if !idxs.contains(&i) {
                    out.push(format!(".z{i:02}"));
                }
            }
            if !idxs.contains(&ZIP_MAIN) {
                out.push(".zip (last volume)".to_string());
            }
        }
    }
    if out.len() > 10 {
        out.truncate(10);
        out.push("...".to_string());
    }
    out
}

/// Group URLs into packages. Sets of 2+ matching parts become one package named
/// after the archive; everything else lands in one package called `fallback_name`.
pub fn group(urls: Vec<String>, auto_group: bool, fallback_name: &str) -> Vec<GrabbedPackage> {
    struct G {
        display: String,
        kind: Kind,
        members: Vec<(u32, GrabbedItem)>,
    }

    let mut order: Vec<String> = Vec::new();
    let mut groups: HashMap<String, G> = HashMap::new();
    let mut singles: Vec<GrabbedItem> = Vec::new();

    for url in urls {
        let file_name = file_name_of(&url);
        let detected = if auto_group { detect(&file_name) } else { None };
        let item = GrabbedItem { url, file_name };
        match detected {
            Some((key, idx, kind, display)) => {
                if !groups.contains_key(&key) {
                    order.push(key.clone());
                    let display = display
                        .trim_end_matches(|c: char| matches!(c, '.' | '_' | '-' | ' '))
                        .to_string();
                    groups.insert(key.clone(), G { display, kind, members: Vec::new() });
                }
                if let Some(g) = groups.get_mut(&key) {
                    g.members.push((idx, item));
                }
            }
            None => singles.push(item),
        }
    }

    let mut packages = Vec::new();
    for key in order {
        let Some(mut g) = groups.remove(&key) else { continue };
        if g.members.len() < 2 {
            singles.extend(g.members.into_iter().map(|(_, it)| it));
            continue;
        }
        g.members.sort_by_key(|(i, _)| *i);
        let before = g.members.len();
        g.members.dedup_by_key(|(i, _)| *i);
        let after = g.members.len();
        let idxs: Vec<u32> = g.members.iter().map(|(i, _)| *i).collect();

        let mut warnings = Vec::new();
        let missing = gaps(g.kind, &idxs);
        if !missing.is_empty() {
            warnings.push(format!("Missing: {}", missing.join(", ")));
        }
        if before != after {
            warnings.push(format!("{} duplicate part(s) ignored", before - after));
        }
        packages.push(GrabbedPackage {
            name: if g.display.is_empty() { "Archive".to_string() } else { g.display },
            items: g.members.into_iter().map(|(_, it)| it).collect(),
            warnings,
            enabled: true,
        });
    }

    if !singles.is_empty() {
        let name = if fallback_name.is_empty() { "Links" } else { fallback_name };
        packages.push(GrabbedPackage {
            name: name.to_string(),
            items: singles,
            warnings: Vec::new(),
            enabled: true,
        });
    }
    packages
}

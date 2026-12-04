mod engine;
mod links;
mod meta;

use eframe::egui;
use engine::{Shared, Source, Status, lock};
use links::GrabbedPackage;
use meta::{Meta, sanitize_filename};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

const QUEUE_EXT: &str = "fastdlq";

fn main() -> Result<(), eframe::Error> {
    // The runtime must outlive the UI loop; the UI only holds a Handle.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("failed to start tokio runtime");
    let handle = rt.handle().clone();

    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default().with_inner_size([1000.0, 720.0]),
        ..Default::default()
    };
    eframe::run_native(
        "FastDL",
        options,
        Box::new(move |_cc| Ok(Box::new(App::new(handle)))),
    )
}

// ------------------------------------------------ portable package file

/// `<package>.fastdlq`: lives next to the downloaded data, has no OS paths.
/// Copy the folder to another OS and open this file there.
#[derive(Serialize, Deserialize)]
struct PackageFile {
    version: u32,
    name: String,
    items: Vec<ItemFile>,
}

#[derive(Serialize, Deserialize)]
struct ItemFile {
    url: String,
    /// Final file name, once the server told us (links a URL to its .part/.fastdl files).
    file_name: Option<String>,
    done: bool,
}

// ------------------------------------------------------------ data model

enum Item {
    Queued { url: String },
    Live { url: String, shared: Arc<Shared>, held: bool },
    Done { url: String, file_name: String },
}

impl Item {
    fn url(&self) -> &str {
        match self {
            Item::Queued { url } | Item::Live { url, .. } | Item::Done { url, .. } => url.as_str(),
        }
    }

    fn is_active(&self) -> bool {
        matches!(self, Item::Live { shared, .. } if shared.status().is_active())
    }

    fn is_finished(&self) -> bool {
        match self {
            Item::Queued { .. } => false,
            Item::Done { .. } => true,
            Item::Live { shared, .. } => shared.status() == Status::Completed,
        }
    }

    fn fraction(&self) -> f32 {
        match self {
            Item::Queued { .. } => 0.0,
            Item::Done { .. } => 1.0,
            Item::Live { shared, .. } => {
                if shared.status() == Status::Completed {
                    return 1.0;
                }
                let total = shared.total.load(Relaxed);
                if total == 0 {
                    0.0
                } else {
                    (shared.downloaded.load(Relaxed) as f64 / total as f64) as f32
                }
            }
        }
    }
}

struct Package {
    name: String,
    dir: PathBuf,
    queue_file: PathBuf,
    items: Vec<Item>,
    /// A paused package never starts new files.
    paused: bool,
    warnings: Vec<String>,
    saved: String,
}

impl Package {
    fn to_file(&self) -> PackageFile {
        let items = self
            .items
            .iter()
            .map(|it| match it {
                Item::Queued { url } => ItemFile { url: url.clone(), file_name: None, done: false },
                Item::Done { url, file_name } => ItemFile {
                    url: url.clone(),
                    file_name: Some(file_name.clone()),
                    done: true,
                },
                Item::Live { url, shared, .. } => {
                    let done = shared.status() == Status::Completed;
                    let file_name = if done {
                        Some(lock(&shared.name).clone())
                    } else {
                        let mp = lock(&shared.meta_path).clone();
                        mp.and_then(|p| {
                            let n = p.file_name()?.to_str()?.to_string();
                            n.strip_suffix(&format!(".{}", meta::STATE_EXT)).map(str::to_owned)
                        })
                    };
                    ItemFile { url: url.clone(), file_name, done }
                }
            })
            .collect();
        PackageFile { version: 1, name: self.name.clone(), items }
    }

    /// Write the queue file whenever anything changed (cheap string compare).
    fn persist(&mut self) {
        let Ok(json) = serde_json::to_string_pretty(&self.to_file()) else { return };
        if json == self.saved {
            return;
        }
        if let Some(parent) = self.queue_file.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        if std::fs::write(&self.queue_file, &json).is_ok() {
            self.saved = json;
        }
    }

    fn all_finished(&self) -> bool {
        !self.items.is_empty() && self.items.iter().all(Item::is_finished)
    }

    fn any_active(&self) -> bool {
        self.items.iter().any(Item::is_active)
    }

    fn pause(&mut self) {
        self.paused = true;
        for it in &self.items {
            if let Item::Live { shared, .. } = it {
                if shared.status().is_active() {
                    shared.schedule_pause();
                }
            }
        }
    }

    fn resume(&mut self) {
        self.paused = false;
        for it in &mut self.items {
            if let Item::Live { held, .. } = it {
                *held = false;
            }
        }
    }
}

fn load_package_file(path: &Path) -> anyhow::Result<Package> {
    let bytes = std::fs::read(path)?;
    let pf: PackageFile = serde_json::from_slice(&bytes)?;
    let dir = path.parent().map(Path::to_path_buf).unwrap_or_default();
    let items: Vec<Item> = pf
        .items
        .into_iter()
        .map(|it| {
            if it.done {
                return Item::Done { url: it.url, file_name: it.file_name.unwrap_or_default() };
            }
            if let Some(name) = &it.file_name {
                let state = Meta::state_path(&dir, name);
                if let Ok(meta) = Meta::load(&state) {
                    return Item::Live {
                        url: it.url.clone(),
                        shared: Shared::paused_from_meta(state, &meta),
                        held: true,
                    };
                }
            }
            Item::Queued { url: it.url }
        })
        .collect();
    Ok(Package {
        name: pf.name,
        dir,
        queue_file: path.to_path_buf(),
        items,
        paused: true, // restored packages wait for an explicit Resume
        warnings: Vec::new(),
        saved: String::new(),
    })
}

// ------------------------------------------------------------------- app

#[derive(Clone, Copy)]
enum RowAction {
    Pause,
    Stop,
    Resume,
    Remove,
}

#[derive(Clone, Copy)]
enum PkgAction {
    Pause,
    Resume,
    Remove,
}

struct App {
    rt: tokio::runtime::Handle,
    client: reqwest::Client,
    packages: Vec<Package>,
    base_dir: String,
    // link grabber
    paste: String,
    preset: usize,
    custom_regex: String,
    pkg_name: String,
    auto_group: bool,
    folder_per_pkg: bool,
    grabbed: Option<Vec<GrabbedPackage>>,
    // limits
    max_active: usize,
    conns: usize,
    notice: Option<String>,
    saved_session: Vec<String>,
}

impl App {
    fn new(rt: tokio::runtime::Handle) -> Self {
        let client = reqwest::Client::builder()
            .user_agent(concat!("FastDL/", env!("CARGO_PKG_VERSION")))
            .connect_timeout(Duration::from_secs(15))
            // HTTP/1.1 on purpose: every worker gets its own TCP connection.
            .http1_only()
            .pool_max_idle_per_host(64)
            .pool_idle_timeout(Duration::from_secs(30))
            .tcp_nodelay(true)
            .build()
            .expect("failed to build HTTP client");

        let dir = directories::UserDirs::new()
            .and_then(|u| u.download_dir().map(Path::to_path_buf))
            .unwrap_or_else(|| PathBuf::from("."));

        let mut app = App {
            rt,
            client,
            packages: Vec::new(),
            base_dir: dir.to_string_lossy().into_owned(),
            paste: String::new(),
            preset: 0,
            custom_regex: String::new(),
            pkg_name: String::new(),
            auto_group: true,
            folder_per_pkg: true,
            grabbed: None,
            max_active: 2,
            conns: 16,
            notice: None,
            saved_session: Vec::new(),
        };
        engine::MAX_CONNS_PER_FILE.store(app.conns, Relaxed);
        app.restore_session();
        app
    }

    // ---- session: which package files to reopen next time

    fn session_file() -> Option<PathBuf> {
        let dirs = directories::ProjectDirs::from("dev", "fastdl", "FastDL")?;
        Some(dirs.config_dir().join("session.json"))
    }

    fn restore_session(&mut self) {
        let Some(file) = Self::session_file() else { return };
        let Ok(bytes) = std::fs::read(&file) else { return };
        let Ok(paths) = serde_json::from_slice::<Vec<String>>(&bytes) else { return };
        for p in paths {
            if let Ok(pkg) = load_package_file(Path::new(&p)) {
                self.packages.push(pkg);
            }
        }
        self.saved_session = self.current_session();
    }

    fn current_session(&self) -> Vec<String> {
        self.packages
            .iter()
            .filter(|p| !p.all_finished())
            .map(|p| p.queue_file.to_string_lossy().into_owned())
            .collect()
    }

    fn persist_session(&mut self) {
        let now = self.current_session();
        if now == self.saved_session {
            return;
        }
        if let Some(file) = Self::session_file() {
            if let Some(parent) = file.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            if let Ok(json) = serde_json::to_vec_pretty(&now) {
                let _ = std::fs::write(file, json);
            }
        }
        self.saved_session = now;
    }

    // ---- queue scheduler: keep `max_active` files running

    fn schedule(&mut self) {
        enum Start {
            New(String),
            Resume(PathBuf),
        }
        let mut active = self
            .packages
            .iter()
            .flat_map(|p| p.items.iter())
            .filter(|i| i.is_active())
            .count();

        'outer: for p in &mut self.packages {
            if p.paused {
                continue;
            }
            for it in &mut p.items {
                if active >= self.max_active {
                    break 'outer;
                }
                let what = match &*it {
                    Item::Queued { url } => Some(Start::New(url.clone())),
                    Item::Live { shared, held, .. }
                        if !*held && shared.status() == Status::Paused =>
                    {
                        let mp = lock(&shared.meta_path).clone();
                        mp.map(Start::Resume)
                    }
                    _ => None,
                };
                let Some(what) = what else { continue };
                let url = it.url().to_string();
                let shared = match what {
                    Start::New(u) => engine::start(
                        &self.rt,
                        self.client.clone(),
                        Source::New { url: u, dir: p.dir.clone() },
                    ),
                    Start::Resume(meta_path) => {
                        engine::start(&self.rt, self.client.clone(), Source::Resume { meta_path })
                    }
                };
                *it = Item::Live { url, shared, held: false };
                active += 1;
            }
        }
    }

    // ---- link grabbing

    fn grab(&mut self) {
        let pattern = if self.custom_regex.trim().is_empty() {
            links::PRESETS[self.preset].1.to_string()
        } else {
            self.custom_regex.trim().to_string()
        };
        match links::extract_urls(&self.paste, &pattern) {
            Err(e) => {
                self.grabbed = None;
                self.notice = Some(format!("Invalid regex: {e}"));
            }
            Ok(urls) if urls.is_empty() => {
                self.grabbed = None;
                self.notice = Some("No links found with this extraction rule.".into());
            }
            Ok(urls) => {
                self.grabbed = Some(links::group(urls, self.auto_group, self.pkg_name.trim()));
                self.notice = None;
            }
        }
    }

    fn add_grabbed(&mut self) {
        let Some(pkgs) = self.grabbed.take() else { return };
        let base = PathBuf::from(self.base_dir.trim());
        for gp in pkgs.into_iter().filter(|p| p.enabled) {
            let safe = sanitize_filename(&gp.name);
            let dir = if self.folder_per_pkg { base.join(&safe) } else { base.clone() };
            let queue_file = dir.join(format!("{safe}.{QUEUE_EXT}"));
            let new_items: Vec<Item> =
                gp.items.into_iter().map(|i| Item::Queued { url: i.url }).collect();

            let existing = self.packages.iter().position(|p| p.queue_file == queue_file);
            match existing {
                Some(i) => {
                    let pkg = &mut self.packages[i];
                    for it in new_items {
                        if !pkg.items.iter().any(|x| x.url() == it.url()) {
                            pkg.items.push(it);
                        }
                    }
                    pkg.warnings = gp.warnings;
                }
                None => self.packages.push(Package {
                    name: gp.name,
                    dir,
                    queue_file,
                    items: new_items,
                    paused: false,
                    warnings: gp.warnings,
                    saved: String::new(),
                }),
            }
        }
        self.paste.clear();
    }

    fn open_file(&mut self, path: PathBuf) {
        let ext = path
            .extension()
            .and_then(|e| e.to_str())
            .unwrap_or("")
            .to_ascii_lowercase();
        if ext == QUEUE_EXT {
            if self.packages.iter().any(|p| p.queue_file == path) {
                self.notice = Some("That package is already open.".into());
                return;
            }
            match load_package_file(&path) {
                Ok(pkg) => {
                    self.packages.push(pkg);
                    self.notice = Some(
                        "Package opened (paused). Press Resume on it to continue here.".into(),
                    );
                }
                Err(e) => self.notice = Some(format!("Cannot open package: {e}")),
            }
            return;
        }
        // A single .fastdl state file
        let open = self.packages.iter().flat_map(|p| p.items.iter()).any(|i| {
            matches!(i, Item::Live { shared, .. }
                if lock(&shared.meta_path).as_deref() == Some(path.as_path()))
        });
        if open {
            self.notice = Some("That download is already in the list.".into());
            return;
        }
        match Meta::load(&path) {
            Ok(meta) => {
                let dir = path.parent().map(Path::to_path_buf).unwrap_or_default();
                let shared = engine::start(
                    &self.rt,
                    self.client.clone(),
                    Source::Resume { meta_path: path },
                );
                let safe = sanitize_filename(&meta.file_name);
                self.packages.push(Package {
                    name: meta.file_name.clone(),
                    queue_file: dir.join(format!("{safe}.{QUEUE_EXT}")),
                    dir,
                    items: vec![Item::Live { url: meta.url, shared, held: false }],
                    paused: false,
                    warnings: Vec::new(),
                    saved: String::new(),
                });
                self.notice = None;
            }
            Err(e) => self.notice = Some(format!("Cannot open state file: {e:#}")),
        }
    }

    // ---- UI

    fn top_panel(&mut self, ui: &mut egui::Ui) {
        self.top_panel_body(ui);
    }

    fn top_panel_body(&mut self, ui: &mut egui::Ui) {
        ui.add_space(6.0);
        ui.horizontal(|ui| {
            ui.label("Save to");
            ui.add(egui::TextEdit::singleline(&mut self.base_dir).desired_width(340.0));
            if ui.button("Browse...").clicked() {
                if let Some(d) = rfd::FileDialog::new().pick_folder() {
                    self.base_dir = d.to_string_lossy().into_owned();
                }
            }
            ui.separator();
            ui.label("Files at once");
            ui.add(egui::DragValue::new(&mut self.max_active).range(1..=10));
            ui.label("Connections per file");
            if ui
                .add(egui::DragValue::new(&mut self.conns).range(1..=32))
                .on_hover_text("Upper limit; the app finds the best number below it by itself.")
                .changed()
            {
                engine::MAX_CONNS_PER_FILE.store(self.conns, Relaxed);
            }
        });

        egui::CollapsingHeader::new("Add links").default_open(true).show(ui, |ui| {
            ui.label("Paste links, or any text / HTML that contains links:");
            // A multiline TextEdit grows with its content; cap it and scroll inside instead.
            egui::ScrollArea::vertical()
                .id_salt("paste_scroll")
                .max_height(130.0)
                .auto_shrink([false, false])
                .show(ui, |ui| {
                    ui.add(
                        egui::TextEdit::multiline(&mut self.paste)
                            .desired_rows(5)
                            .desired_width(f32::INFINITY)
                            .hint_text(
                                "https://example.com/part1.rar\nhttps://example.com/part2.rar",
                            ),
                    );
                });
            ui.horizontal(|ui| {
                ui.label("Extract with");
                egui::ComboBox::from_id_salt("preset")
                    .selected_text(links::PRESETS[self.preset].0)
                    .show_ui(ui, |ui| {
                        for (i, (label, _)) in links::PRESETS.iter().enumerate() {
                            ui.selectable_value(&mut self.preset, i, *label);
                        }
                    });
                ui.label("or custom regex");
                ui.add(
                    egui::TextEdit::singleline(&mut self.custom_regex)
                        .hint_text(r"optional; link = group (?P<url>..) or group 1 or whole match")
                        .desired_width(f32::INFINITY),
                );
            });
            ui.horizontal(|ui| {
                ui.label("Package name");
                ui.add(
                    egui::TextEdit::singleline(&mut self.pkg_name)
                        .hint_text("(optional)")
                        .desired_width(180.0),
                );
                ui.checkbox(&mut self.auto_group, "Group multi-part archives");
                ui.checkbox(&mut self.folder_per_pkg, "Folder per package");
            });
            ui.horizontal(|ui| {
                if ui.button("Grab links").clicked() {
                    self.grab();
                }
                if ui.button("Clear").clicked() {
                    self.paste.clear();
                    self.grabbed = None;
                    self.notice = None;
                }
            });
        });

        ui.horizontal(|ui| {
            if ui
                .button("Open package / .fastdl file...")
                .on_hover_text(
                    "Continue work started on another computer/OS.\n\
                     Pick the .fastdlq package file (or a single .fastdl file) from the copied folder.",
                )
                .clicked()
            {
                let picked = rfd::FileDialog::new()
                    .add_filter("FastDL package / state", &[QUEUE_EXT, meta::STATE_EXT])
                    .pick_file();
                if let Some(path) = picked {
                    self.open_file(path);
                }
            }
            ui.separator();
            if ui.button("Schedule Pause (all)").clicked() {
                for p in &mut self.packages {
                    p.pause();
                }
            }
            if ui.button("Resume all").clicked() {
                for p in &mut self.packages {
                    p.resume();
                }
            }
        });
        if let Some(n) = &self.notice {
            ui.colored_label(egui::Color32::from_rgb(220, 120, 40), n);
        }
        ui.add_space(6.0);
    }

    fn grabber_view(&mut self, ui: &mut egui::Ui) {
        let Some(pkgs) = self.grabbed.as_mut() else { return };
        let mut add = false;
        let mut cancel = false;
        ui.group(|ui| {
            ui.set_width(ui.available_width());
            let selected: usize = pkgs.iter().filter(|p| p.enabled).map(|p| p.items.len()).sum();
            ui.strong(format!(
                "Link grabber: {} package(s), {} link(s) selected",
                pkgs.len(),
                selected
            ));
            for (i, p) in pkgs.iter_mut().enumerate() {
                ui.push_id(i, |ui| {
                    ui.horizontal(|ui| {
                        ui.checkbox(&mut p.enabled, "");
                        ui.add(egui::TextEdit::singleline(&mut p.name).desired_width(300.0));
                        ui.label(format!("{} file(s)", p.items.len()));
                    });
                    for w in &p.warnings {
                        ui.colored_label(egui::Color32::from_rgb(230, 170, 50), w.as_str());
                    }
                    egui::CollapsingHeader::new("files").default_open(false).show(ui, |ui| {
                        for it in &p.items {
                            ui.small(format!("{}   ({})", it.file_name, it.url));
                        }
                    });
                });
            }
            ui.horizontal(|ui| {
                if ui.button("Add to queue").clicked() {
                    add = true;
                }
                if ui.button("Cancel").clicked() {
                    cancel = true;
                }
            });
        });
        ui.add_space(6.0);
        if add {
            self.add_grabbed();
        } else if cancel {
            self.grabbed = None;
        }
    }

    fn packages_view(&mut self, ui: &mut egui::Ui) {
        if self.packages.is_empty() && self.grabbed.is_none() {
            ui.label("Nothing queued yet. Paste links above and press \"Grab links\".");
        }
        let mut row_action: Option<(usize, usize, RowAction)> = None;
        let mut pkg_action: Option<(usize, PkgAction)> = None;

        for (pi, p) in self.packages.iter().enumerate() {
            ui.push_id(pi, |ui| {
                ui.group(|ui| {
                    ui.set_width(ui.available_width());

                    let n = p.items.len().max(1);
                    let frac = p.items.iter().map(Item::fraction).sum::<f32>() / n as f32;
                    let finished = p.items.iter().filter(|i| i.is_finished()).count();
                    let mut speed = 0u64;
                    for it in &p.items {
                        if let Item::Live { shared, .. } = it {
                            speed += shared.speed.load(Relaxed);
                        }
                    }

                    ui.horizontal(|ui| {
                        ui.heading(p.name.as_str());
                        if p.paused {
                            ui.colored_label(egui::Color32::from_rgb(230, 170, 50), "paused");
                        }
                        if p.all_finished() {
                            ui.colored_label(egui::Color32::from_rgb(70, 190, 100), "complete");
                        }
                    });
                    ui.add(egui::ProgressBar::new(frac.clamp(0.0, 1.0)).show_percentage());
                    ui.label(format!(
                        "{finished}/{} files   |   {}/s   |   {}",
                        p.items.len(),
                        fmt_bytes(speed),
                        p.dir.display()
                    ));
                    for w in &p.warnings {
                        ui.colored_label(egui::Color32::from_rgb(230, 170, 50), w.as_str());
                    }

                    ui.horizontal(|ui| {
                        if p.paused {
                            if ui.button("Resume package").clicked() {
                                pkg_action = Some((pi, PkgAction::Resume));
                            }
                        } else if ui
                            .button("Schedule Pause")
                            .on_hover_text(
                                "Finish the pieces being downloaded, start nothing new, save state.\n\
                                 Then copy the folder to another OS and open the .fastdlq file there.",
                            )
                            .clicked()
                        {
                            pkg_action = Some((pi, PkgAction::Pause));
                        }
                        let can_remove = !p.any_active();
                        if ui
                            .add_enabled(can_remove, egui::Button::new("Remove from list"))
                            .on_hover_text("Files on disk are kept.")
                            .clicked()
                        {
                            pkg_action = Some((pi, PkgAction::Remove));
                        }
                    });

                    egui::CollapsingHeader::new("Files").default_open(true).show(ui, |ui| {
                        for (ii, it) in p.items.iter().enumerate() {
                            let act = ui.push_id(ii, |ui| show_item(ui, it)).inner;
                            if let Some(a) = act {
                                row_action = Some((pi, ii, a));
                            }
                            ui.separator();
                        }
                    });
                });
            });
            ui.add_space(4.0);
        }

        if let Some((pi, act)) = pkg_action {
            match act {
                PkgAction::Pause => self.packages[pi].pause(),
                PkgAction::Resume => self.packages[pi].resume(),
                PkgAction::Remove => {
                    self.packages.remove(pi);
                }
            }
        }
        if let Some((pi, ii, act)) = row_action {
            if pi < self.packages.len() && ii < self.packages[pi].items.len() {
                self.apply_row_action(pi, ii, act);
            }
        }
    }

    fn apply_row_action(&mut self, pi: usize, ii: usize, act: RowAction) {
        let pkg = &mut self.packages[pi];
        match act {
            RowAction::Remove => {
                pkg.items.remove(ii);
            }
            RowAction::Pause => {
                if let Item::Live { shared, held, .. } = &mut pkg.items[ii] {
                    shared.schedule_pause();
                    *held = true;
                }
            }
            RowAction::Stop => {
                if let Item::Live { shared, held, .. } = &mut pkg.items[ii] {
                    shared.stop_now();
                    *held = true;
                }
            }
            RowAction::Resume => {
                let dir = pkg.dir.clone();
                if let Item::Live { url, shared, held } = &mut pkg.items[ii] {
                    if shared.status() == Status::Failed {
                        // retry: resume from saved state if there is one, else start over
                        let mp = lock(&shared.meta_path).clone();
                        let src = match mp {
                            Some(meta_path) => Source::Resume { meta_path },
                            None => Source::New { url: url.clone(), dir },
                        };
                        *shared = engine::start(&self.rt, self.client.clone(), src);
                    }
                    *held = false;
                }
            }
        }
    }
}

impl eframe::App for App {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        ctx.request_repaint_after(Duration::from_millis(250));
        egui::TopBottomPanel::top("top").show(ctx, |ui| self.top_panel(ui));
        egui::CentralPanel::default().show(ctx, |ui| {
            egui::ScrollArea::vertical().auto_shrink([false, false]).show(ui, |ui| {
                self.grabber_view(ui);
                self.packages_view(ui);
            });
        });
        self.schedule();
        for p in &mut self.packages {
            p.persist();
        }
        self.persist_session();
    }
}

// ------------------------------------------------------------ item rows

fn show_item(ui: &mut egui::Ui, it: &Item) -> Option<RowAction> {
    let mut action = None;
    match it {
        Item::Queued { url } => {
            ui.horizontal(|ui| {
                ui.label(shorten(url));
                ui.colored_label(egui::Color32::GRAY, "Queued");
                if ui.small_button("Remove").clicked() {
                    action = Some(RowAction::Remove);
                }
            });
        }
        Item::Done { file_name, .. } => {
            ui.horizontal(|ui| {
                ui.label(file_name.as_str());
                ui.colored_label(egui::Color32::from_rgb(70, 190, 100), "Completed");
            });
        }
        Item::Live { shared, .. } => {
            action = show_job(ui, shared);
        }
    }
    action
}

fn show_job(ui: &mut egui::Ui, sh: &Shared) -> Option<RowAction> {
    let mut action = None;
    let status = sh.status();
    let name = lock(&sh.name).clone();
    let total = sh.total.load(Relaxed);
    let done = sh.downloaded.load(Relaxed);
    let speed = sh.speed.load(Relaxed);
    let has_state = lock(&sh.meta_path).is_some();
    let error = lock(&sh.error).clone();

    ui.horizontal(|ui| {
        ui.strong(shorten(&name));
        ui.colored_label(status_color(status), status.label());
    });
    let frac = if total > 0 { (done as f64 / total as f64) as f32 } else { 0.0 };
    ui.add(egui::ProgressBar::new(frac.clamp(0.0, 1.0)).show_percentage());

    let mut line = format!(
        "{} / {}",
        fmt_bytes(done),
        if total > 0 { fmt_bytes(total) } else { "?".to_string() }
    );
    if status == Status::Downloading || status == Status::Pausing {
        line.push_str(&format!("   |   {}/s", fmt_bytes(speed)));
        if total > done && speed > 0 {
            line.push_str(&format!("   |   ETA {}", fmt_eta((total - done) / speed)));
        }
        line.push_str(&format!(
            "   |   connections {} active / {} target",
            sh.workers_active.load(Relaxed),
            sh.workers_target.load(Relaxed)
        ));
    }
    ui.label(line);

    if status == Status::Failed {
        if let Some(e) = &error {
            ui.colored_label(egui::Color32::from_rgb(220, 70, 70), e.as_str());
        }
    }

    ui.horizontal(|ui| match status {
        Status::Downloading => {
            if ui.small_button("Schedule Pause").clicked() {
                action = Some(RowAction::Pause);
            }
            if ui.small_button("Stop now").clicked() {
                action = Some(RowAction::Stop);
            }
        }
        Status::Pausing => {
            if ui.small_button("Stop now").clicked() {
                action = Some(RowAction::Stop);
            }
        }
        Status::Paused => {
            if has_state && ui.small_button("Resume").clicked() {
                action = Some(RowAction::Resume);
            }
            if ui.small_button("Remove").clicked() {
                action = Some(RowAction::Remove);
            }
        }
        Status::Failed => {
            if ui.small_button("Retry / Resume").clicked() {
                action = Some(RowAction::Resume);
            }
            if ui.small_button("Remove").clicked() {
                action = Some(RowAction::Remove);
            }
        }
        Status::Completed => {
            if ui.small_button("Remove").clicked() {
                action = Some(RowAction::Remove);
            }
        }
        Status::Probing => {}
    });
    action
}

fn shorten(s: &str) -> String {
    if s.chars().count() > 90 {
        let head: String = s.chars().take(87).collect();
        format!("{head}...")
    } else {
        s.to_string()
    }
}

fn status_color(s: Status) -> egui::Color32 {
    match s {
        Status::Downloading => egui::Color32::from_rgb(70, 160, 230),
        Status::Completed => egui::Color32::from_rgb(70, 190, 100),
        Status::Failed => egui::Color32::from_rgb(220, 70, 70),
        Status::Paused | Status::Pausing => egui::Color32::from_rgb(230, 170, 50),
        Status::Probing => egui::Color32::GRAY,
    }
}

fn fmt_bytes(b: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut v = b as f64;
    let mut i = 0;
    while v >= 1024.0 && i < UNITS.len() - 1 {
        v /= 1024.0;
        i += 1;
    }
    if i == 0 { format!("{b} B") } else { format!("{v:.1} {}", UNITS[i]) }
}

fn fmt_eta(secs: u64) -> String {
    let (h, m, s) = (secs / 3600, (secs % 3600) / 60, secs % 60);
    if h > 0 {
        format!("{h}h {m:02}m")
    } else if m > 0 {
        format!("{m}m {s:02}s")
    } else {
        format!("{s}s")
    }
}
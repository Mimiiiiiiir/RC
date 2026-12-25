#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use crc32fast::Hasher;
use eframe::egui;
use egui_extras::{Column, TableBuilder};
use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::Arc;
use std::thread;
use std::time::Instant;
use walkdir::WalkDir;

const BUFFER_SIZE: usize = 4 * 1024 * 1024; // 4 MB buffer

#[derive(Clone, Debug)]
struct FileRow {
    path: String,
    size: u64,
    status: String,
    src_crc: String,
    dst_crc: String,
}

enum WorkerMsg {
    InitList(Vec<FileRow>, u64),
    UpdateRow {
        index: usize,
        status: String,
        src_crc: String,
        dst_crc: String,
    },
    Progress {
        bytes_copied: u64,
        speed_mbs: f64,
        current_file: String,
    },
    Finished {
        has_error: bool,
        canceled: bool,
    },
}

struct RCopyApp {
    src_path: String,
    dest_path: String,
    verify_crc: bool,
    shutdown_after: bool,

    is_running: bool,
    cancel_flag: Arc<AtomicBool>,
    rx: Option<Receiver<WorkerMsg>>,

    files: Vec<FileRow>,
    total_bytes: u64,
    copied_bytes: u64,
    speed_mbs: f64,
    current_file: String,
    status_text: String,
}

impl Default for RCopyApp {
    fn default() -> Self {
        Self {
            src_path: String::new(),
            dest_path: String::new(),
            verify_crc: true,
            shutdown_after: false,
            is_running: false,
            cancel_flag: Arc::new(AtomicBool::new(false)),
            rx: None,
            files: Vec::new(),
            total_bytes: 0,
            copied_bytes: 0,
            speed_mbs: 0.0,
            current_file: String::new(),
            status_text: "Ready".to_string(),
        }
    }
}

impl RCopyApp {
    fn start_copy(&mut self) {
        if self.src_path.is_empty() || self.dest_path.is_empty() {
            self.status_text = "Please select both Source and Destination!".to_string();
            return;
        }

        let src = PathBuf::from(&self.src_path);
        let dest = PathBuf::from(&self.dest_path);
        if !src.exists() {
            self.status_text = "Source path does not exist!".to_string();
            return;
        }

        let (tx, rx) = mpsc::channel();
        self.rx = Some(rx);
        self.is_running = true;
        self.files.clear();
        self.copied_bytes = 0;
        self.total_bytes = 0;
        self.speed_mbs = 0.0;
        self.status_text = "Scanning files...".to_string();

        self.cancel_flag = Arc::new(AtomicBool::new(false));
        let cancel = self.cancel_flag.clone();
        let verify_crc = self.verify_crc;
        let shutdown_after = self.shutdown_after;

        thread::spawn(move || {
            run_copy_worker(src, dest, verify_crc, shutdown_after, cancel, tx);
        });
    }
}

fn calc_file_crc32(path: &Path, cancel: &Arc<AtomicBool>) -> io::Result<u32> {
    let file = File::open(path)?;
    let mut reader = BufReader::with_capacity(BUFFER_SIZE, file);
    let mut hasher = Hasher::new();
    let mut buf = vec![0u8; BUFFER_SIZE];
    loop {
        if cancel.load(Ordering::Relaxed) {
            return Err(io::Error::new(io::ErrorKind::Interrupted, "Canceled"));
        }
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher.finalize())
}

fn run_copy_worker(
    src_root: PathBuf,
    dest_root: PathBuf,
    verify_crc: bool,
    shutdown_after: bool,
    cancel: Arc<AtomicBool>,
    tx: Sender<WorkerMsg>,
) {
    let mut list: Vec<(PathBuf, PathBuf, u64)> = Vec::new();
    let mut rows: Vec<FileRow> = Vec::new();
    let mut total_bytes = 0u64;

    if src_root.is_file() {
        let name = src_root.file_name().unwrap();
        let d_path = if dest_root.is_dir() || !dest_root.exists() {
            dest_root.join(name)
        } else {
            dest_root.clone()
        };
        let size = src_root.metadata().map(|m| m.len()).unwrap_or(0);
        total_bytes += size;
        rows.push(FileRow {
            path: src_root.to_string_lossy().to_string(),
            size,
            status: "Pending".into(),
            src_crc: "-".into(),
            dst_crc: "-".into(),
        });
        list.push((src_root, d_path, size));
    } else {
        for entry in WalkDir::new(&src_root).into_iter().filter_map(|e| e.ok()) {
            let p = entry.path();
            if p.is_file() {
                let rel = p.strip_prefix(&src_root).unwrap();
                let d_path = dest_root.join(rel);
                let size = entry.metadata().map(|m| m.len()).unwrap_or(0);
                total_bytes += size;
                rows.push(FileRow {
                    path: p.to_string_lossy().to_string(),
                    size,
                    status: "Pending".into(),
                    src_crc: "-".into(),
                    dst_crc: "-".into(),
                });
                list.push((p.to_path_buf(), d_path, size));
            }
        }
    }

    let _ = tx.send(WorkerMsg::InitList(rows, total_bytes));

    let mut copied_total = 0u64;
    let mut has_error = false;
    let mut canceled = false;
    let start_time = Instant::now();
    let mut buffer = vec![0u8; BUFFER_SIZE];

    for (idx, (s_path, d_path, _size)) in list.into_iter().enumerate() {
        if cancel.load(Ordering::Relaxed) {
            canceled = true;
            break;
        }

        let file_name = s_path
            .file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .to_string();

        let _ = tx.send(WorkerMsg::UpdateRow {
            index: idx,
            status: "Copying...".into(),
            src_crc: "-".into(),
            dst_crc: "-".into(),
        });

        let copy_res: io::Result<u32> = (|| {
            if let Some(parent) = d_path.parent() {
                fs::create_dir_all(parent)?;
            }
            let src_file = File::open(&s_path)?;
            let dst_file = File::create(&d_path)?;
            let mut reader = BufReader::with_capacity(BUFFER_SIZE, src_file);
            let mut writer = BufWriter::with_capacity(BUFFER_SIZE, dst_file);
            let mut src_hasher = Hasher::new();

            loop {
                if cancel.load(Ordering::Relaxed) {
                    return Err(io::Error::new(io::ErrorKind::Interrupted, "Canceled"));
                }
                let n = reader.read(&mut buffer)?;
                if n == 0 {
                    break;
                }
                if verify_crc {
                    src_hasher.update(&buffer[..n]);
                }
                writer.write_all(&buffer[..n])?;
                copied_total += n as u64;

                let elapsed = start_time.elapsed().as_secs_f64().max(0.001);
                let speed = (copied_total as f64 / (1024.0 * 1024.0)) / elapsed;
                let _ = tx.send(WorkerMsg::Progress {
                    bytes_copied: copied_total,
                    speed_mbs: speed,
                    current_file: file_name.clone(),
                });
            }
            writer.flush()?;
            Ok(src_hasher.finalize())
        })();

        match copy_res {
            Ok(src_crc_val) => {
                if verify_crc {
                    let src_hex = format!("{:08X}", src_crc_val);
                    let _ = tx.send(WorkerMsg::UpdateRow {
                        index: idx,
                        status: "Verifying...".into(),
                        src_crc: src_hex.clone(),
                        dst_crc: "...".into(),
                    });

                    match calc_file_crc32(&d_path, &cancel) {
                        Ok(dst_crc_val) => {
                            let dst_hex = format!("{:08X}", dst_crc_val);
                            let matched = src_crc_val == dst_crc_val;
                            if !matched {
                                has_error = true;
                            }
                            let _ = tx.send(WorkerMsg::UpdateRow {
                                index: idx,
                                status: if matched { "CRC match".into() } else { "CRC mismatch!".into() },
                                src_crc: src_hex,
                                dst_crc: dst_hex,
                            });
                        }
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => {
                            canceled = true;
                            break;
                        }
                        Err(_) => {
                            has_error = true;
                            let _ = tx.send(WorkerMsg::UpdateRow {
                                index: idx,
                                status: "Verify Error".into(),
                                src_crc: src_hex,
                                dst_crc: "ERR".into(),
                            });
                        }
                    }
                } else {
                    let _ = tx.send(WorkerMsg::UpdateRow {
                        index: idx,
                        status: "OK".into(),
                        src_crc: "-".into(),
                        dst_crc: "-".into(),
                    });
                }
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {
                canceled = true;
                break;
            }
            Err(e) => {
                has_error = true;
                let _ = tx.send(WorkerMsg::UpdateRow {
                    index: idx,
                    status: format!("Error: {}", e),
                    src_crc: "-".into(),
                    dst_crc: "-".into(),
                });
            }
        }
    }

    if !has_error && !canceled && shutdown_after {
        let _ = Command::new("shutdown")
            .args(["/s", "/t", "60", "/c", "RCopy completed. Shutting down in 60s..."])
            .spawn();
    }

    let _ = tx.send(WorkerMsg::Finished { has_error, canceled });
}

impl eframe::App for RCopyApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        if let Some(rx) = &self.rx {
            while let Ok(msg) = rx.try_recv() {
                match msg {
                    WorkerMsg::InitList(rows, total) => {
                        self.files = rows;
                        self.total_bytes = total;
                        self.status_text = "Copying...".into();
                    }
                    WorkerMsg::UpdateRow { index, status, src_crc, dst_crc } => {
                        if let Some(row) = self.files.get_mut(index) {
                            row.status = status;
                            row.src_crc = src_crc;
                            row.dst_crc = dst_crc;
                        }
                    }
                    WorkerMsg::Progress { bytes_copied, speed_mbs, current_file } => {
                        self.copied_bytes = bytes_copied;
                        self.speed_mbs = speed_mbs;
                        self.current_file = current_file;
                    }
                    WorkerMsg::Finished { has_error, canceled } => {
                        self.is_running = false;
                        self.status_text = if canceled {
                            "Canceled by user.".into()
                        } else if has_error {
                            "Finished with errors (Shutdown aborted).".into()
                        } else if self.shutdown_after {
                            "Done! Windows shutting down in 60s (run 'shutdown /a' to cancel).".into()
                        } else {
                            "All files copied successfully!".into()
                        };
                    }
                }
            }
            if self.is_running {
                ctx.request_repaint();
            }
        }

        egui::CentralPanel::default().show(ctx, |ui| {
            ui.horizontal(|ui| {
                ui.label("Source:      ");
                ui.add_enabled(!self.is_running, egui::TextEdit::singleline(&mut self.src_path).desired_width(420.0));
                if ui.add_enabled(!self.is_running, egui::Button::new("Folder")).clicked() {
                    if let Some(p) = rfd::FileDialog::new().pick_folder() {
                        self.src_path = p.display().to_string();
                    }
                }
                if ui.add_enabled(!self.is_running, egui::Button::new("File")).clicked() {
                    if let Some(p) = rfd::FileDialog::new().pick_file() {
                        self.src_path = p.display().to_string();
                    }
                }
            });

            ui.horizontal(|ui| {
                ui.label("Destination:");
                ui.add_enabled(!self.is_running, egui::TextEdit::singleline(&mut self.dest_path).desired_width(420.0));
                if ui.add_enabled(!self.is_running, egui::Button::new("Browse")).clicked() {
                    if let Some(p) = rfd::FileDialog::new().pick_folder() {
                        self.dest_path = p.display().to_string();
                    }
                }
            });

            ui.add_space(6.0);

            ui.horizontal(|ui| {
                ui.add_enabled(!self.is_running, egui::Checkbox::new(&mut self.verify_crc, "Verify CRC32"));
                ui.add_enabled(!self.is_running, egui::Checkbox::new(&mut self.shutdown_after, "Shutdown when done"));

                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if self.is_running {
                        if ui.button("Cancel").clicked() {
                            self.cancel_flag.store(true, Ordering::Relaxed);
                        }
                    } else if ui.button("Start Copy").clicked() {
                        self.start_copy();
                    }
                });
            });

            ui.separator();

            let progress = if self.total_bytes > 0 {
                (self.copied_bytes as f32 / self.total_bytes as f32).clamp(0.0, 1.0)
            } else {
                0.0
            };

            let copied_mb = self.copied_bytes as f64 / (1024.0 * 1024.0);
            let total_mb = self.total_bytes as f64 / (1024.0 * 1024.0);
            ui.add(
                egui::ProgressBar::new(progress)
                    .text(format!("{:.1}%  |  {:.1} / {:.1} MB  |  {:.1} MB/s", progress * 100.0, copied_mb, total_mb, self.speed_mbs))
            );
            ui.label(format!("Status: {}  {}", self.status_text, if self.is_running { format!("({})", self.current_file) } else { String::new() }));

            ui.add_space(6.0);

            TableBuilder::new(ui)
                .striped(true)
                .resizable(true)
                .cell_layout(egui::Layout::left_to_right(egui::Align::Center))
                .column(Column::remainder().at_least(200.0))
                .column(Column::initial(85.0))
                .column(Column::initial(95.0))
                .column(Column::initial(80.0))
                .column(Column::initial(80.0))
                .header(20.0, |mut header| {
                    header.col(|ui| { ui.strong("Source File"); });
                    header.col(|ui| { ui.strong("Size (KB)"); });
                    header.col(|ui| { ui.strong("Status"); });
                    header.col(|ui| { ui.strong("Source CRC"); });
                    header.col(|ui| { ui.strong("Target CRC"); });
                })
                .body(|body| {
                    body.rows(18.0, self.files.len(), |mut row| {
                        let idx = row.index();
                        let item = &self.files[idx];
                        row.col(|ui| { ui.label(&item.path); });
                        row.col(|ui| { ui.label(format!("{}", item.size / 1024)); });
                        row.col(|ui| {
                            let color = match item.status.as_str() {
                                "CRC match" | "OK" => egui::Color32::from_rgb(46, 160, 67),
                                s if s.contains("Error") || s.contains("mismatch") => egui::Color32::RED,
                                _ => ui.visuals().text_color(),
                            };
                            ui.colored_label(color, &item.status);
                        });
                        row.col(|ui| { ui.monospace(&item.src_crc); });
                        row.col(|ui| { ui.monospace(&item.dst_crc); });
                    });
                });
        });
    }
}

fn main() -> eframe::Result<()> {
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size([720.0, 460.0])
            .with_min_inner_size([600.0, 320.0])
            .with_title("RCopy - Fast Copier with CRC32"),
        ..Default::default()
    };
    eframe::run_native(
        "RCopy",
        options,
        Box::new(|_cc| Ok(Box::new(RCopyApp::default()))),
    )
}

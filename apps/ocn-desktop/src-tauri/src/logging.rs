//! The release build's log file (stability batch spec §6): every line goes
//! to the console as before and, when the app's log directory takes a
//! file, to `ocn.log` in it — written line by line, rolled at 5 MiB,
//! three generations. Nothing here is shown to the user: a log that cannot
//! be written costs the console layer nothing.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{fmt, EnvFilter, Layer};

pub const LOG_FILE: &str = "ocn.log";
/// `.log.1` is the previous file, `.log.2` the one before it.
pub const GENERATIONS: usize = 2;
/// A file is rolled once it holds this much.
pub const MAX_LOG_BYTES: u64 = 5 * 1024 * 1024;

/// The file layer's default: the app's own crates at info, the rest at warn.
pub const DEFAULT_FILE_FILTER: &str =
    "ocn_desktop=info,ocn_chat=info,ocn_client=info,ocn_net=info,ocn_store=info,warn";
/// The console layer's default, as it was before this file existed.
pub const DEFAULT_CONSOLE_FILTER: &str = "warn";

static LOG_DIR: OnceLock<Option<PathBuf>> = OnceLock::new();

/// Where the log directory is when the file layer is on.
pub fn log_dir() -> Option<&'static Path> {
    LOG_DIR.get().and_then(Option::as_deref)
}

pub fn log_path() -> Option<PathBuf> {
    log_dir().map(|dir| dir.join(LOG_FILE))
}

/// Tests point the export at a directory of their own.
#[cfg(test)]
pub(crate) fn set_log_dir_for_test(dir: Option<PathBuf>) {
    let _ = LOG_DIR.set(dir);
}

/// The filter of one layer: `RUST_LOG` when it is set and parses, else
/// the layer's own default.
pub fn filter_directives(rust_log: Option<&str>, default: &str) -> String {
    rust_log
        .filter(|value| !value.trim().is_empty() && EnvFilter::try_new(value).is_ok())
        .map_or_else(|| default.to_owned(), str::to_owned)
}

/// Install both layers; called once, first thing in `setup`. `log_dir` is
/// where the app keeps its logs: None, or a directory the file cannot be
/// opened in, leaves the console layer alone.
pub fn init(log_dir: Option<PathBuf>) {
    let rust_log = std::env::var("RUST_LOG").ok();
    let console = fmt::layer().with_filter(EnvFilter::new(filter_directives(
        rust_log.as_deref(),
        DEFAULT_CONSOLE_FILTER,
    )));
    let writer = log_dir.as_deref().and_then(file_writer);
    let file_layer_on = writer.is_some();
    let registry = tracing_subscriber::registry().with(console);
    match writer {
        Some(writer) => {
            // `init` panics when a subscriber already exists — with
            // `panic = "abort"` that would kill the app. Logging never does.
            let _ = registry
                .with(
                    fmt::layer()
                        .with_ansi(false)
                        .with_writer(writer)
                        .with_filter(EnvFilter::new(filter_directives(
                            rust_log.as_deref(),
                            DEFAULT_FILE_FILTER,
                        ))),
                )
                .try_init();
        }
        None => {
            let _ = registry.try_init();
        }
    }
    let _ = LOG_DIR.set(if file_layer_on { log_dir } else { None });

    // A panic goes to the file before the process goes down (`panic =
    // "abort"` still runs the hook); the default hook stays after it.
    let previous = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let message = info
            .payload()
            .downcast_ref::<&str>()
            .map(|text| (*text).to_owned())
            .or_else(|| info.payload().downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "a panic without a message".to_owned());
        let location = info
            .location()
            .map(|location| location.to_string())
            .unwrap_or_else(|| "(no location)".to_owned());
        tracing::error!(message = %message, location = %location, "panic");
        previous(info);
    }));
}

/// The first line of an export.
pub fn export_header(version: &str) -> String {
    let stamp = utc_stamp();
    format!("OCN logs - {version} - {} - {stamp}", std::env::consts::OS)
}

/// The three generations, oldest first, each ending in a newline.
pub fn collect_log_text(dir: &Path, header: &str) -> io::Result<Vec<u8>> {
    let mut out = format!("{header}\n").into_bytes();
    for name in ["ocn.log.2", "ocn.log.1", LOG_FILE] {
        match fs::read(dir.join(name)) {
            Ok(mut bytes) => {
                if !bytes.ends_with(b"\n") {
                    bytes.push(b'\n');
                }
                out.extend_from_slice(&bytes);
            }
            // A generation not written yet is simply not there.
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => return Err(err),
        }
    }
    Ok(out)
}

/// True when `path`'s directory is the log directory: an export must not
/// write over the file it is reading. Either side that cannot be
/// canonicalized counts as outside; a write that follows fails on its own.
pub fn inside_log_dir(path: &Path, dir: Option<&Path>) -> bool {
    let Some(dir) = dir else {
        return false;
    };
    let Some(parent) = path.parent() else {
        return false;
    };
    match (parent.canonicalize(), dir.canonicalize()) {
        (Ok(parent), Ok(dir)) => parent == dir,
        _ => false,
    }
}

/// Write the export to `out_path`; how many bytes it holds.
pub fn write_export(dir: Option<&Path>, out_path: &Path, header: &str) -> io::Result<u64> {
    let mut text = format!("{header}\n").into_bytes();
    if let Some(dir) = dir {
        text = collect_log_text(dir, header)?;
    }
    File::create(out_path)?.write_all(&text)?;
    Ok(text.len() as u64)
}

/// The rotating file in `dir`, or None when it cannot be opened there.
fn file_writer(dir: &Path) -> Option<SharedWriter> {
    RotatingFile::open(dir, MAX_LOG_BYTES)
        .ok()
        .map(|file| SharedWriter(Arc::new(Mutex::new(file))))
}

/// `fmt` asks for a writer per event: each one locks the file and writes its line.
#[derive(Clone)]
struct SharedWriter(Arc<Mutex<RotatingFile>>);

impl<'a> MakeWriter<'a> for SharedWriter {
    type Writer = LockedLog<'a>;

    fn make_writer(&'a self) -> Self::Writer {
        // A panic halfway through a line leaves a lock worth taking anyway.
        LockedLog(
            self.0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }
}

struct LockedLog<'a>(std::sync::MutexGuard<'a, RotatingFile>);

impl Write for LockedLog<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

/// The log file, written line by line and rolled by size.
#[derive(Debug)]
struct RotatingFile {
    path: PathBuf,
    file: File,
    written: u64,
    max_bytes: u64,
    /// A rotation failed: the file keeps growing until the next start.
    stalled: bool,
}

impl RotatingFile {
    fn open(dir: &Path, max_bytes: u64) -> io::Result<Self> {
        fs::create_dir_all(dir)?;
        let path = dir.join(LOG_FILE);
        let (file, written) = reopen(&path)?;
        Ok(Self {
            path,
            file,
            written,
            max_bytes,
            stalled: false,
        })
    }

    fn generation(&self, n: usize) -> PathBuf {
        self.path.with_extension(format!("log.{n}"))
    }

    /// One line, newline included: on disk before the next one is formatted.
    /// Nothing in here may panic: it runs under the writer's lock, and the
    /// panic hook logs through the same writer — so stderr gets a written
    /// line, never `eprintln!`.
    fn write_line(&mut self, line: &[u8]) {
        // Removed from under the app: the next line starts a new file.
        if !self.path.exists() {
            match reopen(&self.path) {
                Ok((file, written)) => {
                    self.file = file;
                    self.written = written;
                    self.stalled = false;
                }
                Err(err) => {
                    let _ = writeln!(io::stderr(), "ocn: the log file was not reopened: {err}");
                    return;
                }
            }
        }
        if let Err(err) = self.file.write_all(line) {
            let _ = writeln!(io::stderr(), "ocn: a log line was not written: {err}");
            return;
        }
        self.written += line.len() as u64;
        if self.written >= self.max_bytes {
            self.rotate();
        }
    }

    /// `.1` becomes `.2`, the file becomes `.1`, a new file opens. A rename
    /// that fails ends the attempts for this run; the lines are kept.
    fn rotate(&mut self) {
        if self.stalled {
            return;
        }
        let oldest = self.generation(GENERATIONS);
        let _ = fs::remove_file(&oldest);
        let moves = [
            (self.generation(GENERATIONS - 1), oldest),
            (self.path.clone(), self.generation(1)),
        ];
        for (from, to) in moves {
            // A generation never written yet has nothing to move.
            if !from.exists() {
                continue;
            }
            if let Err(err) = fs::rename(&from, &to) {
                let _ = writeln!(
                    io::stderr(),
                    "ocn: the log file was not rotated and keeps growing: {err}"
                );
                self.stalled = true;
                return;
            }
        }
        match reopen(&self.path) {
            Ok((file, written)) => {
                self.file = file;
                self.written = written;
            }
            Err(err) => {
                let _ = writeln!(
                    io::stderr(),
                    "ocn: the rolled log file was not reopened: {err}"
                );
                self.stalled = true;
            }
        }
    }
}

/// Append to `path`, creating it; how much it already holds.
fn reopen(path: &Path) -> io::Result<(File, u64)> {
    let file = OpenOptions::new().create(true).append(true).open(path)?;
    let written = file.metadata()?.len();
    Ok((file, written))
}

impl Write for RotatingFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        for line in buf.split_inclusive(|byte| *byte == b'\n') {
            self.write_line(line);
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

/// `2026-12-07T10:00:00Z`, without a date crate.
fn utc_stamp() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |passed| passed.as_secs());
    let (year, month, day) = civil_from_days((secs / 86_400) as i64);
    let clock = secs % 86_400;
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        clock / 3600,
        clock / 60 % 60,
        clock % 60
    )
}

/// Days since 1970-01-01 to a calendar date (Howard Hinnant's algorithm).
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let day_of_era = (z - era * 146_097) as u64;
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let year = year_of_era as i64 + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_pointer = (5 * day_of_year + 2) / 153;
    let day = (day_of_year - (153 * month_pointer + 2) / 5 + 1) as u32;
    let month = if month_pointer < 10 {
        month_pointer + 3
    } else {
        month_pointer - 9
    } as u32;
    (if month <= 2 { year + 1 } else { year }, month, day)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A file that rolls every 200 bytes, so a test writes lines, not mebibytes.
    fn small(dir: &Path) -> RotatingFile {
        RotatingFile::open(dir, 200).unwrap()
    }

    /// 33 bytes: five digits, a space, the alphabet, a newline.
    fn line(n: usize) -> Vec<u8> {
        format!("{n:05} abcdefghijklmnopqrstuvwxyz\n").into_bytes()
    }

    #[test]
    fn the_file_rolls_at_its_limit_and_keeps_three_generations() {
        let dir = tempfile::tempdir().unwrap();
        let mut file = small(dir.path());
        // Seven lines are 231 bytes: every seventh line rolls the file.
        for n in 0..24 {
            file.write_all(&line(n)).unwrap();
        }
        let text = |name: &str| fs::read_to_string(dir.path().join(name)).unwrap();
        assert!(text("ocn.log").starts_with("00021"));
        assert!(text("ocn.log.1").starts_with("00014"), "the previous file");
        assert!(text("ocn.log.2").starts_with("00007"), "the one before it");
        assert!(
            !dir.path().join("ocn.log.3").exists(),
            "three generations, no more"
        );
    }

    #[test]
    fn a_file_deleted_from_under_the_app_is_started_again() {
        let dir = tempfile::tempdir().unwrap();
        let mut file = small(dir.path());
        file.write_all(&line(1)).unwrap();
        fs::remove_file(dir.path().join("ocn.log")).unwrap();
        file.write_all(&line(2)).unwrap();
        assert_eq!(
            fs::read_to_string(dir.path().join("ocn.log")).unwrap(),
            String::from_utf8(line(2)).unwrap()
        );
    }

    #[test]
    fn a_failed_rotation_keeps_writing_and_says_so_once() {
        let dir = tempfile::tempdir().unwrap();
        // The oldest generation's place is taken by a directory a rename
        // cannot replace.
        fs::create_dir_all(dir.path().join("ocn.log.2/occupied")).unwrap();
        let mut file = small(dir.path());
        for n in 0..7 {
            file.write_all(&line(n)).unwrap();
        }
        assert_eq!(
            fs::read_to_string(dir.path().join("ocn.log.1"))
                .unwrap()
                .lines()
                .count(),
            7,
            "the first rotation has nothing in its way"
        );
        for n in 7..21 {
            file.write_all(&line(n)).unwrap();
        }
        assert!(file.stalled, "the second rotation gave up");
        let current = fs::read_to_string(dir.path().join("ocn.log")).unwrap();
        assert!(current.starts_with("00007"));
        assert_eq!(
            current.lines().count(),
            14,
            "every line after the failure is kept"
        );
    }

    #[test]
    fn an_unparsable_rust_log_falls_back_to_each_layers_default() {
        assert_eq!(filter_directives(None, DEFAULT_CONSOLE_FILTER), "warn");
        assert_eq!(
            filter_directives(Some("   "), DEFAULT_CONSOLE_FILTER),
            "warn"
        );
        // `EnvFilter` would accept `ocn_client=,,,nope` (bare targets and an
        // empty level parse), so the unparsable sample is a bad level.
        assert_eq!(
            filter_directives(Some("ocn_client=nope"), DEFAULT_FILE_FILTER),
            DEFAULT_FILE_FILTER
        );
        assert_eq!(
            filter_directives(Some("debug"), DEFAULT_FILE_FILTER),
            "debug"
        );
        assert_eq!(
            filter_directives(Some("debug"), DEFAULT_CONSOLE_FILTER),
            "debug"
        );
    }

    #[test]
    fn the_file_layer_defaults_to_info_and_the_console_to_warnings() {
        let file = filter_directives(None, DEFAULT_FILE_FILTER);
        assert!(file.contains("ocn_chat=info"));
        assert!(file.ends_with(",warn"));
        assert_eq!(filter_directives(None, DEFAULT_CONSOLE_FILTER), "warn");
    }

    #[test]
    fn a_directory_that_cannot_hold_the_file_leaves_the_console_layer_alone() {
        let dir = tempfile::tempdir().unwrap();
        let in_the_way = dir.path().join("not-a-directory");
        fs::write(&in_the_way, "a file").unwrap();
        assert!(
            file_writer(&in_the_way).is_none(),
            "a file where the directory should be"
        );
        assert!(file_writer(dir.path()).is_some());
    }

    #[test]
    fn the_export_reads_the_oldest_generation_first_under_a_header() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("ocn.log.1"), "older\n").unwrap();
        fs::write(dir.path().join("ocn.log.2"), "oldest\n").unwrap();
        fs::write(dir.path().join("ocn.log"), "newest, no newline at its end").unwrap();
        let text = collect_log_text(dir.path(), "OCN logs - 0.9.0 - macos - t").unwrap();
        assert_eq!(
            String::from_utf8(text).unwrap(),
            "OCN logs - 0.9.0 - macos - t\noldest\nolder\nnewest, no newline at its end\n"
        );
    }

    #[test]
    fn an_out_path_inside_the_log_directory_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        assert!(inside_log_dir(
            &dir.path().join("ocn.log"),
            Some(dir.path())
        ));
        assert!(inside_log_dir(
            &dir.path().join("anything.txt"),
            Some(dir.path())
        ));
        let other = tempfile::tempdir().unwrap();
        assert!(!inside_log_dir(
            &other.path().join("ocn.log"),
            Some(dir.path())
        ));
        assert!(
            !inside_log_dir(&other.path().join("ocn.log"), None),
            "no file layer, no log directory"
        );
    }

    #[test]
    fn the_export_writes_the_text_and_says_how_much() {
        let dir = tempfile::tempdir().unwrap();
        let mut file = small(dir.path());
        file.write_all(&line(1)).unwrap();
        drop(file);
        let out = tempfile::tempdir().unwrap();
        let header = "OCN logs - 0.9.0 - macos - 2026-12-07T10:00:00Z";
        let bytes = write_export(Some(dir.path()), &out.path().join("logs.txt"), header).unwrap();
        let text = fs::read_to_string(out.path().join("logs.txt")).unwrap();
        assert_eq!(bytes as usize, text.len());
        assert!(text.starts_with(&format!("{header}\n")));
        assert!(text.ends_with(&String::from_utf8(line(1)).unwrap()));
        // No file layer: the header alone still tells the reader a version.
        let bare = tempfile::tempdir().unwrap();
        let bytes = write_export(None, &bare.path().join("logs.txt"), header).unwrap();
        assert_eq!(bytes as usize, header.len() + 1);
    }

    #[test]
    fn the_stamp_is_a_utc_calendar_date() {
        assert_eq!(civil_from_days(20_794), (2026, 12, 7));
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(19_782), (2024, 2, 29));
    }
}

use std::fmt::Write as _;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use tracing_subscriber::EnvFilter;
use tracing_subscriber::fmt::MakeWriter;

/// Rotated log size cap: when the current file reaches this, it is renamed to
/// `.log.1` and a fresh `.log` is started.
const MAX_LOG_BYTES: u64 = 2 * 1024 * 1024;

/// Default number of lines returned by [`recent_lines`] for the in-app
/// "Copy diagnostics" action.
pub const DIAGNOSTIC_LINES: usize = 200;

static LOG_PATH: OnceLock<PathBuf> = OnceLock::new();
static LOG_RING: OnceLock<Arc<Mutex<Vec<String>>>> = OnceLock::new();

/// Directory holding the rolling log file (`<data dir>/logs`).
#[must_use]
pub fn log_dir() -> Option<PathBuf> {
    crate::paths::data_dir().map(|dir| dir.join("logs"))
}

/// Path of the rolling log file (`logs/albion-rust.log` under the data dir).
#[must_use]
pub fn log_file_path() -> Option<PathBuf> {
    log_dir().map(|dir| dir.join("albion-rust.log"))
}

/// Path of the log file the running process actually opened (if [`init`] ran
/// and the sink could be created).
#[must_use]
pub fn active_log_path() -> Option<&'static Path> {
    LOG_PATH.get().map(PathBuf::as_path)
}

/// Install a panic hook that logs the panic and its backtrace to the log file
/// and drops a `logs/crash-<timestamp>.txt` file the partner can send.
///
/// Call before [`init`] so a panic during subscriber setup is still captured.
pub fn install_panic_hook() {
    let previous = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let payload = crash_text(info);
        tracing::error!("{payload}");
        if let Some(dir) = log_dir()
            && let Err(error) = write_crash_file(&dir, &payload)
        {
            let _ = writeln!(io::stderr(), "could not write crash file: {error}");
        }
        let _ = writeln!(io::stderr(), "{payload}");
        previous(info);
    }));
}

/// Write a crash report into `dir` (`crash-<timestamp>.txt`), returning its path.
pub fn write_crash_file(dir: &Path, payload: &str) -> io::Result<PathBuf> {
    fs::create_dir_all(dir)?;
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(0);
    let path = dir.join(format!("crash-{stamp}.txt"));
    fs::write(&path, payload)?;
    Ok(path)
}

/// Render a panic payload plus location and backtrace into a stable report.
#[must_use]
pub fn crash_text(info: &std::panic::PanicHookInfo<'_>) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "albion-rust panic");
    let _ = writeln!(out, "version: {}", env!("CARGO_PKG_VERSION"));
    if let Some(location) = info.location() {
        let _ = writeln!(
            out,
            "location: {}:{}:{}",
            location.file(),
            location.line(),
            location.column()
        );
    }
    let message = if let Some(text) = info.payload().downcast_ref::<&str>() {
        (*text).to_string()
    } else if let Some(text) = info.payload().downcast_ref::<String>() {
        text.clone()
    } else {
        "(non-string panic payload)".to_string()
    };
    let _ = writeln!(out, "message: {message}");
    let backtrace = std::backtrace::Backtrace::force_capture();
    let _ = writeln!(out, "backtrace:\n{backtrace}");
    if let Some(path) = active_log_path() {
        let _ = writeln!(out, "log: {}", path.display());
    }
    out
}

/// Last `limit` log lines captured in memory (newest last). Used by the
/// in-app "Copy diagnostics" action.
#[must_use]
pub fn recent_lines(limit: usize) -> Vec<String> {
    let ring = LOG_RING.get();
    let Some(ring) = ring else {
        return Vec::new();
    };
    let guard = ring.lock().unwrap_or_else(|error| error.into_inner());
    let start = guard.len().saturating_sub(limit);
    guard[start..].to_vec()
}

fn push_ring(line: &str) {
    let ring = LOG_RING.get_or_init(|| Arc::new(Mutex::new(Vec::new())));
    let mut guard = ring.lock().unwrap_or_else(|error| error.into_inner());
    guard.push(line.to_string());
    if guard.len() > 2000 {
        let excess = guard.len() - 2000;
        guard.drain(..excess);
    }
}

/// Best-effort append sink that writes to the rolling log file and to stderr,
/// both wrapped by a writer that keeps a copy of each line in memory.
fn appending_writer(path: &Path) -> io::Result<File> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    if let Ok(meta) = fs::metadata(path)
        && meta.len() >= MAX_LOG_BYTES
    {
        let rotated = path.with_extension("log.1");
        let _ = fs::rename(path, &rotated);
    }
    OpenOptions::new().create(true).append(true).open(path)
}

struct RollingFile {
    path: PathBuf,
    file: File,
}

impl RollingFile {
    fn open(path: PathBuf) -> io::Result<Self> {
        let file = appending_writer(&path)?;
        Ok(Self { path, file })
    }
}

impl Write for RollingFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.file.write_all(buf)?;
        if let Ok(meta) = self.file.metadata()
            && meta.len() >= MAX_LOG_BYTES
            && let Ok(reopened) = appending_writer(&self.path)
        {
            self.file = reopened;
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

#[derive(Clone)]
struct Sink {
    file: Arc<Mutex<RollingFile>>,
}

impl<'a> MakeWriter<'a> for Sink {
    type Writer = LineWriter<SinkWriter<'a>>;

    fn make_writer(&'a self) -> Self::Writer {
        LineWriter::new(SinkWriter { sink: self })
    }
}

struct SinkWriter<'a> {
    sink: &'a Sink,
}

impl Write for SinkWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if let Ok(mut file) = self.sink.file.lock() {
            let _ = file.write_all(buf);
        }
        io::stderr().write_all(buf)?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        if let Ok(mut file) = self.sink.file.lock() {
            let _ = file.flush();
        }
        io::stderr().flush()
    }
}

/// Per-line writer: the ring buffer and the file only see complete lines
/// (tracing emits event metadata and message through separate `write` calls).
struct LineWriter<S> {
    inner: S,
    pending: Vec<u8>,
}

impl<S: Write> LineWriter<S> {
    fn new(inner: S) -> Self {
        Self {
            inner,
            pending: Vec::new(),
        }
    }

    fn flush_pending(&mut self) -> io::Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let line = std::mem::take(&mut self.pending);
        if let Ok(text) = std::str::from_utf8(&line) {
            let trimmed = text.trim_end();
            if !trimmed.is_empty() {
                push_ring(trimmed);
            }
        }
        self.inner.write_all(&line)
    }
}

impl<S: Write> Write for LineWriter<S> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        for &byte in buf {
            self.pending.push(byte);
            if byte == b'\n' {
                self.flush_pending()?;
            }
        }
        if self.pending.len() >= 8192 {
            self.flush_pending()?;
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.flush_pending()?;
        self.inner.flush()
    }
}

/// Install the global tracing subscriber: stderr for CLI runs plus the rolling
/// log file when the data directory is available. `RUST_LOG` overrides the
/// default filter, same as before.
pub fn init(verbose: bool) {
    let default_filter = if verbose { "debug" } else { "info" };
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new(format!("albion_rust={default_filter},warn")));
    let _ = LOG_RING.get_or_init(|| Arc::new(Mutex::new(Vec::new())));

    let Some(path) = log_file_path() else {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_target(false)
            .with_writer(std::io::stderr)
            .try_init();
        return;
    };

    match RollingFile::open(path.clone()) {
        Ok(file) => {
            let _ = LOG_PATH.set(path);
            let sink = Sink {
                file: Arc::new(Mutex::new(file)),
            };
            let _ = tracing_subscriber::fmt()
                .with_env_filter(filter)
                .with_target(false)
                .with_writer(sink)
                .try_init();
        }
        Err(_) => {
            let _ = tracing_subscriber::fmt()
                .with_env_filter(filter)
                .with_target(false)
                .with_writer(std::io::stderr)
                .try_init();
        }
    }
}

/// Render the diagnostic bundle the partner can paste into chat: version, db
/// path, capture counters, cloud status, freshness summary, last error, and
/// the recent log lines.
#[must_use]
pub fn diagnostics(
    version: &str,
    db_path: &Path,
    capture: Option<&str>,
    cloud: Option<&str>,
    freshness: Option<&str>,
    last_error: Option<&str>,
) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "albion-rust {version}");
    let _ = writeln!(out, "db: {}", db_path.display());
    let _ = writeln!(
        out,
        "log: {}",
        active_log_path()
            .map(|path| path.display().to_string())
            .unwrap_or_else(|| "(stderr only)".to_string())
    );
    if let Some(capture) = capture {
        let _ = writeln!(out, "capture: {capture}");
    }
    if let Some(cloud) = cloud {
        let _ = writeln!(out, "cloud: {cloud}");
    }
    if let Some(freshness) = freshness {
        let _ = writeln!(out, "freshness: {freshness}");
    }
    if let Some(error) = last_error {
        let _ = writeln!(out, "last error: {error}");
    }
    let lines = recent_lines(DIAGNOSTIC_LINES);
    let _ = writeln!(out, "--- last {} log line(s) ---", lines.len());
    for line in lines {
        let _ = writeln!(out, "{line}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crash_file_is_written_into_the_log_directory() {
        let dir = std::env::temp_dir().join(format!("albion-rust-crash-{}", std::process::id()));
        let path = write_crash_file(&dir, "panic: boom\n").expect("write crash file");
        assert!(path.exists());
        assert_eq!(fs::read_to_string(&path).unwrap(), "panic: boom\n");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn rolling_file_rotates_when_the_cap_is_reached() {
        let dir = std::env::temp_dir().join(format!("albion-rust-roll-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let path = dir.join("albion-rust.log");
        fs::create_dir_all(&dir).unwrap();
        fs::write(&path, vec![b'x'; MAX_LOG_BYTES as usize]).unwrap();
        let mut file = RollingFile::open(path.clone()).expect("open rolling file");
        Write::write_all(&mut file, b"new line\n").unwrap();
        assert!(dir.join("albion-rust.log.1").exists());
        assert!(path.exists());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn diagnostics_includes_version_paths_and_recent_lines() {
        let ring = LOG_RING.get_or_init(|| Arc::new(Mutex::new(Vec::new())));
        ring.lock().unwrap().push("probe-line".to_string());
        let bundle = diagnostics(
            "0.1.0",
            Path::new("/tmp/db.sqlite"),
            Some("packets 3"),
            Some("off"),
            Some("all tabs agree"),
            Some("boom"),
        );
        assert!(bundle.contains("albion-rust 0.1.0"));
        assert!(bundle.contains("/tmp/db.sqlite"));
        assert!(bundle.contains("probe-line"));
        assert!(bundle.contains("freshness: all tabs agree"));
        assert!(bundle.contains("last error: boom"));
    }
}

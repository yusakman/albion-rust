use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};

use albion_rust_core::logging;

fn log_dir() -> PathBuf {
    logging::log_dir().expect("data dir")
}

fn crash_files() -> Vec<PathBuf> {
    let Ok(entries) = fs::read_dir(log_dir()) else {
        return Vec::new();
    };
    let mut paths: Vec<PathBuf> = entries
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| {
            path.file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with("crash-"))
        })
        .collect();
    paths.sort();
    paths
}

#[test]
fn init_creates_the_log_file_and_captures_lines() {
    logging::init(true);
    tracing::info!(target: "albion_rust", "logging-sink-probe");

    let path = logging::active_log_path()
        .expect("the file sink is active")
        .to_path_buf();
    assert_eq!(path, log_dir().join("albion-rust.log"));
    let contents = fs::read_to_string(&path).expect("log file created");
    assert!(contents.contains("logging-sink-probe"));
    assert!(
        logging::recent_lines(50)
            .iter()
            .any(|line| line.contains("logging-sink-probe"))
    );
}

#[test]
fn installed_panic_hook_writes_a_crash_file_and_logs_it() {
    static INSTALLED: AtomicBool = AtomicBool::new(false);
    if !INSTALLED.swap(true, Ordering::SeqCst) {
        logging::install_panic_hook();
    }
    logging::init(false);
    let before = crash_files();

    let result = std::panic::catch_unwind(|| panic!("crash-hook-probe"));
    assert!(result.is_err());

    let crash = crash_files()
        .into_iter()
        .find(|path| !before.contains(path))
        .expect("crash file written by the hook");
    let text = fs::read_to_string(&crash).expect("crash file readable");
    assert!(text.contains("crash-hook-probe"), "crash text: {text}");
    assert!(text.contains("location:"));

    let log = fs::read_to_string(logging::active_log_path().expect("log path")).expect("log");
    assert!(log.contains("crash-hook-probe"));
}

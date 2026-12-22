use std::path::{Path, PathBuf};
use std::process::Command;

fn fixtures_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("tests")
        .join("fixtures")
        .join("m2")
}

#[test]
fn fixture_corpus_matches_golden() {
    let dir = fixtures_dir();
    let entries =
        std::fs::read_dir(&dir).unwrap_or_else(|error| panic!("read {}: {error}", dir.display()));

    let mut checked = 0usize;
    for entry in entries {
        let path = entry.expect("dir entry").path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("pcap") {
            continue;
        }
        let expected = path.with_extension("debug.txt");
        assert!(expected.exists(), "missing golden for {}", path.display());
        let output = Command::new(env!("CARGO_BIN_EXE_albion-rust"))
            .args([
                "dump-packet",
                path.to_str().unwrap(),
                "--check",
                expected.to_str().unwrap(),
            ])
            .output()
            .expect("run binary");
        assert!(
            output.status.success(),
            "golden mismatch for {}:\nstdout: {}\nstderr: {}",
            path.display(),
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        checked += 1;
    }

    assert!(checked > 0, "no fixtures found in {}", dir.display());
}

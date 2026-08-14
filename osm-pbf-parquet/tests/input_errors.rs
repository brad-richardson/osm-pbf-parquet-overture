use std::path::{Path, PathBuf};
use std::process::Command;

fn fixture_path(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name)
}

#[test]
fn truncated_blob_is_reported_instead_of_treated_as_eof() {
    let work = Path::new(env!("CARGO_TARGET_TMPDIR")).join("truncated-input");
    if work.exists() {
        std::fs::remove_dir_all(&work).unwrap();
    }
    std::fs::create_dir_all(&work).unwrap();

    let mut bytes = std::fs::read(fixture_path("golden.osm.pbf")).unwrap();
    bytes.truncate(bytes.len() / 2);
    let input = work.join("truncated.osm.pbf");
    std::fs::write(&input, bytes).unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_osm-pbf-parquet"))
        .arg("--input")
        .arg(input)
        .arg("--output")
        .arg(work.join("output"))
        .arg("--worker-threads")
        .arg("2")
        .output()
        .unwrap();

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("BlobRead") || stderr.contains("BlobDecode"),
        "unexpected stderr: {stderr}"
    );
}

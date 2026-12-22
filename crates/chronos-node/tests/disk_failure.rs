//! Runs the real binary against a disk that refuses writes, then against a healthy one.
#![cfg(unix)]

use std::path::Path;
use std::process::{Command, Output};

const NODE: &str = env!("CARGO_BIN_EXE_chronos-node");

/// `ulimit -f 0` makes every append fail with EFBIG, as a full disk would with ENOSPC.
fn run_on_full_disk(wal: &Path) -> Output {
    Command::new("sh")
        .args(["-c", "trap '' XFSZ; ulimit -f 0; exec \"$0\" \"$1\"", NODE])
        .arg(wal)
        .output()
        .unwrap()
}

#[test]
fn a_disk_error_stops_the_process_and_a_restart_recovers() {
    let wal = std::env::temp_dir().join(format!("chronos-full-{}.wal", std::process::id()));
    let _ = std::fs::remove_file(&wal);

    let failed = run_on_full_disk(&wal);
    assert!(!failed.status.success(), "{failed:?}");
    assert!(
        String::from_utf8_lossy(&failed.stderr).contains("node halted"),
        "{failed:?}"
    );
    assert!(
        !String::from_utf8_lossy(&failed.stdout).contains("Ok"),
        "acknowledged a write on a disk that rejects writes: {failed:?}"
    );

    for _ in 0..2 {
        let ok = Command::new(NODE).arg(&wal).output().unwrap();
        assert!(ok.status.success(), "{ok:?}");
        let out = String::from_utf8_lossy(&ok.stdout).into_owned();
        assert!(out.contains("put=") && out.contains("get="), "{out}");
    }
    let _ = std::fs::remove_file(&wal);
}

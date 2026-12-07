//! Black-box tests of the agent binary.

use std::process::{Command, Output};

fn agent() -> Command {
    Command::new(env!("CARGO_BIN_EXE_zoom-local-uploader-agent"))
}

fn run(args: &[&str]) -> Output {
    agent().args(args).output().expect("run agent")
}

#[test]
fn help_describes_usage_and_exits_successfully() {
    for flag in ["--help", "-h"] {
        let output = run(&[flag]);
        assert_eq!(output.status.code(), Some(0), "{flag}");
        let text = String::from_utf8_lossy(&output.stdout);
        assert!(
            text.contains("USAGE:") && text.contains("CONFIG.json"),
            "{text}"
        );
        assert!(text.contains("SIGINT"), "signals are documented: {text}");
    }
}

#[test]
fn version_is_printed() {
    let output = run(&["--version"]);
    assert_eq!(output.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&output.stdout).contains(env!("CARGO_PKG_VERSION")));
}

#[test]
fn unknown_options_are_a_usage_error() {
    let output = run(&["--frobnicate"]);
    assert_eq!(output.status.code(), Some(2));
    let text = String::from_utf8_lossy(&output.stderr);
    assert!(
        text.contains("unknown option: --frobnicate") && text.contains("USAGE:"),
        "{text}"
    );
}

#[test]
fn a_missing_config_is_an_error_not_a_crash() {
    let output = run(&["/nonexistent/agent.json"]);
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("unable to read agent config"));
}

#[test]
fn an_invalid_config_is_reported() {
    let temp = tempfile::tempdir().unwrap();
    let config = temp.path().join("agent.json");
    std::fs::write(&config, "{ not json").unwrap();
    let output = run(&[config.to_str().unwrap()]);
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("invalid agent config"));
}

#[test]
fn a_run_that_leaves_failed_files_exits_non_zero() {
    let temp = tempfile::tempdir().unwrap();
    let zoom = temp.path().join("zoom");
    let good = zoom.join("2026-12-05 09.30.00 Good 111111111");
    let bad = zoom.join("2026-12-05 10.30.00 Bad 222222222");
    std::fs::create_dir_all(&good).unwrap();
    std::fs::create_dir_all(&bad).unwrap();
    std::fs::write(good.join("good.mp4"), b"a recording").unwrap();
    // An empty file can never be uploaded, so its job fails.
    std::fs::write(bad.join("bad.mp4"), b"").unwrap();
    let config = temp.path().join("agent.json");
    let config_json = serde_json::json!({
        "discovery": {"roots": [zoom], "stability_seconds": 0},
        "destination": {"id": "d", "name": "d", "kind": "local",
                        "config": {"root": temp.path().join("dest")}},
        "ledger_path": temp.path().join("ledger.sqlite3"),
    });
    std::fs::write(&config, config_json.to_string()).unwrap();

    let output = run(&[config.to_str().unwrap()]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(3), "{stderr}");
    assert!(
        stderr.contains("will be retried on the next run"),
        "{stderr}"
    );
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["verified"], 1, "the good file is still uploaded");
    assert_eq!(report["failed_jobs"], 1);

    // The failed job is retried by every run and stays reported until its source is gone,
    // so the status does not silently turn green while it is still unprocessed.
    let output = run(&[config.to_str().unwrap()]);
    assert_eq!(output.status.code(), Some(3));
    std::fs::remove_dir_all(&bad).unwrap();
    let output = run(&[config.to_str().unwrap()]);
    assert_eq!(output.status.code(), Some(3));
}

#[test]
fn help_documents_the_exit_statuses() {
    let text = String::from_utf8_lossy(&run(&["--help"]).stdout).into_owned();
    assert!(
        text.contains("EXIT STATUS:") && text.contains("3 "),
        "{text}"
    );
}

/// Needs a POSIX `kill`, so it only runs on Unix.
#[cfg(unix)]
mod graceful_stop {
    use super::agent;
    use std::path::Path;
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    fn write_config(path: &Path, zoom: &Path, dest: &Path, ledger: &Path, throttled: bool) {
        let limits = if throttled {
            serde_json::json!({"bytes_per_second": 20_000, "chunk_bytes": 10_000})
        } else {
            serde_json::json!({})
        };
        let config = serde_json::json!({
            "discovery": {"roots": [zoom], "stability_seconds": 0},
            "destination": {"id": "d", "name": "d", "kind": "local", "config": {"root": dest}},
            "limits": limits,
            "ledger_path": ledger,
        });
        std::fs::write(path, config.to_string()).unwrap();
    }

    fn part_files(dir: &Path) -> usize {
        fn walk(dir: &Path) -> usize {
            std::fs::read_dir(dir)
                .map(|entries| {
                    entries
                        .flatten()
                        .map(|entry| {
                            let path = entry.path();
                            if path.is_dir() {
                                walk(&path)
                            } else {
                                usize::from(path.extension().is_some_and(|ext| ext == "part"))
                            }
                        })
                        .sum()
                })
                .unwrap_or(0)
        }
        walk(dir)
    }

    #[test]
    fn sigint_stops_gracefully_and_the_next_run_finishes_the_upload() {
        let temp = tempfile::tempdir().unwrap();
        let zoom = temp.path().join("zoom");
        let folder = zoom.join("2026-12-05 09.30.00 Long recording 111111111");
        std::fs::create_dir_all(&folder).unwrap();
        let data: Vec<u8> = (0..400_000_u32).map(|n| (n % 251) as u8).collect();
        std::fs::write(folder.join("video.mp4"), &data).unwrap();
        let dest = temp.path().join("dest");
        let ledger = temp.path().join("ledger.sqlite3");
        let slow = temp.path().join("slow.json");
        let fast = temp.path().join("fast.json");
        write_config(&slow, &zoom, &dest, &ledger, true);
        write_config(&fast, &zoom, &dest, &ledger, false);

        let mut child = agent()
            .arg(&slow)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        // Wait until the transfer is demonstrably under way.
        let deadline = Instant::now() + Duration::from_secs(15);
        while part_files(&dest) == 0 {
            assert!(Instant::now() < deadline, "upload never started");
            std::thread::sleep(Duration::from_millis(50));
        }
        Command::new("kill")
            .args(["-INT", &child.id().to_string()])
            .status()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(15);
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if Instant::now() > deadline {
                child.kill().ok();
                panic!("the agent ignored SIGINT");
            }
            std::thread::sleep(Duration::from_millis(50));
        };
        let output = child.wait_with_output().unwrap();
        assert_eq!(
            status.code(),
            Some(130),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let report: serde_json::Value =
            serde_json::from_slice(&output.stdout).expect("a report is printed");
        assert_eq!(report["stopped"], 1);
        assert_eq!(report["verified"], 0);
        assert_eq!(part_files(&dest), 1, "progress is kept for resuming");

        let output = agent().arg(&fast).output().unwrap();
        assert_eq!(
            output.status.code(),
            Some(0),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(
            (report["verified"].clone(), report["manifested"].clone()),
            (1.into(), 1.into())
        );
        assert_eq!(part_files(&dest), 0);
    }
}

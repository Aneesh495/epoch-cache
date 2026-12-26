use std::process::Command;

#[test]
fn missing_replay_input_names_the_path_without_debug_formatting() {
    let output = Command::new(env!("CARGO_BIN_EXE_epoch-cache"))
        .args([
            "replay",
            "--input",
            "/no/such/epoch-trace.csv",
            "--out",
            "/tmp/epoch-cache-missing-out",
            "--name",
            "trial",
        ])
        .output()
        .expect("run epoch-cache");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("cannot read trace /no/such/epoch-trace.csv"),
        "{stderr}"
    );
    assert!(!stderr.contains("Os {"), "{stderr}");
}

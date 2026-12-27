use std::process::Command;

#[test]
fn causes_flag_prints_the_release_bytes_without_a_connection_or_settings() {
    let dir = tempfile::tempdir().unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_ck-colliculus"))
        .arg("--causes")
        .current_dir(dir.path())
        .env_clear()
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty());
    assert_eq!(output.stdout, include_bytes!("../causes-colliculus.json"));
}

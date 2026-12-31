use std::ffi::OsStr;
use std::process::Command;

#[test]
fn retired_task_gateway_rejects_every_nonempty_value() {
    const KEY: &str = "PROOFMESH_GOLDBACH_TASK_GATEWAY";
    let dir = tempfile::tempdir().unwrap();
    let mut status = Command::new(env!("CARGO_BIN_EXE_pm-goldbach-adapter"));
    status
        .arg("status")
        .current_dir(dir.path())
        .env_clear()
        .env("PROOFMESH_BASE_URL", "http://127.0.0.1");

    assert!(status.output().unwrap().status.success());
    assert!(status.env(KEY, "").output().unwrap().status.success());

    let mut check = |value: &OsStr| {
        let result = status.env(KEY, value).output().unwrap();
        assert_eq!(result.status.code(), Some(1), "value {value:?}");
        let error = String::from_utf8(result.stderr).unwrap();
        assert!(error.contains(KEY) && error.contains("use the v4 delivery mode"));
    };
    for value in ["1", "true", "TRUE", "yes", " enabled ", "0", "false", " \t"] {
        check(OsStr::new(value));
    }
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        check(OsStr::from_bytes(b"\xff"));
    }
}

#[test]
fn catalogue_mirror_requires_explicit_opt_in_even_with_a_legacy_budget() {
    let dir = tempfile::tempdir().unwrap();
    let mut status = Command::new(env!("CARGO_BIN_EXE_pm-goldbach-adapter"));
    status
        .arg("status")
        .current_dir(dir.path())
        .env_clear()
        .env("PROOFMESH_BASE_URL", "http://127.0.0.1")
        .env("PROOFMESH_RUST_GOLDBACH_IMPORT_MAX", "999");
    for (flag, expected) in [
        (None, false),
        (Some("1"), true),
        (Some("0"), false),
        (Some("typo"), false),
    ] {
        if let Some(value) = flag {
            status.env("PROOFMESH_GOLDBACH_V4_STATIC_MIRROR", value);
        }
        let result = status.output().unwrap();
        assert!(result.status.success());
        let report: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        assert_eq!(report["v4_static_mirror"], expected);
        assert_eq!(report["db_initialized"], false);
    }
}

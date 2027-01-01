//! Prebuilt Store and disposable private root for Linux process tests.
use std::{env, fs::Permissions, os::unix::fs::PermissionsExt};
use tempfile::TempDir;

pub(super) fn executable() -> String {
    let path = match env::var_os("MOLY_TEST_STORE_BIN") {
        Some(path) => std::path::absolute(path).expect("absolute Store executable"),
        None => env::current_exe()
            .expect("test executable")
            .parent()
            .and_then(|deps| deps.parent())
            .expect("test profile directory")
            .join("moly-store"),
    };
    assert!(
        path.is_file(),
        "build moly-store or set MOLY_TEST_STORE_BIN"
    );
    path.to_str().expect("UTF-8 Store path").to_owned()
}

pub(super) fn root() -> TempDir {
    tempfile::Builder::new()
        .permissions(Permissions::from_mode(0o700))
        .tempdir()
        .expect("private Store root")
}

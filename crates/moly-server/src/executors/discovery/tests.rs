use super::*;

type TestResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;

#[tokio::test]
async fn discovery_and_reads_share_the_same_relative_path_policy() -> TestResult {
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    fs::create_dir(root.join("src")).await?;
    fs::write(root.join("a.txt"), "hello").await?;
    fs::create_dir(root.join(".hidden")).await?;
    fs::write(root.join(".hidden/file"), "excluded").await?;
    for name in [
        ".env",
        ".env.local",
        "key.PEM",
        "target",
        "Credentials.json",
        "id_rsa",
    ] {
        fs::write(root.join(name), "excluded").await?;
    }
    let result = execute(&root, LIST, &json!({"path":"."})).await?;
    assert_eq!(
        result,
        json!({"entries":[{"kind":"file","path":"a.txt"},{"kind":"directory","path":"src"}],"truncated":false})
    );
    for path in [
        ".env",
        ".hidden/file",
        "key.PEM",
        "target",
        "Credentials.json",
        "id_rsa",
        "../outside",
        "/",
        "src/../a.txt",
        "a.txt:stream",
        "C:\\private",
    ] {
        for tool in [LIST, "read_file"] {
            assert_eq!(
                execute(&root, tool, &json!({"path":path})).await,
                Err(ReadFailure::PermissionDenied)
            );
        }
    }
    for args in [
        json!({}),
        json!({"path":""}),
        json!({"path":true}),
        json!({"path":".","recursive":true}),
    ] {
        assert_eq!(
            execute(&root, LIST, &args).await,
            Err(ReadFailure::InvalidDirectoryArguments)
        );
    }
    assert_eq!(
        execute(&root, LIST, &json!({"path":"a.txt"})).await,
        Err(ReadFailure::NotDirectory)
    );
    assert_eq!(
        execute(&root, LIST, &json!({"path":"missing"})).await,
        Err(ReadFailure::NotFound)
    );
    Ok(())
}

#[tokio::test]
async fn discovery_validates_input_bounds_before_the_first_lookup() -> TestResult {
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    // Missing first components distinguish admitted requests from policy
    // refusals without depending on the OS's maximum absolute path length.
    let depth = ["d"; MAX_COMPONENTS].join("/");
    let bytes = vec!["b".repeat(127); 8].join("/") + "x";
    assert_eq!(bytes.len(), MAX_PATH_BYTES);
    for (at_limit, over) in [
        (&bytes, format!("{bytes}x")),
        (&depth, format!("{depth}/d")),
    ] {
        for tool in [LIST, "read_file"] {
            assert_eq!(
                execute(&root, tool, &json!({"path":at_limit})).await,
                Err(ReadFailure::NotFound)
            );
            assert_eq!(
                execute(&root, tool, &json!({"path":over})).await,
                Err(ReadFailure::PermissionDenied)
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn all_limits_signal_partial_results_including_a_scan_of_skipped_files() -> TestResult {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    for i in 0..MAX_SCAN {
        fs::write(root.join(format!(".hidden{i}")), "").await?;
    }
    assert_eq!(
        list(root, "").await?,
        json!({"entries":[],"truncated":false})
    );
    fs::write(root.join(".one_more"), "").await?;
    assert_eq!(
        list(root, "").await?,
        json!({"entries":[],"truncated":true})
    );
    let dir = tempfile::tempdir()?;
    for i in 0..=MAX_ENTRIES {
        fs::write(dir.path().join(format!("{i:03}")), "").await?;
    }
    let result = list(dir.path(), "").await?;
    assert_eq!(result["truncated"], true);
    let entries = result["entries"].as_array().ok_or("entries missing")?;
    assert_eq!(entries.len(), MAX_ENTRIES);
    assert_eq!(entries[0]["path"], "000");
    let result = list(dir.path(), &"a".repeat(220)).await?;
    assert_eq!(result["truncated"], true);
    assert!(result["entries"].as_array().ok_or("entries missing")?.len() < MAX_ENTRIES);
    assert!(result.to_string().len() <= MAX_OUTPUT);
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn links_are_not_advertised_or_followed() -> TestResult {
    use std::os::unix::fs::symlink;
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    fs::create_dir(root.join(".private")).await?;
    fs::write(root.join(".private/data"), "excluded").await?;
    symlink(root.join(".private"), root.join("alias"))?;
    symlink(root.join(".private/data"), root.join("file"))?;
    assert_eq!(
        list(&root, "").await?,
        json!({"entries":[],"truncated":false})
    );
    assert_paths_denied(&root, &["alias/data", "file", "alias"]).await?;
    assert_excluded_children_do_not_truncate(&root).await
}

// Exercise the logical prefix limits independently of the host's maximum
// absolute path length. Only otherwise visible children count as omitted.
#[cfg(any(unix, windows))]
async fn assert_excluded_children_do_not_truncate(root: &Path) -> TestResult {
    let limits = ["a"; MAX_COMPONENTS].join("/");
    let bytes = "b".repeat(MAX_PATH_BYTES);
    for boundary in [&limits, &bytes] {
        assert_eq!(
            list(root, boundary).await?,
            json!({"entries":[],"truncated":false})
        );
    }
    fs::write(root.join("child"), "").await?;
    for boundary in [&limits, &bytes] {
        assert_eq!(
            list(root, boundary).await?,
            json!({"entries":[],"truncated":true})
        );
    }
    Ok(())
}

// APFS rejects creation of invalid UTF-8 names with EILSEQ.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn non_utf8_names_signal_incomplete_results() -> TestResult {
    use std::os::unix::ffi::OsStrExt;
    let dir = tempfile::tempdir()?;
    fs::write(dir.path().join(std::ffi::OsStr::from_bytes(b"bad\xff")), "").await?;
    assert_eq!(
        list(dir.path(), "").await?,
        json!({"entries":[],"truncated":true})
    );
    Ok(())
}

#[cfg(windows)]
#[tokio::test]
async fn windows_hidden_ancestors_junctions_and_aliases_are_excluded() -> TestResult {
    use std::process::Command;
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    fs::create_dir(root.join("private")).await?;
    fs::write(root.join("private/data"), "excluded").await?;
    fs::write(root.join("hidden"), "excluded").await?;
    let system =
        PathBuf::from(std::env::var_os("SystemRoot").ok_or("missing SystemRoot")?).join("System32");
    for name in ["private", "hidden"] {
        assert!(
            Command::new(system.join("attrib.exe"))
                .args(["+H", name])
                .current_dir(dir.path())
                .output()?
                .status
                .success()
        );
    }
    // A directory junction does not require symbolic-link privileges.
    assert!(
        Command::new(system.join("cmd.exe"))
            .args(["/d", "/c", "mklink", "/J", "alias", "private"])
            .current_dir(dir.path())
            .output()?
            .status
            .success()
    );
    assert_eq!(
        list(&root, "").await?,
        json!({"entries":[],"truncated":false})
    );
    assert_paths_denied(
        &root,
        &[
            "private",
            "private/data",
            "hidden",
            "alias",
            "alias/data",
            "name.",
            "name ",
            "PRIVATE~1",
        ],
    )
    .await?;
    assert_excluded_children_do_not_truncate(&root).await
}

#[cfg(any(unix, windows))]
async fn assert_paths_denied(root: &Path, paths: &[&str]) -> TestResult {
    for path in paths {
        for tool in [LIST, "read_file"] {
            assert_eq!(
                execute(root, tool, &json!({"path":path})).await,
                Err(ReadFailure::PermissionDenied)
            );
        }
    }
    Ok(())
}

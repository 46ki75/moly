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

#[tokio::test]
async fn windows_preserve_original_lines_and_make_bounded_progress() -> TestResult {
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    let read = async |start: u64, count: usize| {
        execute(
            &root,
            "read_lines",
            &json!({"path":"file","start_line":start,"count":count}),
        )
        .await
    };
    let file = root.join("file");
    fs::write(&file, "a\r\n\nβ").await?;
    assert_eq!(
        read(1, 2).await?,
        json!({"content":"a\r\n\n","start_line":1,"next_line":3})
    );
    assert_eq!(
        read(3, 200).await?,
        json!({"content":"β","start_line":3,"next_line":null})
    );
    assert_eq!(
        read(4, 1).await?,
        json!({"content":"","start_line":4,"next_line":null})
    );
    assert_eq!(read(0, 1).await, Err(ReadFailure::InvalidWindow));
    assert_eq!(read(1, 0).await, Err(ReadFailure::InvalidWindow));
    assert_eq!(read(1, 201).await, Err(ReadFailure::InvalidWindow));
    let available = MAX_OUTPUT - moly_protocol::workspace::WINDOW_ENVELOPE_BYTES;
    let exact = "\0".repeat(available / 6) + &"x".repeat(available % 6);
    fs::write(&file, &exact).await?;
    let result = read(1, 1).await?;
    assert!(result["content"] == exact && result.to_string().len() <= MAX_OUTPUT);
    fs::write(&file, exact + "x").await?;
    assert_eq!(read(1, 1).await, Err(ReadFailure::LineTooLarge));

    let row = "\\".repeat(5000) + "\n";
    fs::write(&file, row.repeat(2)).await?;
    for start in 1..=2 {
        let result = read(start, 2).await?;
        assert!(result.to_string().len() <= MAX_OUTPUT);
        assert!(result["content"] == row);
        assert_eq!(
            result["next_line"],
            if start == 1 { json!(2) } else { Value::Null }
        );
    }
    fs::write(&file, format!("ok\n{}\nend", "x".repeat(32000))).await?;
    assert_eq!(
        read(1, 200).await?,
        json!({"content":"ok\n","start_line":1,"next_line":2})
    );
    assert_eq!(read(2, 1).await, Err(ReadFailure::LineTooLarge));
    assert_eq!(
        read(3, 1).await?,
        json!({"content":"end","start_line":3,"next_line":null})
    );
    Ok(())
}

#[tokio::test]
async fn search_groups_one_based_literal_hits_without_claiming_false_absence() -> TestResult {
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    fs::write(root.join("a"), "β.* β.*\nβ\nβ.*\n").await?;
    fs::write(root.join("b"), "no matches\n").await?;
    fs::write(root.join("c"), "β.*\n").await?;
    let search = async |query: &str| {
        execute(
            &root,
            "search_text",
            &json!({"paths":["c","b","a"],"query":query}),
        )
        .await
    };
    assert_eq!(
        search("β.*").await?,
        json!({"matches":[{"path":"c","lines":[1]},{"path":"a","lines":[1,3]}],"truncated":false})
    );
    assert_eq!(
        search("Β.*").await?,
        json!({"matches":[],"truncated":false})
    );
    for invalid in ["", "\n", "\r", &"β".repeat(129)] {
        assert_eq!(search(invalid).await, Err(ReadFailure::InvalidSearch));
    }
    fs::write(root.join("a"), "hit\n".repeat(64)).await?;
    let exact = search("hit").await?;
    assert_eq!(exact["truncated"], false);
    assert_eq!(
        exact["matches"][0]["lines"]
            .as_array()
            .ok_or("missing hits")?
            .len(),
        64
    );
    fs::write(root.join("a"), "hit\n".repeat(65)).await?;
    let partial = search("hit").await?;
    assert_eq!(partial["truncated"], true);
    assert_eq!(partial["matches"], exact["matches"]);
    // The cap spans files; a further file alone does not imply truncation.
    fs::write(root.join("c"), "split\n".repeat(64)).await?;
    let first = search("split").await?;
    assert_eq!(first["truncated"], false);
    assert_eq!(
        first["matches"][0]["lines"].as_array().ok_or("hits")?.len(),
        64
    );
    fs::write(root.join("b"), "split\n").await?;
    let more = search("split").await?;
    assert_eq!(more["truncated"], true);
    assert_eq!(more["matches"], first["matches"]);
    fs::write(root.join("a"), "z".repeat(65536)).await?;
    assert_eq!(
        search("zz").await?,
        json!({"matches":[{"path":"a","lines":[1]}],"truncated":false})
    );
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn escaped_search_groups_stay_inside_the_compact_json_budget() -> TestResult {
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    let prefix = vec!["\"".repeat(180); 4].join("/");
    fs::create_dir_all(root.join(&prefix)).await?;
    let mut paths = Vec::new();
    for i in 0..16 {
        let path = format!("{prefix}/{i}");
        fs::write(root.join(&path), "needle").await?;
        paths.push(path);
    }
    let result = execute(
        &root,
        "search_text",
        &json!({"paths":paths,"query":"needle"}),
    )
    .await?;
    assert!(result.to_string().len() <= MAX_OUTPUT);
    assert_eq!(result["truncated"], true);
    let matches = result["matches"].as_array().ok_or("missing groups")?;
    assert!((1..paths.len()).contains(&matches.len()));
    for (path, group) in paths.iter().zip(matches) {
        assert!(group == &json!({"path":path,"lines":[1]}));
    }
    Ok(())
}

#[tokio::test]
async fn observations_reject_invalid_shapes_and_share_file_limits() -> TestResult {
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    for args in [
        json!({"paths":[],"query":"e"}),
        json!({"paths":["a","a"],"query":"e"}),
        json!({"paths":(0..17).map(|i|i.to_string()).collect::<Vec<_>>(),"query":"e"}),
        json!({"paths":["a"],"query":"e","regex":true}),
        json!({"paths":[null],"query":"e"}),
    ] {
        assert_eq!(
            execute(&root, "search_text", &args).await,
            Err(ReadFailure::InvalidSearch)
        );
    }
    for args in [
        json!({"path":"a","start_line":1}),
        json!({"path":"a","start_line":-1,"count":1}),
        json!({"path":"a","start_line":1,"count":1,"extra":true}),
        json!(["a", 1, 1]),
    ] {
        assert_eq!(
            execute(&root, "read_lines", &args).await,
            Err(ReadFailure::InvalidWindow)
        );
    }
    fs::write(root.join("good"), "hit").await?;
    fs::write(root.join(".env"), "hit").await?;
    fs::write(root.join("binary"), b"hit\n\xff").await?;
    fs::write(root.join("huge"), "x".repeat(65537)).await?;
    for (path, error) in [
        (".env", ReadFailure::PermissionDenied),
        ("../escape", ReadFailure::PermissionDenied),
        ("binary", ReadFailure::InvalidUtf8),
        ("huge", ReadFailure::TooLarge),
        ("missing", ReadFailure::NotFound),
    ] {
        for (name, args) in [
            ("read_lines", json!({"path":path,"start_line":1,"count":1})),
            ("search_text", json!({"paths":["good",path],"query":"hit"})),
        ] {
            assert_eq!(
                execute(&root, name, &args).await.expect_err("must fail"),
                error
            );
        }
    }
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
        for (tool, args) in [
            (LIST, json!({"path":path})),
            ("read_file", json!({"path":path})),
            ("read_lines", json!({"path":path,"start_line":1,"count":1})),
            ("search_text", json!({"paths":[path],"query":"x"})),
        ] {
            assert_eq!(
                execute(root, tool, &args).await,
                Err(ReadFailure::PermissionDenied)
            );
        }
    }
    Ok(())
}

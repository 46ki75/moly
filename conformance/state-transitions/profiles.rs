//! Named chat profiles at the CLI, Agent Server and bundled Provider boundaries.
use super::*;
use std::collections::{BTreeMap, HashSet};

type Settings = BTreeMap<&'static str, String>;

fn settings(listener: &TcpListener) -> Result<Settings, TestError> {
    let base = format!("http://{}", listener.local_addr()?);
    let mut catalog = json!({});
    let mut bindings = json!({});
    for (name, id, provider, model) in [
        ("work", "TEAM", "openai-x-api-key", "named-model"),
        ("other", "GO", "opencode-go", "other-model"),
        ("local", "LOCAL", "openai", "local-model"),
    ] {
        let mut scope = json!({
            "provider": provider, "sessionStore": "ephemeral", "credentialStore": "memory"
        });
        if name != "local" {
            scope["credentialRef"] = json!(format!("{name}-key"));
        }
        catalog[name] = scope.clone();
        catalog[name]["model"] = json!(model);
        bindings[name] = scope;
        bindings[name]["id"] = json!(id);
    }
    Ok(BTreeMap::from([
        ("MOLY_PROFILE", "work".into()),
        ("MOLY_PROFILES", catalog.to_string()),
        ("MOLY_PROFILE_BINDINGS", bindings.to_string()),
        ("MOLY_PROFILE_ENDPOINT_TEAM", format!("{base}/team")),
        ("MOLY_PROFILE_ENDPOINT_GO", format!("{base}/go")),
        ("MOLY_PROFILE_ENDPOINT_LOCAL", format!("{base}/local")),
        ("MOLY_PROFILE_KEY_TEAM", "canary-team".into()),
        ("MOLY_PROFILE_KEY_GO", "canary-go".into()),
        ("MOLY_PROFILE_KEY_LOCAL", "canary-unreferenced".into()),
        ("MOLY_PROVIDER_EXECUTABLE", "missing-provider".into()),
        ("MOLY_PROVIDER", "openai".into()),
        ("MOLY_MODEL", "ambient-model".into()),
        ("MOLY_MODEL_ENDPOINT", format!("{base}/ambient")),
        ("MOLY_API_KEY", "canary-ambient".into()),
    ]))
}

async fn submit(
    args: &[&str],
    directory: &tempfile::TempDir,
    settings: &Settings,
    input: &str,
) -> Result<Cli, TestError> {
    let env: Vec<_> = settings.iter().map(|(&key, value)| (key, value)).collect();
    let mut binary = std::path::PathBuf::from(env!("CARGO_BIN_EXE_moly"));
    if std::env::var_os("MOLY_TEST_PROVIDER_BIN").is_some() {
        // The production allowlist deliberately ignores executable overrides.
        // Install the test pair side by side instead, once per fixture.
        let suffix = std::env::consts::EXE_SUFFIX;
        let sibling = directory
            .path()
            .join(format!("moly-provider-openai{suffix}"));
        let staged = directory.path().join(format!("moly{suffix}"));
        if !staged.exists() {
            std::fs::copy(
                provider_process::provider(json!({}))?.command.executable,
                sibling,
            )?;
            std::fs::copy(binary, &staged)?;
        }
        binary = staged;
    }
    let mut cli = Cli::spawn_binary(&binary, args, directory.path(), &env)?;
    assert_eq!(cli.prompt().await?, "moly> ");
    cli.send(input).await?;
    Ok(cli)
}

#[tokio::test]
async fn profile_flag_precedes_environment_and_never_overwrites_an_attachment()
-> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(20), async {
        let (directory, endpoint, mut server, listener, observer) = fixture(false).await?;
        let env = settings(&listener)?;
        for args in [
            &["--profile", "local", "--direct"][..],
            &["--connect", &endpoint, "--profile", "local"],
            // A second CLI cannot apply its own selection to this Server.
            &["--profile", "other", "--connect", &endpoint],
        ] {
            let mut cli = submit(args, &directory, &env, "first\n").await?;
            let (headers, body, stream) = http_request(&listener).await?;
            assert!(headers.starts_with("POST /local HTTP/1.1\r\n"));
            assert_eq!(body["model"], "local-model");
            assert!(!headers.contains("canary"));
            if args.contains(&"--direct") {
                assert!(body.get("tools").is_none());
                assert_eq!(observer.config().await?.revision, 0);
            } else {
                cli.session(&server).await?;
                assert_eq!(observer.config().await?.revision, 1);
            }
            respond(stream, 200, "done").await?;
            assert_eq!(cli.finish().await?, ("done\nmoly> ".into(), String::new()));
        }
        observer.close();
        server.stop().await?;
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn unknown_flag_selection_never_retries_the_environment_profile() -> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(12), async {
        let (directory, endpoint, mut server, listener, observer) = fixture(false).await?;
        let env = settings(&listener)?;
        let mut cli = submit(
            &["--profile", "canary", "--connect", &endpoint],
            &directory,
            &env,
            "first\n",
        )
        .await?;
        tokio::select! {
            biased;
            _ = listener.accept() => return Err("selected an ambient profile".into()),
            prompt = cli.prompt() => assert_eq!(prompt?, "moly> "),
        }
        let (_, error) = cli.finish().await?;
        assert!(error.contains("unknown profile") && !error.contains("canary"));
        assert_eq!(observer.config().await?.revision, 0);
        observer.close();
        server.stop().await?;
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn both_hosts_use_only_the_selected_binding_and_fresh_key_slots() -> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(30), async {
        let mut slots = HashSet::new();
        for (name, path, model) in [
            ("work", "/team", "named-model"),
            ("other", "/go", "other-model"),
            ("local", "/local", "local-model"),
            ("work", "/team", "named-model"), // A second setup must not reuse the first slot.
        ] {
            let (directory, endpoint, mut server, listener, observer) = fixture(false).await?;
            let mut env = settings(&listener)?;
            env.insert("MOLY_PROFILE", name.into());
            for args in [&["--direct"][..], &["--connect", &endpoint]] {
                let mut cli = submit(args, &directory, &env, "hello\n").await?;
                let (headers, body, stream) = tokio::select! {
                    request = http_request(&listener) => request?,
                    _ = cli.prompt() => return Err("named profile did not reach HTTP".into()),
                };
                assert!(headers.starts_with(&format!("POST {path} HTTP/1.1\r\n")));
                assert_eq!(body["model"], model);
                assert!(!body.to_string().contains("canary"));
                let lower = headers.to_ascii_lowercase();
                let keys = lower.matches("canary").count();
                assert_eq!(keys, usize::from(name != "local"));
                match name {
                    "work" => chat_headers::assert_gateway_auth(&headers, "canary-team"),
                    "other" => {
                        assert!(lower.contains("authorization: bearer canary-go\r\n"));
                        assert!(lower.contains("x-opencode-session:"));
                        assert!(!lower.contains("x-api-key:"));
                    }
                    _ => {
                        assert!(!lower.contains("authorization:") && !lower.contains("x-api-key:"))
                    }
                }
                let snapshot = observer.config().await?;
                if args == ["--direct"] {
                    assert!(body.get("tools").is_none());
                    assert!(snapshot.revision == 0 && snapshot.config.is_none());
                } else {
                    cli.session(&server).await?;
                    assert_eq!(body["tools"][0]["function"]["name"], "read_file");
                    assert_eq!(snapshot.revision, 1);
                    let config = snapshot.config.ok_or("missing config")?;
                    assert!(!serde_json::to_string(&config)?.contains("canary"));
                    if name == "local" {
                        assert!(config.secret_ref.is_none());
                    } else {
                        let slot = config.secret_ref.ok_or("missing API key slot")?;
                        let id = slot.strip_prefix("cli-api-key-").ok_or("unexpected slot")?;
                        let id: moly_client::protocol::ConnectionId =
                            serde_json::from_value(json!(id))?;
                        assert!(slots.insert(id), "reused API key slot");
                    }
                }
                respond(stream, 200, "done").await?;
                let (stdout, stderr) = cli.finish().await?;
                assert_eq!(stdout, "done\nmoly> ");
                assert!(stderr.is_empty());
            }
            observer.close();
            server.stop().await?;
        }
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn rejected_selections_never_grant_access_or_fall_back() -> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(45), async {
        let (directory, endpoint, mut server, listener, observer) = fixture(false).await?;
        let base = settings(&listener)?;
        let swapped = base["MOLY_PROFILES"].replace("work-key", "other-key");
        let bad_url = format!("{}#canary-fragment", base["MOLY_PROFILE_ENDPOINT_TEAM"]);
        for (name, variable, value) in [
            ("work", "MOLY_PROFILE", Some("canary-unknown")),
            ("work", "MOLY_PROFILE_BINDINGS", Some("{}")),
            ("work", "MOLY_PROFILES", Some(swapped.as_str())),
            ("work", "MOLY_PROFILES", Some("{canary-catalog")),
            ("work", "MOLY_PROFILE_BINDINGS", Some("{canary-policy")),
            ("work", "MOLY_PROFILE_KEY_TEAM", None),
            ("work", "MOLY_PROFILE_KEY_TEAM", Some("canary invalid")),
            ("other", "MOLY_PROFILE_KEY_GO", None),
            ("work", "MOLY_PROFILE_ENDPOINT_TEAM", Some(bad_url.as_str())),
            ("work", "MOLY_PROFILE_ENDPOINT_TEAM", None),
            ("other", "MOLY_PROFILE_ENDPOINT_GO", None),
            ("local", "MOLY_PROFILE_ENDPOINT_LOCAL", None),
        ] {
            let mut env = base.clone();
            env.insert("MOLY_PROFILE", name.into());
            env.remove(variable);
            if let Some(value) = value {
                env.insert(variable, value.into());
            }
            // Exercise setup without inference even if a public endpoint default regresses.
            let input = if variable.starts_with("MOLY_PROFILE_ENDPOINT_") && value.is_none() {
                "/auth\n"
            } else {
                "not submitted\n"
            };
            for args in [&["--direct"][..], &["--connect", &endpoint]] {
                let mut cli = submit(args, &directory, &env, input).await?;
                tokio::select! {
                    biased;
                    _ = listener.accept() => return Err("HTTP after rejected selection".into()),
                    prompt = cli.prompt() => assert_eq!(prompt?, "moly> "),
                }
                let (stdout, error) = cli.finish().await?;
                assert!(stdout.is_empty() && !error.contains("canary"));
                let expected = if variable.starts_with("MOLY_PROFILE_KEY_") {
                    "error: invalid_secret:"
                } else {
                    "error: invalid_config:"
                };
                assert!(error.starts_with(expected), "{name}/{variable} {args:?}");
                assert_eq!(error.lines().count(), 1);
                let snapshot = observer.config().await?;
                assert!(snapshot.revision == 0 && snapshot.config.is_none());
            }
        }
        observer.close();
        server.stop().await?;
        Ok::<_, TestError>(())
    })
    .await?
}

// Linux permits a single environment entry larger than the credential limit.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn oversized_named_key_never_reaches_either_provider_host() -> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(15), async {
        let (directory, endpoint, mut server, listener, observer) = fixture(false).await?;
        let mut env = settings(&listener)?;
        env.insert(
            "MOLY_PROFILE_KEY_TEAM",
            "x".repeat(moly_client::protocol::MAX_CREDENTIAL_BYTES + 1),
        );
        for args in [&["--direct"][..], &["--connect", &endpoint]] {
            let mut cli = submit(args, &directory, &env, "first\n").await?;
            tokio::select! {
                biased;
                _ = listener.accept() => return Err("oversized key reached HTTP".into()),
                prompt = cli.prompt() => assert_eq!(prompt?, "moly> "),
            }
            assert_eq!(observer.config().await?.revision, 0);
            assert!(
                cli.finish()
                    .await?
                    .1
                    .contains("invalid_secret: named credential")
            );
        }
        observer.close();
        server.stop().await?;
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn authenticated_bindings_cannot_publish_keyless_configuration() -> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(15), async {
        let (directory, endpoint, mut server, listener, observer) = fixture(false).await?;
        for name in ["other", "work"] {
            let mut env = settings(&listener)?;
            env.insert("MOLY_PROFILE", name.into());
            for variable in ["MOLY_PROFILES", "MOLY_PROFILE_BINDINGS"] {
                let mut policy: Value = serde_json::from_str(&env[variable])?;
                policy[name]
                    .as_object_mut()
                    .ok_or("missing scope")?
                    .remove("credentialRef");
                env.insert(variable, policy.to_string());
            }
            for args in [&["--connect", &endpoint][..], &["--direct"]] {
                let mut cli = submit(args, &directory, &env, "first\n").await?;
                assert_eq!(cli.prompt().await?, "moly> ");
                let (_, diagnostic) = cli.finish().await?;
                assert_eq!(observer.config().await?.revision, 0);
                assert!(diagnostic.contains("invalid_secret: named credential"));
            }
        }
        observer.close();
        server.stop().await?;
        Ok::<_, TestError>(())
    })
    .await?
}

#[cfg(unix)]
#[tokio::test]
async fn named_oauth_never_infers_a_scope_or_state_location() -> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(20), async {
        let (directory, endpoint, mut server, listener, observer) = fixture(false).await?;
        let legacy = directory.path().join("legacy.json");
        let selected = directory.path().join("selected.json");
        for (scope, path) in [
            (false, Some(selected.as_path())),
            (true, None),
            (true, Some(std::path::Path::new("relative.json"))),
        ] {
            let mut env = settings(&listener)?;
            env.insert(
                "MOLY_AUTH_STATE_FILE",
                legacy.to_string_lossy().into_owned(),
            );
            if let Some(path) = path {
                env.insert(
                    "MOLY_PROFILE_AUTH_STATE_TEAM",
                    path.to_string_lossy().into_owned(),
                );
            }
            for variable in ["MOLY_PROFILES", "MOLY_PROFILE_BINDINGS"] {
                let mut policy: Value = serde_json::from_str(&env[variable])?;
                policy["work"]["provider"] = json!("openai-codex");
                if !scope {
                    policy["work"]
                        .as_object_mut()
                        .ok_or("missing profile")?
                        .remove("credentialRef");
                }
                env.insert(variable, policy.to_string());
            }
            for args in [&["--direct"][..], &["--connect", &endpoint]] {
                let mut cli = submit(args, &directory, &env, "/auth\n").await?;
                assert_eq!(cli.prompt().await?, "moly> ");
                let (_, diagnostic) = cli.finish().await?;
                for name in ["legacy.json", "selected.json", "relative.json"] {
                    assert!(!directory.path().join(name).exists());
                    assert!(!directory.path().join(format!("{name}.lock")).exists());
                }
                let expected = if scope {
                    "absolute named OAuth state path required"
                } else {
                    "profile binding unavailable"
                };
                assert!(diagnostic.contains(expected));
                assert_eq!(observer.config().await?.revision, 0);
            }
        }
        observer.close();
        server.stop().await?;
        Ok::<_, TestError>(())
    })
    .await?
}

#[cfg(unix)]
#[tokio::test]
async fn invalid_executable_override_never_falls_back_on_fresh_setup() -> Result<(), TestError> {
    use std::{ffi::OsStr, os::unix::ffi::OsStrExt};
    tokio::time::timeout(Duration::from_secs(15), async {
        let (directory, endpoint, mut server, listener, observer) = fixture(false).await?;
        let url = format!("http://{}/legacy", listener.local_addr()?);
        for args in [&["--direct"][..], &["--connect", &endpoint]] {
            let mut cli = Cli::spawn_with_args(
                args,
                directory.path(),
                &[
                    ("MOLY_MODEL_ENDPOINT", OsStr::new(&url)),
                    ("MOLY_MODEL", OsStr::new("legacy")),
                    (
                        "MOLY_PROVIDER_EXECUTABLE",
                        OsStr::from_bytes(b"private-canary-\xff"),
                    ),
                ],
            )?;
            cli.prompt().await?;
            cli.send("first\n").await?;
            tokio::select! {
                biased;
                _ = listener.accept() => return Err("legacy executable fallback".into()),
                prompt = cli.prompt() => assert_eq!(prompt?, "moly> "),
            }
            let (_, error) = cli.finish().await?;
            assert!(error.contains("invalid_config") && error.contains("Unicode"));
            assert!(!error.contains("private-canary"));
            assert_eq!(observer.config().await?.revision, 0);
        }
        observer.close();
        server.stop().await?;
        Ok::<_, TestError>(())
    })
    .await?
}

// APFS rejects creation of the invalid UTF-8 directory itself.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn named_provider_never_uses_a_lossy_sibling_path() -> Result<(), TestError> {
    use std::{ffi::OsStr, fs, os::unix::ffi::OsStrExt};
    tokio::time::timeout(Duration::from_secs(15), async {
        let (directory, endpoint, mut server, listener, observer) = fixture(false).await?;
        let actual = directory.path().join(OsStr::from_bytes(b"bin-\xff"));
        let alias = directory.path().join("bin-\u{fffd}");
        fs::create_dir(&actual)?;
        fs::create_dir(&alias)?;
        let binary = actual.join("moly");
        fs::copy(env!("CARGO_BIN_EXE_moly"), &binary)?;
        fs::copy(provider_process::provider(json!({}))?.command.executable,
                 alias.join("moly-provider-openai"))?;
        let settings = settings(&listener)?;
        let env: Vec<_> = settings.iter().map(|(&key, value)| (key, value)).collect();
        for args in [&["--connect", &endpoint][..], &["--direct"]] {
            let mut cli = Cli::spawn_binary(&binary, args, directory.path(), &env)?;
            cli.prompt().await?;
            cli.send("first\n").await?;
            tokio::select! {
                biased;
                _ = listener.accept() => return Err("lossy path launched a different Provider".into()),
                prompt = cli.prompt() => assert_eq!(prompt?, "moly> "),
            }
            assert_eq!(observer.config().await?.revision, 0);
            let (_, diagnostic) = cli.finish().await?;
            assert!(diagnostic.contains("invalid_config") && diagnostic.contains("Unicode"));
            assert!(!diagnostic.contains("canary"));
        }
        observer.close();
        server.stop().await?;
        Ok::<_,TestError>(())
    }).await?
}

#[tokio::test]
async fn host_policy_cannot_install_missing_backends() -> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(20), async {
        let (directory, endpoint, mut server, listener, observer) = fixture(false).await?;
        for (supported, unavailable) in [
            ("ephemeral", "filesystem"),
            ("memory", "vault"),
            ("openai-x-api-key", "uninstalled"),
        ] {
            let mut env = settings(&listener)?;
            for variable in ["MOLY_PROFILES", "MOLY_PROFILE_BINDINGS"] {
                env.insert(variable, env[variable].replace(supported, unavailable));
            }
            for args in [&["--direct"][..], &["--connect", &endpoint]] {
                let mut cli = submit(args, &directory, &env, "/auth\n").await?;
                assert_eq!(cli.prompt().await?, "moly> ");
                let (_, diagnostic) = cli.finish().await?;
                assert!(diagnostic.contains("profile binding unavailable"));
                assert_eq!(observer.config().await?.revision, 0);
            }
        }
        observer.close();
        server.stop().await?;
        Ok::<_, TestError>(())
    })
    .await?
}

#[tokio::test]
async fn configured_server_ignores_malformed_selection() -> Result<(), TestError> {
    tokio::time::timeout(Duration::from_secs(15), async {
        let (directory, endpoint, mut server, listener, observer) = fixture(true).await?;
        let before = observer.config().await?;
        let mut env = settings(&listener)?;
        env.insert("MOLY_PROFILE", "../canary".into());
        env.insert("MOLY_PROFILES", "{canary".into());
        let mut cli = submit(&["--connect", &endpoint], &directory, &env, "hello\n").await?;
        let (_, stream) = request(&listener).await?;
        cli.session(&server).await?;
        respond(stream, 200, "done").await?;
        assert_eq!(cli.finish().await?, ("done\nmoly> ".into(), String::new()));
        let after = observer.config().await?;
        assert!(before.revision == after.revision && before.config == after.config);
        observer.close();
        server.stop().await?;
        Ok::<_, TestError>(())
    })
    .await?
}

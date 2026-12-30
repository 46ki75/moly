//! Physical changes are confined to disposable fixtures.
use super::*;
use crate::{FileWorkspace, FileWorkspaceError};

#[cfg(not(target_os = "linux"))]
#[tokio::test]
async fn unsupported_platform_never_enables_writes() -> Result<(), TestError> {
    let root = tempfile::tempdir()?;
    let file = root.path().join("doc");
    std::fs::write(&file, "original")?;
    assert!(matches!(
        FileWorkspace::open(root.path(), "doc").await,
        Err(FileWorkspaceError::UnsupportedPlatform)
    ));
    assert_eq!(std::fs::read(file)?, b"original");
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn selection_never_creates_or_follows_a_link() -> Result<(), TestError> {
    use std::{fs, os::unix::fs::symlink};
    let root = tempfile::tempdir()?;
    let dir = root.path();
    fs::create_dir(dir.join("src"))?;
    let target = dir.join("src/doc");
    fs::write(&target, "first")?;
    symlink(&target, dir.join("link"))?;
    symlink("src", dir.join("alias"))?;
    for path in [
        "",
        "../doc",
        "./src/doc",
        "src//doc",
        "/doc",
        ".hidden",
        "src/../doc",
        "id_rsa",
        "doc.key",
    ] {
        assert!(matches!(
            FileWorkspace::open(dir, path).await,
            Err(FileWorkspaceError::InvalidPath)
        ));
    }
    for path in ["link", "alias/doc", "src", "missing"] {
        assert!(FileWorkspace::open(dir, path).await.is_err());
    }
    assert!(!dir.join("missing").exists());
    fs::hard_link(&target, dir.join("other"))?;
    assert!(FileWorkspace::open(dir, "src/doc").await.is_err());
    assert_eq!(fs::read(&target)?, b"first");
    fs::remove_file(dir.join("other"))?;
    fs::write(&target, [0xff])?;
    assert!(FileWorkspace::open(dir, "src/doc").await.is_err());
    fs::write(&target, vec![b'x'; 65537])?;
    assert!(FileWorkspace::open(dir, "src/doc").await.is_err());
    fs::write(&target, vec![b'y'; 65536])?;
    let _ = FileWorkspace::open(dir, "src/doc").await?;
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn unsupported_metadata_is_never_silently_discarded() -> Result<(), TestError> {
    use rustix::fs::{self, XattrFlags};
    use std::{
        fs::{File, Permissions},
        os::unix::fs::PermissionsExt,
    };
    let root = tempfile::tempdir()?;
    let dir = root.path();
    let target = dir.join("doc");
    let file = File::create(&target)?;
    for mode in [0o444, 0o4600, 0o2600, 0o1600] {
        file.set_permissions(Permissions::from_mode(mode))?;
        assert!(FileWorkspace::open(dir, "doc").await.is_err());
    }
    file.set_permissions(Permissions::from_mode(0o600))?;
    fs::fsetxattr(&file, "user.moly", b"fixture", XattrFlags::CREATE)?;
    assert!(FileWorkspace::open(dir, "doc").await.is_err());
    fs::fremovexattr(&file, "user.moly")?;
    let flags = fs::ioctl_getflags(&file)?;
    if fs::ioctl_setflags(&file, flags | fs::IFlags::NODUMP).is_ok() {
        assert!(
            FileWorkspace::open(dir, "doc").await.is_err(),
            "accepted a no-backup file"
        );
    }
    Ok(())
}

#[cfg(target_os = "linux")]
const PATH: &str = "src/test.txt";

#[cfg(target_os = "linux")]
fn records() -> [ToolRegistration; 2] {
    use crate::protocol::workspace;
    let mut tools = [
        ToolRegistration {
            definition: workspace::read_file(),
            effect: ToolEffect::ReadOnly,
            max_output_bytes: 393230,
        },
        ToolRegistration {
            definition: workspace::edit_file(),
            effect: ToolEffect::Mutation,
            max_output_bytes: 256,
        },
    ];
    for tool in &mut tools {
        tool.definition
            .description
            .push_str(" Only the selected file on disk is available.");
        tool.definition.input_schema["properties"]["path"]["enum"] = json!([PATH]);
    }
    tools
}

#[cfg(target_os = "linux")]
fn edit_request(session: SessionId, owner: ExecutorId) -> Value {
    let mut request = call(session, owner);
    request["name"] = json!("edit_file");
    request["arguments"] = json!({"path":PATH,"edits":[
        {"oldText":"two","newText":"TWO"},{"oldText":"one","newText":"ONE"}
    ]});
    request
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn disk_conflicts_denial_and_lost_reply_preserve_commit_boundaries() -> Result<(), TestError>
{
    use std::{
        fs,
        os::unix::fs::{MetadataExt, PermissionsExt},
    };
    let exercise =
        async {
            let root = tempfile::tempdir()?;
            let dir = root.path().join("src");
            fs::create_dir(&dir)?;
            let path = root.path().join(PATH);
            fs::write(&path, "one two")?;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o750))?;
            let before = fs::metadata(&path)?;
            let document = FileWorkspace::open(root.path(), PATH).await?;
            let (client, _events, peer, mut inbox) = connected().await?;
            let session = SessionId::new();
            let owner = ExecutorId::new();
            let counter = Arc::<AtomicUsize>::default();
            let reviews = counter.clone();
            let registration = client.register_guarded_tools_with_approval(
            session, document.tools(), move |_, preview| {
                let decision = match preview {
                    None => ToolApproval::Allow,
                    Some(preview) => {
                        let index = reviews.fetch_add(1, Ordering::SeqCst);
                        let (before, after, version) = if index < 2 {
                            ("λ\r\none two\r\n", "λ\r\nONE TWO\r\n", 2)
                        } else {
                            ("λ\r\nONE TWO\r\n", "λ\r\nONE THREE\r\n", 3)
                        };
                        assert_eq!(preview, json!({
                            "path": PATH, "before": before, "after": after, "version": version
                        }));
                        if index == 0 { ToolApproval::Deny } else { ToolApproval::Allow }
                    }
                };
                async move { Ok(decision) }
            },
        );
            let expected = records();
            let (result, ack) = tokio::join!(
                registration,
                prepared::accept_guarded(&peer, &mut inbox, session, owner, &expected)
            );
            ack?;
            assert_eq!(result?, owner);
            let invoke = async |request: Value| -> Result<Value, TestError> {
                let lease = request["lease"].clone();
                let reply = peer.request("tool.execute", request).await?;
                assert_eq!(reply["lease"], lease);
                Ok(reply["output"].clone())
            };
            let read = |name: &str| {
                let mut request = call(session, owner);
                request["name"] = json!("read_file");
                request["arguments"] = json!({"path":name});
                request
            };
            assert_eq!(invoke(read(PATH)).await?, json!({"content":"one two"}));
            fs::write(dir.join("other"), "one two")?;
            assert_eq!(
                invoke(read("src/other")).await?["error"]["code"],
                "tool_file_not_found"
            );
            let mut wrong = edit_request(session, owner);
            wrong["arguments"]["path"] = json!("src/other");
            assert_eq!(invoke(wrong).await?["error"]["code"], "tool_file_not_found");
            let mut conflict = edit_request(session, owner);
            conflict["arguments"]["edits"][1]["oldText"] = json!("absent");
            assert_eq!(invoke(conflict).await?["error"]["code"], "missing_match");
            assert_eq!(counter.load(Ordering::SeqCst), 0);
            assert_eq!(fs::read(&path)?, b"one two");

            // An unrelated change before preparation must survive the edit.
            fs::write(&path, "λ\r\none two\r\n")?;
            assert_eq!(
                invoke(edit_request(session, owner)).await?["error"]["code"],
                "tool_permission_denied"
            );
            assert_eq!(fs::metadata(&path)?.ino(), before.ino());
            assert_eq!(fs::read_to_string(&path)?, "λ\r\none two\r\n");
            let output = invoke(edit_request(session, owner)).await?;
            assert_eq!(output, json!({"applied":true,"version":3}));
            assert_eq!(fs::read(&path)?, "λ\r\nONE TWO\r\n".as_bytes());
            let installed = fs::metadata(&path)?.ino();
            assert_ne!(installed, before.ino());

            let mut request = edit_request(session, owner);
            request["arguments"]["edits"] = json!([{"oldText":"TWO","newText":"THREE"}]);
            // Run the real dispatcher but lose the reply before transport.
            drop(
                super::super::execute(&client.0.peer, &client.0.tools, "tool.execute", request)
                    .await?,
            );
            assert_eq!(counter.load(Ordering::SeqCst), 3);
            assert_eq!(
                invoke(read(PATH)).await?,
                json!({"content":"λ\r\nONE THREE\r\n"})
            );
            client.close();
            let after = fs::metadata(&path)?;
            assert_ne!(after.ino(), installed);
            assert_eq!(
                (after.uid(), after.gid(), after.mode()),
                (before.uid(), before.gid(), before.mode())
            );
            assert_eq!(fs::read(&path)?, "λ\r\nONE THREE\r\n".as_bytes());
            assert_eq!(fs::read(dir.join("other"))?, b"one two");
            assert_eq!(fs::read_dir(dir)?.count(), 2);
            Ok::<_, TestError>(())
        };
    tokio::time::timeout(std::time::Duration::from_secs(10), exercise).await?
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn approved_disk_edit_rechecks_the_selected_file_and_parent() -> Result<(), TestError> {
    use std::{
        fs::{self, File},
        os::unix::fs::{PermissionsExt, symlink},
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        for change in [
            "content",
            "mode",
            "inode",
            "link",
            "parent",
            "delete",
            "locked",
            "disconnect",
        ] {
            let root = tempfile::tempdir()?;
            let dir = root.path().join("src");
            fs::create_dir(&dir)?;
            let target = root.path().join(PATH);
            let other = root.path().join("other");
            fs::write(&other, "one two")?;
            fs::write(&target, "one two")?;
            fs::set_permissions(&target, fs::Permissions::from_mode(0o600))?;
            let document = FileWorkspace::open(root.path(), PATH).await?;
            let (client, _events, peer, mut inbox) = connected().await?;
            let session = SessionId::new();
            let owner = ExecutorId::new();
            let (entered, mut waiting) = tokio::sync::mpsc::channel(1);
            let registration = client.register_guarded_tools_with_approval(
                session,
                document.tools(),
                move |_, preview| {
                    let (tx, rx) = tokio::sync::oneshot::channel();
                    let review = preview.is_some();
                    if review {
                        entered.try_send(tx).expect("one review");
                    }
                    async move {
                        Ok(if review {
                            rx.await.expect("decision")
                        } else {
                            ToolApproval::Allow
                        })
                    }
                },
            );
            let expected = records();
            let (result, ack) = tokio::join!(
                registration,
                prepared::accept_guarded(&peer, &mut inbox, session, owner, &expected)
            );
            ack?;
            assert_eq!(result?, owner);
            let request = edit_request(session, owner);
            let reverse = peer.request("tool.execute", request);
            tokio::pin!(reverse);
            let mut decision = tokio::select! {
                review=waiting.recv()=> review.ok_or("missing review")?,
                _=&mut reverse=>return Err("finished before approval".into()),
            };
            let lock = File::open(&dir)?;
            lock.try_lock()?; // No advisory lock held over review.
            match change {
                "content" => fs::write(&target, "other one two")?,
                "mode" => fs::set_permissions(&target, fs::Permissions::from_mode(0o700))?,
                "inode" => {
                    fs::write(dir.join("new"), "one two")?;
                    fs::rename(dir.join("new"), &target)?;
                }
                "link" => {
                    fs::remove_file(&target)?;
                    symlink(&other, &target)?;
                }
                "parent" => {
                    fs::rename(&dir, root.path().join("old"))?;
                    fs::create_dir(&dir)?;
                    fs::write(&target, "one two")?;
                }
                "delete" => fs::remove_file(&target)?,
                "locked" | "disconnect" => {}
                _ => unreachable!(),
            }
            if change != "locked" {
                lock.unlock()?;
            }
            if change == "disconnect" {
                client.close();
                decision.closed().await;
                assert!(reverse.await.is_err());
            } else {
                decision.send(ToolApproval::Allow).expect("decision");
                let reply = reverse.await?;
                let expected = if change == "locked" {
                    "edit_unavailable"
                } else {
                    "stale_snapshot"
                };
                assert_eq!(reply["output"]["error"]["code"], expected, "{change}");
                if matches!(change, "inode" | "link" | "parent") {
                    let mut request = call(session, owner);
                    request["name"] = json!("read_file");
                    request["arguments"] = json!({"path":PATH});
                    let reply = peer.request("tool.execute", request).await?;
                    assert_eq!(reply["output"]["error"]["code"], "tool_file_not_found");
                }
            }
            if change == "delete" {
                assert!(!target.exists());
            } else {
                let expected = if change == "content" {
                    "other one two"
                } else {
                    "one two"
                };
                assert_eq!(fs::read_to_string(&target)?, expected);
            }
            assert_eq!(fs::read(&other)?, b"one two");
            if change == "parent" {
                assert_eq!(fs::read(root.path().join("old/test.txt"))?, b"one two");
            }
            assert_eq!(fs::read_dir(&dir)?.count(), usize::from(change != "delete"));
        }
        Ok::<_, TestError>(())
    })
    .await?
}

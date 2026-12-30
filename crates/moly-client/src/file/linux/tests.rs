//! Commit checks that need private Executor state or a deterministic I/O fault.
use super::*;
use std::fs;

type TestError = Box<dyn std::error::Error>;

fn prepare(root: &Path) -> Result<Edit, TestError> {
    fs::write(root.join("doc"), "original")?;
    let selection = Arc::new(Selection::open(root.to_owned(), "doc".into())?);
    let (version, before) = selection.snapshot()?;
    Ok(Edit {
        selection,
        version,
        before,
        after: "replaced".into(),
    })
}

#[test]
fn commit_observations_also_advance_the_local_version() -> Result<(), TestError> {
    let root = tempfile::tempdir()?;
    let edit = prepare(root.path())?;
    let selection = edit.selection.clone();
    fs::write(root.path().join("doc"), "second")?;
    assert_eq!(edit.commit()?["error"]["code"], "stale_snapshot");
    fs::write(root.path().join("doc"), "third")?;
    assert_eq!(selection.snapshot()?.0, 3);
    Ok(())
}

#[test]
fn unresolved_selection_does_not_assert_the_file_changed() -> Result<(), TestError> {
    let root = tempfile::tempdir()?;
    let mut edit = prepare(root.path())?;
    // Force ENAMETOOLONG without changing the actual file.
    Arc::get_mut(&mut edit.selection)
        .ok_or("unexpected clone")?
        .root
        .push("x".repeat(8192));
    assert_eq!(
        edit.commit()?["error"]["message"],
        "Cannot verify prepared file; inspect before editing"
    );
    assert_eq!(fs::read(root.path().join("doc"))?, b"original");
    Ok(())
}

#[test]
fn drift_during_staging_prevents_installation() -> Result<(), TestError> {
    let root = tempfile::tempdir()?;
    let edit = prepare(root.path())?;
    let target = root.path().join("doc");
    let before = fs::metadata(&target)?.ino();
    let outcome = edit.commit_with_sync(|file| {
        file.sync_all()?;
        if !file.metadata()?.is_dir() {
            // Deliberately bypass the advisory lock before the final check.
            fs::write(&target, "competing save")?;
        }
        Ok(())
    })?;
    assert_eq!(outcome["error"]["code"], "stale_snapshot");
    assert_eq!(fs::metadata(&target)?.ino(), before);
    assert_eq!(fs::read(target)?, b"competing save");
    assert_eq!(fs::read_dir(root.path())?.count(), 1);
    Ok(())
}

#[test]
fn failed_content_verification_after_rename_is_uncertain() -> Result<(), TestError> {
    let root = tempfile::tempdir()?;
    let edit = prepare(root.path())?;
    let outcome = edit.commit_with_sync(|file| {
        if file.metadata()?.is_file() {
            // Simulate a successful sync of incorrect staged bytes.
            file.set_len(2)?;
        }
        file.sync_all()
    });
    assert_eq!(
        outcome.expect_err("uncertain outcome").code,
        "edit_uncertain"
    );
    assert_eq!(fs::read(root.path().join("doc"))?, b"re");
    assert_eq!(fs::read_dir(root.path())?.count(), 1);
    Ok(())
}

#[test]
fn sync_failure_before_and_after_rename_has_distinct_outcomes() -> Result<(), TestError> {
    for after_rename in [false, true] {
        let root = tempfile::tempdir()?;
        let edit = prepare(root.path())?;
        let target = root.path().join("doc");
        let before = fs::metadata(&target)?.ino();
        let outcome = edit.commit_with_sync(|file| {
            if file.metadata()?.is_dir() == after_rename {
                return Err(std::io::Error::other("synthetic sync failure"));
            }
            file.sync_all()
        });
        if after_rename {
            assert_eq!(
                outcome.expect_err("uncertain outcome").code,
                "edit_uncertain"
            );
            assert_ne!(fs::metadata(&target)?.ino(), before);
            assert_eq!(fs::read(&target)?, b"replaced");
        } else {
            assert_eq!(outcome?["error"]["code"], "edit_unavailable");
            assert_eq!(fs::metadata(&target)?.ino(), before);
            assert_eq!(fs::read(&target)?, b"original");
        }
        assert_eq!(fs::read_dir(root.path())?.count(), 1);
    }
    Ok(())
}

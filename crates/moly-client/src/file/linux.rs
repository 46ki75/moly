//! Pin both the directory and selected inode. Do not hold a lock over review.
use super::FileWorkspaceError as Error;
use crate::{
    GuardedTool, Preparation,
    edit::{failure, replacement, unavailable},
};
use moly_protocol::{ConnectionId, ProtocolError, ToolEffect, ToolRegistration, workspace};
use rustix::fs::{self, AtFlags, Mode, OFlags, ResolveFlags};
use serde_json::{Value, json};
use std::{
    fs::{File, Metadata},
    io::{Read, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

pub(super) struct Selection {
    root: PathBuf,
    path: String,
    directory: File,
    current: Mutex<Current>,
}

struct Current {
    file: File,
    version: u64,
    snapshot: Snapshot,
}

#[derive(Clone, PartialEq, Eq)]
struct Snapshot {
    identity: (u64, u64),
    permissions: (u32, u32, u32),
    modified: (i64, i64),
    changed: (i64, i64),
    content: String,
}

struct Edit {
    selection: Arc<Selection>,
    version: u64,
    before: Snapshot,
    after: String,
}

impl From<std::io::Error> for Error {
    fn from(_: std::io::Error) -> Self {
        Self::Unavailable
    }
}

impl From<rustix::io::Errno> for Error {
    fn from(_: rustix::io::Errno) -> Self {
        Self::Unavailable
    }
}

fn identity(metadata: &Metadata) -> (u64, u64) {
    (metadata.dev(), metadata.ino())
}

fn permissions(file: &File, metadata: &Metadata) -> Result<(u32, u32, u32), Error> {
    if !metadata.is_file()
        || metadata.nlink() != 1
        || metadata.mode() & 0o7000 != 0
        || metadata.mode() & 0o200 == 0
        // FS_EXTENT_FL describes ext4 layout. Reject other flags (including
        // NODUMP), rather than losing storage policy on replacement.
        || fs::ioctl_getflags(file)?.bits() & !0x0008_0000 != 0
        || fs::flistxattr(file, &mut [0u8; 1][..]).ok() != Some(0)
    {
        return Err(Error::UnsupportedFile);
    }
    Ok((metadata.uid(), metadata.gid(), metadata.mode() & 0o777))
}

fn inspect(file: &File) -> Result<Snapshot, Error> {
    let metadata = file.metadata()?;
    let permissions = permissions(file, &metadata)?;
    let mut content = String::new();
    if metadata.len() > workspace::MAX_FILE_BYTES
        || file
            .take(workspace::MAX_FILE_BYTES + 1)
            .read_to_string(&mut content)
            .is_err()
        || content.len() as u64 != metadata.len()
    {
        return Err(Error::UnsupportedFile);
    }
    Ok(Snapshot {
        identity: identity(&metadata),
        permissions,
        modified: (metadata.mtime(), metadata.mtime_nsec()),
        changed: (metadata.ctime(), metadata.ctime_nsec()),
        content,
    })
}

const BENEATH: ResolveFlags = ResolveFlags::BENEATH
    .union(ResolveFlags::NO_SYMLINKS)
    .union(ResolveFlags::NO_XDEV);

fn parent(root: &Path, path: &str) -> Result<File, Error> {
    let root = fs::openat2(
        fs::CWD,
        root,
        OFlags::PATH | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
        ResolveFlags::NO_SYMLINKS,
    )?;
    let directory = path
        .rsplit_once('/')
        .map_or(".", |(directory, _)| directory);
    Ok(fs::openat2(
        root,
        directory,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
        BENEATH,
    )?
    .into())
}

fn name(path: &str) -> &str {
    path.rsplit_once('/').map_or(path, |(_, file)| file)
}

fn load(
    directory: &File,
    path: &str,
    expected: Option<(u64, u64)>,
) -> Result<(File, Snapshot), Error> {
    // Never open a device or FIFO for reading just to discover its type.
    let open = |flags| {
        fs::openat2(
            directory,
            name(path),
            flags | OFlags::CLOEXEC,
            Mode::empty(),
            BENEATH,
        )
    };
    let probe = File::from(open(OFlags::PATH)?);
    let meta = probe.metadata()?;
    if !meta.is_file() || meta.nlink() != 1 {
        return Err(Error::UnsupportedFile);
    }
    if expected.is_some_and(|id| id != identity(&meta)) {
        return Err(Error::Changed);
    }
    let file = File::from(open(OFlags::RDONLY | OFlags::NONBLOCK | OFlags::NOCTTY)?);
    if identity(&meta) != identity(&file.metadata()?) {
        return Err(Error::Changed);
    }
    let snapshot = inspect(&file)?;
    Ok((file, snapshot))
}

impl Selection {
    pub(super) fn open(root: PathBuf, path: String) -> Result<Self, Error> {
        if !root.is_absolute()
            || path.len() > workspace::MAX_PATH_BYTES
            || path.split('/').count() > workspace::MAX_PATH_COMPONENTS
            || !path.split('/').all(workspace::visible_component)
        {
            return Err(Error::InvalidPath);
        }
        let directory = parent(&root, &path)?;
        directory
            .try_lock_shared()
            .map_err(|_| Error::Unavailable)?;
        let (file, snapshot) = load(&directory, &path, None)?;
        directory.unlock()?;
        Ok(Self {
            root,
            path,
            directory,
            current: Mutex::new(Current {
                file,
                version: 1,
                snapshot,
            }),
        })
    }

    fn resolve(&self) -> Result<File, Error> {
        let directory = parent(&self.root, &self.path)?;
        if identity(&directory.metadata()?) != identity(&self.directory.metadata()?) {
            return Err(Error::Changed);
        }
        Ok(directory)
    }

    // Open a new file description for each advisory lock. Cloning the
    // pinned descriptor would share a lock between concurrent operations.
    fn lock_directory(&self) -> Result<File, Error> {
        Ok(fs::openat(
            &self.directory,
            ".",
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
        )?
        .into())
    }

    // Called under the directory lock and state mutex, including at both
    // commit checks. An observed change invalidates *all* older approvals,
    // even when the observer itself returns a conflict.
    fn refresh(&self, current: &mut Current) -> Result<(), Error> {
        let observed = self
            .resolve()
            .and_then(|dir| load(&dir, &self.path, Some(identity(&current.file.metadata()?))));
        if let Ok((_, snapshot)) = &observed
            && *snapshot == current.snapshot
        {
            return Ok(());
        }
        current.version = current.version.checked_add(1).ok_or(Error::Unavailable)?;
        current.snapshot = observed?.1;
        Ok(())
    }

    fn snapshot(&self) -> Result<(u64, Snapshot), Error> {
        let directory = self.lock_directory()?;
        directory
            .try_lock_shared()
            .map_err(|_| Error::Unavailable)?;
        let mut current = self.current.lock().map_err(|_| Error::Unavailable)?;
        self.refresh(&mut current)?;
        Ok((current.version, current.snapshot.clone()))
    }

    async fn observe(self: &Arc<Self>) -> Result<(u64, Snapshot), Value> {
        let selection = self.clone();
        tokio::task::spawn_blocking(move || selection.snapshot())
            .await
            .unwrap_or(Err(Error::Unavailable))
            .map_err(|_| unavailable())
    }

    pub(super) fn tools(self: &Arc<Self>) -> Vec<GuardedTool> {
        let mut read = workspace::read_file();
        let mut edit = workspace::edit_file();
        for definition in [&mut read, &mut edit] {
            definition
                .description
                .push_str(" Only the selected file on disk is available.");
            definition.input_schema["properties"]["path"]["enum"] = json!([self.path]);
        }
        let reader = self.clone();
        let writer = self.clone();
        vec![
            GuardedTool::new(
                ToolRegistration {
                    definition: read,
                    effect: ToolEffect::ReadOnly,
                    max_output_bytes: workspace::MAX_READ_OUTPUT_BYTES,
                },
                move |args| {
                    let reader = reader.clone();
                    async move {
                        Ok(match workspace::path_argument(&args) {
                            Some(path) if path == reader.path => match reader.observe().await {
                                Ok((_, snapshot)) => json!({"content": snapshot.content}),
                                Err(output) => output,
                            },
                            Some(_) => unavailable(),
                            None => failure("invalid_params", "Expected one nonempty path"),
                        })
                    }
                },
            ),
            GuardedTool::try_prepared(
                ToolRegistration {
                    definition: edit,
                    effect: ToolEffect::Mutation,
                    max_output_bytes: 256,
                },
                move |request| {
                    let selection = writer.clone();
                    async move {
                        let (version, before) = match selection.observe().await {
                            Ok(snapshot) => snapshot,
                            Err(output) => return Ok(Preparation::Rejected(output)),
                        };
                        Ok(
                            match replacement(&selection.path, &before.content, &request.arguments)
                            {
                                Ok(after) => Preparation::Ready(Edit {
                                    selection,
                                    version,
                                    before,
                                    after,
                                }),
                                Err(output) => Preparation::Rejected(output),
                            },
                        )
                    }
                },
                Edit::preview,
                |edit, _lease| async move {
                    tokio::task::spawn_blocking(move || edit.commit())
                        .await
                        .map_err(|_| uncertain())?
                },
            ),
        ]
    }
}

fn uncertain() -> ProtocolError {
    ProtocolError::new(
        "edit_uncertain",
        "File outcome uncertain; inspect disk before retrying",
    )
}

impl Edit {
    fn preview(&self) -> Value {
        json!({"path":self.selection.path, "version":self.version, "before":self.before.content, "after":self.after})
    }

    fn commit(self) -> Result<Value, ProtocolError> {
        self.commit_with_sync(File::sync_all)
    }

    fn commit_with_sync(
        self,
        sync: impl Fn(&File) -> std::io::Result<()>,
    ) -> Result<Value, ProtocolError> {
        match self.apply(sync) {
            Ok(outcome) => outcome,
            Err(Error::Changed) => Ok(failure(
                "stale_snapshot",
                "Cannot verify prepared file; inspect before editing",
            )),
            Err(_) => Ok(failure(
                "edit_unavailable",
                "Cannot safely replace selected file",
            )),
        }
    }

    // Outer errors are known to precede the rename. Once attempted, report
    // only verified success or a fatal, non-retryable uncertain outcome.
    fn apply(
        self,
        sync: impl Fn(&File) -> std::io::Result<()>,
    ) -> Result<Result<Value, ProtocolError>, Error> {
        let selection = &self.selection;
        let directory = selection.lock_directory()?;
        directory.try_lock().map_err(|_| Error::Unavailable)?;
        let mut current = selection.current.lock().map_err(|_| Error::Unavailable)?;
        let check = |current: &mut Current| {
            selection.refresh(current).map_err(|_| Error::Changed)?;
            if current.version != self.version || current.snapshot != self.before {
                return Err(Error::Changed);
            }
            Ok(())
        };
        check(&mut current)?;
        let version = self.version.checked_add(1).ok_or(Error::Unavailable)?;
        let mut staged = Staged::create(&directory)?;
        // Check inherited metadata before writing or widening permissions:
        // in particular a setgid parent may supply a different group.
        let (owner, group, _) = permissions(&staged.file, &staged.file.metadata()?)?;
        if (owner, group) != (self.before.permissions.0, self.before.permissions.1) {
            return Err(Error::UnsupportedFile);
        }
        staged.file.write_all(self.after.as_bytes())?;
        fs::fchmod(&staged.file, Mode::from_raw_mode(self.before.permissions.2))?;
        sync(&staged.file)?;
        let metadata = staged.file.metadata()?;
        if permissions(&staged.file, &metadata)? != self.before.permissions {
            return Err(Error::UnsupportedFile);
        }
        check(&mut current)?;
        let installed = staged
            .install(name(&selection.path))
            .map_err(|_| uncertain())
            .and_then(|()| {
                sync(&directory).map_err(|_| uncertain())?;
                let parent = selection.resolve().map_err(|_| uncertain())?;
                let (file, snapshot) = load(&parent, &selection.path, Some(identity(&metadata)))
                    .map_err(|_| uncertain())?;
                if snapshot.content != self.after || snapshot.permissions != self.before.permissions
                {
                    return Err(uncertain());
                }
                *current = Current {
                    file,
                    version,
                    snapshot,
                };
                Ok(json!({"applied":true,"version":version}))
            });
        Ok(installed)
    }
}

#[cfg(test)]
mod tests;

struct Staged<'a> {
    directory: &'a File,
    name: String,
    file: File,
}

impl<'a> Staged<'a> {
    fn create(directory: &'a File) -> Result<Self, Error> {
        let name = format!(".moly-edit-{}", ConnectionId::new());
        let file = fs::openat(
            directory,
            &name,
            OFlags::CREATE | OFlags::EXCL | OFlags::WRONLY | OFlags::CLOEXEC,
            Mode::RUSR | Mode::WUSR,
        )?;
        Ok(Self {
            directory,
            name,
            file: file.into(),
        })
    }

    fn install(mut self, target: &str) -> Result<(), Error> {
        fs::renameat(self.directory, &self.name, self.directory, target)?;
        self.name.clear();
        Ok(())
    }
}

impl Drop for Staged<'_> {
    fn drop(&mut self) {
        if !self.name.is_empty() {
            let _ = fs::unlinkat(self.directory, &self.name, AtFlags::empty());
        }
    }
}

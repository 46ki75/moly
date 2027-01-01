//! Linux-only, cooperative local filesystems. Trusted, stable, private root.
//! All child names are host-selected namespace components or UUIDs, never
//! paths obtained from untrusted history.
use super::{
    journal::{self, Journal},
    tree::{Append, receipt},
};
use moly_protocol::{
    SessionId,
    store::{
        Availability, Claim, Code, Command, Durability, Grant, HistoryVersion, OperationId, Reply,
        Response, Revision,
    },
};
use rustix::{
    fs::{self, Mode, OFlags, ResolveFlags},
    io::Errno,
    process::geteuid,
};
use std::{
    collections::{BTreeSet, HashMap},
    fs::{File, Metadata, TryLockError},
    io::{self, BufReader, Read, Seek, Write},
    os::unix::fs::MetadataExt,
    path::Path,
};
use uuid::Uuid;

mod catalog;
mod reader;
pub(super) use reader::channel as discovery_channel;
#[cfg(test)]
mod tests;

const CHILD: ResolveFlags = ResolveFlags::BENEATH
    .union(ResolveFlags::NO_SYMLINKS)
    .union(ResolveFlags::NO_XDEV);
const DIRECTORY: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::CLOEXEC);
const PRIVATE: Mode = Mode::RUSR.union(Mode::WUSR);
const DIRECTORY_LIMIT: usize = 100_000;
const PAGE_BYTES: usize = 32 * 1024 * 1024;

fn errno(error: Errno) -> Code {
    match error {
        Errno::ACCESS | Errno::PERM | Errno::LOOP | Errno::XDEV => Code::Denied,
        Errno::NOSYS | Errno::OPNOTSUPP => Code::Unsupported,
        _ => Code::Unavailable,
    }
}

fn metadata(file: &File, directory: bool) -> Result<Metadata, Code> {
    let m = file.metadata().map_err(|_| Code::Unavailable)?;
    let valid = if directory {
        m.is_dir() && m.mode() & 0o7777 == 0o700
    } else {
        m.is_file() && m.nlink() == 1 && m.mode() & 0o7777 == 0o600
    };
    if !valid || m.uid() != geteuid().as_raw() {
        return Err(Code::Denied);
    }
    Ok(m)
}

// Linux UAPI: linux/magic.h and FS_CASEFOLD_FL (linux/fs.h). Require
// local locking semantics and case-sensitive namespaces. tmpfs supports
// process loss only while the original mount remains available.
fn private_directory(dir: &File) -> Result<(), Code> {
    metadata(dir, true)?;
    const EXT: fs::FsWord = 0xef53;
    const TMPFS: fs::FsWord = 0x0102_1994;
    if !matches!(fs::fstatfs(dir).map_err(errno)?.f_type, EXT | TMPFS)
        || fs::ioctl_getflags(dir).map_err(errno)?.bits() & 0x4000_0000 != 0
    {
        return Err(Code::Unsupported);
    }
    Ok(())
}

// Only our own freshly created names are provisional under the transaction
// gate. Never remove a preexisting sidecar or one whose journal may be live.
fn exclusive(
    dir: &File,
    name: &str,
    publish: impl FnOnce(&mut File) -> Result<(), Code>,
) -> Result<(), Code> {
    let mut f = fs::openat2(
        dir,
        name,
        OFlags::RDWR | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC,
        PRIVATE,
        CHILD,
    )
    .map_err(errno)?
    .into();
    let result = metadata(&f, false).and_then(|_| publish(&mut f));
    if matches!(result, Err(code) if code != Code::Uncertain) {
        let _ = fs::unlinkat(dir, name, fs::AtFlags::empty());
    }
    result
}

fn open(dir: &File, name: &str, write: bool) -> Result<Option<File>, Code> {
    // Inspect without opening a device, FIFO, or socket for I/O.
    let inspect = match fs::openat2(
        dir,
        name,
        OFlags::PATH | OFlags::CLOEXEC,
        Mode::empty(),
        CHILD,
    ) {
        Ok(fd) => File::from(fd),
        Err(Errno::NOENT) => return Ok(None),
        Err(error) => return Err(errno(error)),
    };
    let initial = metadata(&inspect, false)?;
    let access = if write {
        OFlags::RDWR | OFlags::APPEND
    } else {
        OFlags::RDONLY
    };
    let file = fs::openat2(
        dir,
        name,
        access | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOCTTY,
        Mode::empty(),
        CHILD,
    )
    .map_err(errno)?
    .into();
    let m = metadata(&file, false)?;
    if (initial.dev(), initial.ino()) != (m.dev(), m.ino()) {
        return Err(Code::Unavailable);
    }
    Ok(Some(file))
}

pub(super) fn root_path(options: &serde_json::Value) -> Result<&Path, Code> {
    let params = options.as_object().ok_or(Code::InvalidParams)?;
    options["root"]
        .as_str()
        .filter(|s| params.len() == 1 && !s.contains('\0'))
        .map(Path::new)
        .ok_or(Code::InvalidParams)
}

fn probe(file: &File) -> Availability {
    match file.try_lock_shared() {
        Ok(()) => Availability::Available,
        Err(TryLockError::WouldBlock) => Availability::InUse,
        Err(_) => Availability::Unknown,
    }
}

fn open_root(root: &Path) -> Result<File, Code> {
    if !root.is_absolute() {
        return Err(Code::InvalidParams);
    }
    let parent: File = fs::openat2(
        fs::CWD,
        root,
        DIRECTORY,
        Mode::empty(),
        ResolveFlags::NO_SYMLINKS,
    )
    .map_err(errno)?
    .into();
    private_directory(&parent)?;
    Ok(parent)
}

// As in Files::bind, the caller supplies a validated MSSP namespace component.
fn open_namespace(parent: &File, namespace: &str) -> Result<Option<File>, Code> {
    let dir = match fs::openat2(parent, namespace, DIRECTORY, Mode::empty(), CHILD) {
        Ok(fd) => File::from(fd),
        Err(Errno::NOENT) => return Ok(None),
        Err(error) => return Err(errno(error)),
    };
    private_directory(&dir)?;
    Ok(Some(dir))
}

fn transaction(dir: &File) -> Result<File, Code> {
    // Short transaction lock, separate from lifetime ownership. Readers
    // can inspect an owned session but never an append in progress.
    let gate = File::from(fs::openat(dir, ".", DIRECTORY, Mode::empty()).map_err(errno)?);
    gate.try_lock().map_err(|_| Code::Unavailable)?;
    metadata(&gate, true)?;
    Ok(gate)
}

fn directory(
    dir: &File,
    max: usize,
) -> Result<impl Iterator<Item = Result<fs::DirEntry, Code>>, Code> {
    Ok(fs::Dir::read_from(dir)
        .map_err(errno)?
        .enumerate()
        .map(move |(i, item)| {
            if i >= max {
                return Err(Code::LimitExceeded);
            }
            item.map_err(errno)
        }))
}

// Finish validating the entire namespace before inspecting any candidate.
// An invalid journal name has no session ID at which to report a failure.
fn candidates(
    dir: &File,
    directory_limit: usize,
    after: Option<SessionId>,
    limit: u32,
) -> Result<BTreeSet<Uuid>, Code> {
    // Bound both inspection and retained names, regardless of directory order.
    let mut ids = BTreeSet::new();
    for item in directory(dir, directory_limit)? {
        let item = item?;
        let Some(bytes) = item.file_name().to_bytes().strip_suffix(b".jsonl") else {
            continue;
        };
        let name = std::str::from_utf8(bytes).map_err(|_| Code::Corrupt)?;
        let id = Uuid::parse_str(name).map_err(|_| Code::Corrupt)?;
        if id.is_nil() || id.to_string() != name {
            return Err(Code::Corrupt);
        }
        if after.is_none_or(|s| s.0 < id) {
            ids.insert(id);
            if ids.len() > limit as usize + 1 {
                ids.pop_last();
            }
        }
    }
    Ok(ids)
}

// Limit reads below the buffer so even read-ahead cannot cross the
// observed boundary. Take alone also returns EOF for a shorter stream,
// which could leave a valid but stale chain and authorize a second append.
struct Prefix<'a>(io::Take<&'a File>);

impl Read for Prefix<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.0.read(buf)?;
        if n == 0 && !buf.is_empty() && self.0.limit() != 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        Ok(n)
    }
}

fn prefix(file: &File, bytes: u64) -> BufReader<Prefix<'_>> {
    BufReader::new(Prefix(file.take(bytes)))
}

#[cfg(test)]
type BeforeRead = Box<dyn Fn(SessionId) -> Result<(), Code>>;

struct Owner {
    claim: Claim,
    lock: File,
}

pub(super) struct Files {
    history: HistoryVersion,
    dir: File,
    namespace: String,
    owners: HashMap<Uuid, Owner>,
    pages: Option<journal::Index>,
    sync: fn(&File) -> io::Result<()>,
    #[cfg(test)]
    before_read: BeforeRead,
    directory_limit: usize,
}

impl Files {
    pub fn bind(root: &Path, namespace: &str, history: HistoryVersion) -> Result<Self, Code> {
        let parent = open_root(root)?;
        match fs::mkdirat(&parent, namespace, PRIVATE | Mode::XUSR) {
            Ok(()) | Err(Errno::EXIST) => (),
            Err(error) => return Err(errno(error)),
        }
        let dir = open_namespace(&parent, namespace)?.ok_or(Code::Unavailable)?;
        parent.sync_all().map_err(|_| Code::Unavailable)?;
        Ok(Self {
            history,
            dir,
            namespace: namespace.into(),
            owners: HashMap::new(),
            pages: None,
            sync: File::sync_all,
            #[cfg(test)]
            before_read: Box::new(|_| Ok(())),
            directory_limit: DIRECTORY_LIMIT,
        })
    }

    fn lock(&self, id: SessionId) -> Result<File, Code> {
        open(&self.dir, &format!("{id}.lock"), true)?.ok_or(Code::Unavailable)
    }

    fn availability(&self, id: SessionId) -> Availability {
        if self.owners.contains_key(&id.0) {
            return Availability::InUse;
        }
        let Ok(file) = self.lock(id) else {
            return Availability::Unknown;
        };
        probe(&file)
    }

    fn create(&self, id: SessionId, op: OperationId, header: &str) -> Result<Reply, Code> {
        let name = format!("{id}.jsonl");
        if let Some(file) = open(&self.dir, &name, true)? {
            let saved = self.load_file(&file, id)?;
            saved.tree.retry_create(op, header)?;
            // The operation already reached the journal. A failed
            // re-sync cannot establish its durability or nonpublication.
            (self.sync)(&file)
                .and_then(|()| (self.sync)(&self.dir))
                .map_err(|_| Code::Uncertain)?;
        } else {
            let bytes = journal::creation(&self.namespace, id, op, header)?;
            let lock = format!("{id}.lock");
            // A process that died before installation may have left a
            // sidecar. Reuse it; never replace or unlink an existing lock.
            let existing = open(&self.dir, &lock, true)?;
            // Reserve space for both names before creating either. The
            // staging name becomes the journal, even at the capacity limit.
            let room = self
                .directory_limit
                .checked_sub(1 + usize::from(existing.is_none()))
                .ok_or(Code::LimitExceeded)?;
            directory(&self.dir, room)?.try_for_each(|item| item.map(drop))?;
            let create = |sidecar: &mut File| {
                sidecar.try_lock().map_err(|_| Code::Unavailable)?;
                (self.sync)(sidecar).map_err(|_| Code::Unavailable)?;
                install(&self.dir, &name, &bytes, self.sync)
            };
            match existing {
                Some(mut file) => create(&mut file)?,
                None => exclusive(&self.dir, &lock, create)?,
            }
        }
        Ok(receipt(id, op, Revision(0), Durability::ProcessCrash))
    }

    fn length(&self, file: &File, _id: SessionId) -> Result<u64, Code> {
        let bytes = metadata(file, false)?.len();
        #[cfg(test)]
        (self.before_read)(_id)?;
        Ok(bytes)
    }

    fn load_file(&self, file: &File, id: SessionId) -> Result<Journal, Code> {
        let bytes = self.length(file, id)?;
        journal::load(prefix(file, bytes), &self.namespace, id, self.history)
    }

    fn read(
        &self,
        previous: Option<journal::Index>,
        id: SessionId,
        revision: Revision,
        offset: u32,
        limit: u32,
    ) -> Result<(Reply, journal::Index), Code> {
        let mut file = open(&self.dir, &format!("{id}.jsonl"), false)?.ok_or(Code::NotFound)?;
        let bytes = self.length(&file, id)?;
        if let Some(index) = previous.filter(|i| i.matches(id, revision, bytes)) {
            if let Some(reply) = index.read(prefix(&file, bytes), offset, limit)? {
                return Ok((reply, index));
            }
            // Revalidate the same captured range under the same transaction.
            file.rewind().map_err(|_| Code::Unavailable)?;
        }
        let (tree, index) =
            journal::Index::build(prefix(&file, bytes), &self.namespace, id, self.history)?;
        Ok((tree.read(revision, offset, limit)?, index))
    }

    fn load(&self, id: SessionId, write: bool) -> Result<(File, Journal), Code> {
        let file = open(&self.dir, &format!("{id}.jsonl"), write)?.ok_or(Code::NotFound)?;
        let saved = self.load_file(&file, id)?;
        Ok((file, saved))
    }

    fn acquire(&mut self, id: SessionId) -> Result<Grant, Code> {
        let (file, saved) = self.load(id, true)?;
        let lock = self.lock(id)?;
        lock.try_lock().map_err(|e| match e {
            TryLockError::WouldBlock => Code::InUse,
            _ => Code::Unavailable,
        })?;
        // Complete but unacknowledged changes may have survived an exit.
        (self.sync)(&file)
            .and_then(|()| (self.sync)(&self.dir))
            .map_err(|_| Code::Unavailable)?;
        let claim = Claim(Uuid::new_v4());
        self.owners.insert(id.0, Owner { claim, lock });
        Ok(Grant {
            guaranteed_commits: saved.guaranteed_commits(),
            summary: saved.tree.summary(Availability::InUse),
            header: saved.tree.header,
            claim,
        })
    }

    fn require(&mut self, id: SessionId, claim: Claim) -> Result<(), Code> {
        if let Some(owner) = self.owners.get(&id.0) {
            if owner.claim != claim {
                return Err(Code::StaleOwner);
            }
            // Additional defense against an accidentally displaced lock.
            // Not protection against a hostile directory replacement race.
            // Inspection failure (e.g. EMFILE) is not evidence of loss.
            // Keep the lifetime lock unless the name is gone or differs.
            if let Some(lock) = open(&self.dir, &format!("{id}.lock"), true)? {
                let current = metadata(&lock, false)?;
                let pinned = owner.lock.metadata().map_err(|_| Code::Unavailable)?;
                if (current.dev(), current.ino()) == (pinned.dev(), pinned.ino()) {
                    return Ok(());
                }
            }
            self.owners.remove(&id.0);
            return Err(Code::StaleOwner);
        }
        match open(&self.dir, &format!("{id}.jsonl"), false)? {
            Some(_) => Err(Code::StaleOwner),
            None => Err(Code::NotFound),
        }
    }

    fn commit(&self, id: SessionId, append: Append) -> Result<Reply, Code> {
        let (mut file, saved) = self.load(id, true)?;
        let revision = append.revision;
        let op = append.operation_id;
        if let Some(bytes) = saved.prepare(append)? {
            publish(&mut file, &bytes, self.sync)?;
        } else {
            (self.sync)(&file).map_err(|_| Code::Uncertain)?;
        }
        Ok(receipt(id, op, revision, Durability::ProcessCrash))
    }

    fn list(&self, after: Option<SessionId>, limit: u32, mut budget: usize) -> Result<Reply, Code> {
        let ids = candidates(&self.dir, self.directory_limit, after, limit)?;
        let mut sessions = vec![];
        let found = ids.len();
        for id in ids.into_iter().take(limit as usize).map(SessionId) {
            // Always inspect at least one journal. Do not replay 64 large
            // histories in one transaction merely to return summaries.
            let (_, saved) = self.load(id, false)?;
            sessions.push(saved.tree.summary(self.availability(id)));
            budget = budget.saturating_sub(saved.bytes);
            if budget == 0 {
                break;
            }
        }
        let next_after = sessions
            .last()
            .filter(|_| sessions.len() < found)
            .map(|s| s.session_id);
        Ok(Reply::Listed {
            sessions,
            next_after,
        })
    }

    pub fn execute(&mut self, command: &Command) -> Result<Response, Code> {
        let previous = self.pages.take();
        let _gate = transaction(&self.dir)?;
        match command {
            Command::Create {
                session_id,
                operation_id,
                header,
            } => self.create(*session_id, *operation_id, header),
            Command::List { after, limit } => self.list(*after, *limit, PAGE_BYTES),
            Command::Inspect { session_id } => {
                let (_, saved) = self.load(*session_id, false)?;
                Ok(Reply::Inspected {
                    summary: saved.tree.summary(self.availability(*session_id)),
                    header: saved.tree.header,
                })
            }
            Command::Acquire { session_id } => {
                return self.acquire(*session_id).map(Response::Granted);
            }
            Command::Release { session_id, claim } => {
                self.require(*session_id, *claim)?;
                self.owners.remove(&session_id.0);
                Ok(Reply::Released {
                    session_id: *session_id,
                    released: true,
                })
            }
            Command::Read {
                session_id,
                revision,
                offset,
                limit,
            } => {
                let (reply, index) =
                    self.read(previous, *session_id, *revision, *offset, *limit)?;
                if matches!(
                    reply,
                    Reply::Page {
                        next_offset: Some(_),
                        ..
                    }
                ) {
                    self.pages = Some(index);
                }
                Ok(reply)
            }
            Command::Commit {
                session_id,
                claim,
                operation_id,
                base_revision,
                revision,
                head,
                entries,
            } => {
                self.require(*session_id, *claim)?;
                self.commit(
                    *session_id,
                    Append {
                        operation_id: *operation_id,
                        base_revision: *base_revision,
                        revision: *revision,
                        head: *head,
                        entries: entries.clone(),
                    },
                )
            }
            Command::Initialize { .. } | Command::Configure { .. } => Err(Code::InvalidParams),
        }
        .map(Response::Standard)
    }
}

fn rename_error(error: Errno) -> Code {
    // POSIX rename does not guarantee an unchanged destination on EIO.
    if error == Errno::IO {
        Code::Uncertain
    } else {
        errno(error)
    }
}

fn install(
    dir: &File,
    name: &str,
    bytes: &[u8],
    sync: impl Fn(&File) -> io::Result<()>,
) -> Result<(), Code> {
    let stage = format!(".moly-create-{}", Uuid::new_v4());
    exclusive(dir, &stage, |file| {
        file.write_all(bytes)
            .and_then(|()| sync(file))
            .map_err(|_| Code::Unavailable)?;
        fs::renameat_with(dir, &stage, dir, name, fs::RenameFlags::NOREPLACE).map_err(rename_error)
    })?;
    sync(dir).map_err(|_| Code::Uncertain)
}

fn publish<W: Write>(
    file: &mut W,
    bytes: &[u8],
    sync: impl FnOnce(&W) -> io::Result<()>,
) -> Result<(), Code> {
    file.write_all(bytes)
        .and_then(|()| sync(file))
        .map_err(|_| Code::Uncertain)
}

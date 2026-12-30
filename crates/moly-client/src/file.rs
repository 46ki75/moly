//! Optional Client-owned Executor. Only the host selects a physical path.
use crate::GuardedTool;
use std::path::Path;

#[cfg(target_os = "linux")]
mod linux;

/// A sanitized reason why a physical document cannot be selected.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum FileWorkspaceError {
    /// There is no safe replacement backend for this target.
    #[error("selected-file editing is currently supported only on Linux")]
    UnsupportedPlatform,
    /// The root must be absolute and the selected name a visible relative path.
    #[error("expected an absolute workspace root and a permitted relative file path")]
    InvalidPath,
    /// A type, link, text, size or metadata constraint failed.
    #[error(
        "expected a single-link, owner-writable UTF-8 file up to 64 KiB without special metadata"
    )]
    UnsupportedFile,
    /// Resolution, locking, filesystem support or access failed.
    #[error("selected file unavailable; check the path, permissions and filesystem support")]
    Unavailable,
    /// The selected path no longer identifies the expected document.
    #[error("selected file changed; inspect it before selecting again")]
    Changed,
}

/// Read and edit one existing file in a trusted local workspace. All writers
/// must take an exclusive advisory lock on its parent directory around each
/// update, including renames. Keep the directory tree stable. This is not a
/// sandbox or a defense against writers that ignore the lock.
///
/// Clones share the selection. Only replacements by this instance advance the
/// selected inode. An external replacement requires explicit reselection.
#[derive(Clone)]
pub struct FileWorkspace(
    #[cfg(target_os = "linux")] std::sync::Arc<linux::Selection>,
    #[cfg(not(target_os = "linux"))] std::convert::Infallible,
);

impl FileWorkspace {
    /// Select an existing, visible file beneath an absolute, symlink-free root.
    /// Requires Linux `openat2`, directory locking and extended attribute queries.
    /// No fallback on unsupported systems. Supply a slash-separated relative
    /// path; neither links nor mount crossings beneath the root are permitted.
    /// Select only regular, owner-writable, single-link UTF-8 files up to 64 KiB
    /// without special mode bits or extended attributes. Use ordinary local
    /// filesystems without other metadata that must survive inode replacement.
    pub async fn open(root: &Path, path: &str) -> Result<Self, FileWorkspaceError> {
        #[cfg(target_os = "linux")]
        {
            let root = root.to_owned();
            let path = path.to_owned();
            tokio::task::spawn_blocking(move || linux::Selection::open(root, path))
                .await
                .map_err(|_| FileWorkspaceError::Unavailable)?
                .map(|selection| Self(selection.into()))
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (root, path);
            Err(FileWorkspaceError::UnsupportedPlatform)
        }
    }

    /// Register together with [`crate::Client::register_guarded_tools`] or
    /// its approval variant on a Server with no bundled tools. This discloses
    /// the relative path and permits content probing even before approval.
    /// Review receives path, version, before and after text. Without a hook
    /// edits run without prompting. Replacement preserves owner, group and
    /// ordinary mode, not inode or timestamps. Cancellation, timeout or lost
    /// replies are not rollback; inspect disk before any further action.
    pub fn tools(&self) -> Vec<GuardedTool> {
        #[cfg(target_os = "linux")]
        return self.0.tools();
        #[cfg(not(target_os = "linux"))]
        match self.0 {}
    }
}

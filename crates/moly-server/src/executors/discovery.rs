//! Opt-in navigation for trusted workspaces. This is a visibility policy, not a sandbox.

mod observations;

use super::{ReadFailure, path_argument, read_content};
pub(super) use moly_protocol::workspace::LIST_DIRECTORY as LIST;
use moly_protocol::workspace::{
    MAX_LIST_ENTRIES as MAX_ENTRIES, MAX_OBSERVATION_BYTES as MAX_OUTPUT, MAX_PATH_BYTES,
    MAX_PATH_COMPONENTS as MAX_COMPONENTS, MAX_SCAN_ENTRIES as MAX_SCAN,
};
use serde_json::{Value, json};
use std::{
    fs::Metadata,
    path::{Path, PathBuf},
};
use tokio::fs;

pub(super) async fn execute(
    root: &Path,
    name: &str,
    arguments: &Value,
) -> Result<Value, ReadFailure> {
    match name {
        observations::LINES => return observations::window(root, arguments).await,
        observations::SEARCH => return observations::search(root, arguments).await,
        _ => {}
    }
    let path = path_argument(arguments).ok_or(if name == LIST {
        ReadFailure::InvalidDirectoryArguments
    } else {
        ReadFailure::InvalidArguments
    })?;
    let (absolute, relative) = resolve(root, path).await?;
    if name == LIST {
        list(&absolute, relative).await
    } else {
        Ok(json!({"content":read_content(&absolute).await?}))
    }
}

// Apply the same policy to every component, not just the final file. Do not
// silently interpret Windows drive prefixes, streams or path separators.
fn visible(name: &str) -> bool {
    if name.is_empty()
        || name.starts_with('.')
        || name.contains(['/', '\\', ':'])
        || name.chars().any(char::is_control)
    {
        return false;
    }
    #[cfg(windows)]
    if name.ends_with(['.', ' ']) || name.contains('~') {
        return false;
    }
    let lower = name.to_ascii_lowercase();
    !matches!(
        lower.as_str(),
        "target" | "node_modules" | "credentials" | "credentials.json" | "id_rsa" | "id_ed25519"
    ) && ![".pem", ".key", ".p12", ".pfx"]
        .iter()
        .any(|ext| lower.ends_with(ext))
}

fn allowed(metadata: &Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        // FILE_ATTRIBUTE_HIDDEN | FILE_ATTRIBUTE_REPARSE_POINT (including junctions).
        if metadata.file_attributes() & (0x2 | 0x400) != 0 {
            return false;
        }
    }
    metadata.is_dir() || metadata.is_file()
}

async fn resolve<'a>(root: &Path, path: &'a str) -> Result<(PathBuf, &'a str), ReadFailure> {
    if path == "." {
        return Ok((root.to_owned(), ""));
    }
    if path.len() > MAX_PATH_BYTES || path.split('/').count() > MAX_COMPONENTS {
        return Err(ReadFailure::PermissionDenied);
    }
    let mut current = root.to_owned();
    for name in path.split('/') {
        if !visible(name) {
            return Err(ReadFailure::PermissionDenied);
        }
        current.push(name);
        if !allowed(&fs::symlink_metadata(&current).await?) {
            return Err(ReadFailure::PermissionDenied);
        }
    }
    let absolute = fs::canonicalize(current).await?;
    if !absolute.starts_with(root) {
        return Err(ReadFailure::OutsideWorkspace);
    }
    Ok((absolute, path))
}

async fn list(directory: &Path, relative: &str) -> Result<Value, ReadFailure> {
    if !fs::metadata(directory).await?.is_dir() {
        return Err(ReadFailure::NotDirectory);
    }
    let mut reader = fs::read_dir(directory).await?;
    let mut entries = Vec::new();
    let mut truncated = false;
    let prefix = if relative.is_empty() {
        String::new()
    } else {
        format!("{relative}/")
    };
    // Count even excluded entries. Only one extra directory entry is fetched
    // to distinguish a complete scan exactly at the limit.
    for index in 0..=MAX_SCAN {
        let Some(entry) = reader.next_entry().await? else {
            break;
        };
        if index == MAX_SCAN {
            truncated = true;
            break;
        }
        let Ok(name) = entry.file_name().into_string() else {
            truncated = true;
            continue;
        };
        if !visible(&name) {
            continue;
        }
        // DirEntry::metadata does not follow symbolic links.
        let Ok(metadata) = entry.metadata().await else {
            truncated = true;
            continue;
        };
        if !allowed(&metadata) {
            continue;
        }
        let path = format!("{prefix}{name}");
        if path.len() > MAX_PATH_BYTES || path.split('/').count() > MAX_COMPONENTS {
            truncated = true;
            continue;
        }
        let kind = if metadata.is_dir() {
            "directory"
        } else {
            "file"
        };
        entries.push((path, kind));
    }
    entries.sort_unstable();
    let mut output = Vec::new();
    let mut size = br#"{"entries":[],"truncated":false}"#.len();
    for (path, kind) in entries {
        let entry = json!({"path":path,"kind":kind});
        size += entry.to_string().len() + usize::from(!output.is_empty());
        if output.len() == MAX_ENTRIES || size > MAX_OUTPUT {
            truncated = true;
            break;
        }
        output.push(entry);
    }
    Ok(json!({"entries":output,"truncated":truncated}))
}

#[cfg(test)]
mod tests;

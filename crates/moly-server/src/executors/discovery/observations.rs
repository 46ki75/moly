//! Small observations over the same files as discovery-mode read_file.
use super::{MAX_OUTPUT, Path, ReadFailure, ToolDefinition, Value, json, read_content, resolve};
use serde::Deserialize;

pub(super) const LINES: &str = "read_lines";
pub(super) const SEARCH: &str = "search_text";
const MAX_LINES: usize = 200;
const MAX_FILES: usize = 16;
const MAX_QUERY_BYTES: usize = 256;
const MAX_HITS: usize = 64;

pub(in crate::executors) fn lines_definition() -> ToolDefinition {
    ToolDefinition {
        name: LINES.into(),
        description: "Read complete lines of one UTF-8 workspace file (64 KiB max). Line numbers start at 1. Follow next_line until null; a window may be shorter than requested.".into(),
        input_schema: json!({
            "type":"object", "additionalProperties":false, "required":["path","start_line","count"],
            "properties":{
                "path":{"type":"string","minLength":1},
                "start_line":{"type":"integer","minimum":1},
                "count":{"type":"integer","minimum":1,"maximum":MAX_LINES}
            }
        }),
    }
}

pub(in crate::executors) fn search_definition() -> ToolDefinition {
    ToolDefinition {
        name: SEARCH.into(),
        description: "Find a case-sensitive literal (one line, max 256 UTF-8 bytes) in the given UTF-8 files (64 KiB each). Returns matching line numbers per file for read_lines. A truncated result is incomplete.".into(),
        input_schema: json!({
            "type":"object", "additionalProperties":false, "required":["paths","query"],
            "properties":{
                "paths":{"type":"array","minItems":1,"maxItems":MAX_FILES,"uniqueItems":true,"items":{"type":"string","minLength":1}},
                "query":{"type":"string","minLength":1,"maxLength":MAX_QUERY_BYTES}
            }
        }),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Window<'a> {
    path: &'a str,
    start_line: usize,
    count: usize,
}

pub(super) async fn window(root: &Path, arguments: &Value) -> Result<Value, ReadFailure> {
    let Window {
        path,
        start_line,
        count,
    } = Window::deserialize(arguments).map_err(|_| ReadFailure::InvalidWindow)?;
    if !arguments.is_object()
        || path.is_empty()
        || path.contains('\0')
        || start_line == 0
        || !(1..=MAX_LINES).contains(&count)
    {
        return Err(ReadFailure::InvalidWindow);
    }
    let (file, _) = resolve(root, path).await?;
    let text = read_content(&file).await?;
    let mut lines = text.split_inclusive('\n').skip(start_line - 1).peekable();
    let mut content = String::new();
    let mut taken = 0;
    // Reserve the envelope including both line numbers. Count JSON escapes
    // once per line rather than repeatedly serializing the growing window.
    let mut available = MAX_OUTPUT - 96;
    while taken < count {
        let Some(line) = lines.peek() else { break };
        let size = json!(line).to_string().len() - 2;
        if size > available {
            if taken == 0 {
                return Err(ReadFailure::LineTooLarge);
            }
            break;
        }
        available -= size;
        content.push_str(line);
        lines.next();
        taken += 1;
    }
    let next = lines.peek().map(|_| start_line + taken);
    Ok(json!({"content":content,"start_line":start_line,"next_line":next}))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Search<'a> {
    #[serde(borrow)]
    paths: Vec<&'a str>,
    query: &'a str,
}

pub(super) async fn search(root: &Path, arguments: &Value) -> Result<Value, ReadFailure> {
    // Check the array bound before deserializing into a new Vec.
    if !arguments["paths"]
        .as_array()
        .is_some_and(|paths| (1..=MAX_FILES).contains(&paths.len()))
    {
        return Err(ReadFailure::InvalidSearch);
    }
    let Search { paths, query } =
        Search::deserialize(arguments).map_err(|_| ReadFailure::InvalidSearch)?;
    if query.is_empty()
        || query.len() > MAX_QUERY_BYTES
        || query.contains(['\r', '\n', '\0'])
        || paths
            .iter()
            .enumerate()
            .any(|(i, p)| p.is_empty() || p.contains('\0') || paths[..i].contains(p))
    {
        return Err(ReadFailure::InvalidSearch);
    }
    let mut matches = Vec::new();
    let mut hits = 0;
    let mut truncated = false;
    let mut size = br#"{"matches":[],"truncated":false}"#.len();
    for path in paths {
        let (file, _) = resolve(root, path).await?;
        let text = read_content(&file).await?;
        let mut lines = Vec::new();
        for (index, line) in text.lines().enumerate() {
            if line.contains(query) {
                if hits == MAX_HITS {
                    truncated = true;
                    break;
                }
                lines.push(index + 1);
                hits += 1;
            }
        }
        if !lines.is_empty() {
            let group = json!({"path":path,"lines":lines});
            size += group.to_string().len() + usize::from(!matches.is_empty());
            if size > MAX_OUTPUT {
                truncated = true;
                break;
            }
            matches.push(group);
        }
        if truncated {
            break;
        }
    }
    Ok(json!({"matches":matches,"truncated":truncated}))
}

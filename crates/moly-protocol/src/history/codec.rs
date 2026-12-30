use super::*;
use serde::de::{self, DeserializeOwned};
use std::io;

pub(super) fn canonical_uuid<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Uuid, D::Error> {
    let text = String::deserialize(deserializer)?;
    let id = Uuid::parse_str(&text).map_err(|_| de::Error::custom("Invalid history identity"))?;
    if id.is_nil() || id.to_string() != text {
        return Err(de::Error::custom("Invalid history identity"));
    }
    Ok(id)
}

pub(super) fn session_id<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<SessionId, D::Error> {
    canonical_uuid(deserializer).map(SessionId)
}

// A custom deserializer prevents Serde's missing-Option default from turning an
// omitted root/reset marker into an explicit null with different semantics.
pub(super) fn required_option<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer)
}

fn checked_object<T: DeserializeOwned, E: de::Error>(value: Value) -> Result<T, E> {
    if !value.is_object() {
        return Err(E::custom("Expected history object"));
    }
    serde_json::from_value(value).map_err(|_| E::custom("Invalid history object"))
}

pub(super) fn object<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: DeserializeOwned,
{
    checked_object(Value::deserialize(deserializer)?)
}

pub(super) fn optional_object<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: DeserializeOwned,
{
    let value = Value::deserialize(deserializer)?;
    if value.is_null() {
        Ok(None)
    } else {
        checked_object(value).map(Some)
    }
}

pub(super) fn objects<'de, D, T>(deserializer: D) -> Result<Vec<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: DeserializeOwned,
{
    Vec::<Value>::deserialize(deserializer)?
        .into_iter()
        .map(checked_object)
        .collect()
}

pub(super) fn decode(input: &str) -> Result<ConversationHistory, HistoryError> {
    let (header, entries, selection) = decode_snapshot(input, FORMAT_VERSION)?;
    let history = ConversationHistory {
        header,
        entries,
        selection,
    };
    history.validate()?;
    Ok(history)
}

pub(super) fn decode_snapshot<E: DeserializeOwned>(
    input: &str,
    version: u16,
) -> Result<(SessionHeader, Vec<E>, Selection), HistoryError> {
    if input.len() > MAX_SNAPSHOT_BYTES {
        return Err(HistoryError::LimitExceeded);
    }
    if !input.ends_with('\n') {
        return Err(HistoryError::IncompleteSnapshot);
    }
    let mut header = None;
    let mut entries = Vec::new();
    let mut selection = None;
    for line in input.split_terminator('\n') {
        match decode_line(line, version)? {
            Record::Session(value) if header.is_none() => header = Some(value),
            Record::Entry(value) if header.is_some() && selection.is_none() => {
                if entries.len() == MAX_ENTRIES {
                    return Err(HistoryError::LimitExceeded);
                }
                entries.push(value);
            }
            Record::Selection(value) if header.is_some() && selection.is_none() => {
                selection = Some(value);
            }
            _ => return Err(HistoryError::IncompleteSnapshot),
        }
    }
    Ok((
        header.ok_or(HistoryError::IncompleteSnapshot)?,
        entries,
        selection.ok_or(HistoryError::IncompleteSnapshot)?,
    ))
}

pub(crate) fn decode_record(line: &str) -> Result<HistoryRecord, HistoryError> {
    decode_line(line, FORMAT_VERSION)
}

pub(super) fn decode_line<T: DeserializeOwned>(
    line: &str,
    expected: u16,
) -> Result<T, HistoryError> {
    if line.len() > MAX_RECORD_BYTES {
        return Err(HistoryError::LimitExceeded);
    }
    check_integer_tokens(line)?;
    let value = crate::json::decode_unique_json(line).map_err(|_| HistoryError::InvalidRecord)?;
    // Internally tagged Serde enums also accept ["tag", ...fields].
    // Both levels of the portable format require object discriminators.
    let kind = value
        .get("type")
        .and_then(Value::as_str)
        .ok_or(HistoryError::InvalidRecord)?;
    if kind == "entry" && !value["data"]["kind"].is_string() {
        return Err(HistoryError::InvalidRecord);
    }
    if kind == "session"
        && let Some(version) = value.get("format_version").and_then(Value::as_u64)
        && version != u64::from(expected)
    {
        return Err(HistoryError::UnsupportedVersion);
    }
    serde_json::from_value(value).map_err(|_| HistoryError::InvalidRecord)
}

// Serde otherwise promotes overflowing integer tokens to rounded floats, even
// inside opaque data. Inspect only numeric lexemes; the JSON decoder still owns
// grammar validation. String contents (including escaped quotes) are untouched.
pub(crate) fn check_integer_tokens(line: &str) -> Result<(), HistoryError> {
    let bytes = line.as_bytes();
    let (mut position, mut in_string, mut escaped) = (0, false, false);
    while position < bytes.len() {
        let byte = bytes[position];
        if in_string {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                in_string = false;
            }
        } else if byte == b'"' {
            in_string = true;
        } else if byte == b'-' || byte.is_ascii_digit() {
            let start = position;
            position += 1;
            while position < bytes.len()
                && (bytes[position].is_ascii_digit()
                    || matches!(bytes[position], b'.' | b'e' | b'E' | b'+' | b'-'))
            {
                position += 1;
            }
            let token = &line[start..position];
            if !token.contains(['.', 'e', 'E']) {
                let valid = if token.starts_with('-') {
                    token.parse::<i64>().is_ok()
                } else {
                    token.parse::<u64>().is_ok()
                };
                if !valid {
                    return Err(HistoryError::InvalidData);
                }
            }
            continue;
        }
        position += 1;
    }
    Ok(())
}

// Only the entry payload differs. Decode owned records and encode borrowed
// records so validation never clones large opaque Provider data.
#[derive(Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Record<H, E, S> {
    Session(H),
    Entry(E),
    Selection(S),
}

type RecordRef<'a, E> = Record<&'a SessionHeader, &'a E, &'a Selection>;

fn records<'a, E: 'a>(
    header: &'a SessionHeader,
    entries: impl IntoIterator<Item = &'a E>,
    selection: &'a Selection,
) -> impl Iterator<Item = RecordRef<'a, E>> {
    std::iter::once(Record::Session(header))
        .chain(entries.into_iter().map(Record::Entry))
        .chain(std::iter::once(Record::Selection(selection)))
}

struct RecordSize(usize);
impl io::Write for RecordSize {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self.0.saturating_add(bytes.len());
        if self.0 > MAX_RECORD_BYTES {
            return Err(io::Error::other("History record limit exceeded"));
        }
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) fn compact_size(record: &impl Serialize) -> Result<usize, HistoryError> {
    let mut size = RecordSize(0);
    serde_json::to_writer(&mut size, record).map_err(|_| HistoryError::LimitExceeded)?;
    Ok(size.0)
}

pub(crate) fn entry_size(entry: &impl Serialize) -> Result<usize, HistoryError> {
    compact_size(&RecordRef::Entry(entry))
}

pub(super) fn check_sizes<E: Serialize>(
    header: &SessionHeader,
    entries: &[E],
    selection: &Selection,
) -> Result<(), HistoryError> {
    let mut total = 0usize;
    for record in records(header, entries, selection) {
        total = total.saturating_add(compact_size(&record)? + 1);
        if total > MAX_SNAPSHOT_BYTES {
            return Err(HistoryError::LimitExceeded);
        }
    }
    Ok(())
}

pub(super) fn encode(history: &ConversationHistory) -> Result<String, HistoryError> {
    history.validate()?;
    let mut entries: Vec<_> = history.entries.iter().collect();
    entries.sort_unstable_by_key(|entry| entry.sequence);
    encode_sorted(&history.header, entries, &history.selection)
}

pub(super) fn encode_sorted<E: Serialize>(
    header: &SessionHeader,
    entries: Vec<&E>,
    selection: &Selection,
) -> Result<String, HistoryError> {
    let mut output = String::new();
    for record in records(header, entries, selection) {
        let line = serde_json::to_string(&record).map_err(|_| HistoryError::InvalidRecord)?;
        output.push_str(&line);
        output.push('\n');
    }
    Ok(output)
}

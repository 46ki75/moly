//! Pure JSON validation shared by independent schemas, not a transport.
use serde::{
    Deserialize,
    de::{self, MapAccess, SeqAccess, Visitor},
};
use serde_json::Value;
use std::fmt;

/// Parse an Agent Server JSON payload before decoding its [`crate::Message`].
/// Guarded registrations, their acknowledgments, and queue commands require
/// unique keys throughout, even with escaped spellings. The caller still
/// enforces framing and version limits.
pub fn decode_agent_json(bytes: &[u8]) -> serde_json::Result<Value> {
    let parsed: Parsed = serde_json::from_slice(bytes)?;
    if parsed.require_unique {
        parsed.unique()
    } else {
        // Preserve ordinary v3 decoding, including opaque data.
        Ok(parsed.value)
    }
}

/// History records require unique keys unconditionally, even inside replay data.
pub(crate) fn decode_unique_json(text: &str) -> serde_json::Result<Value> {
    serde_json::from_str::<Parsed>(text)?.unique()
}

#[derive(Default)]
struct Parsed {
    value: Value,
    // Duplicates anywhere in the subtree matter. Only the outermost object's
    // method/result can identify an envelope; never infer it from nested data.
    duplicate: bool,
    require_unique: bool,
}

impl Parsed {
    fn scalar(value: impl Into<Value>) -> Self {
        Self {
            value: value.into(),
            ..Self::default()
        }
    }

    fn unique(self) -> serde_json::Result<Value> {
        if self.duplicate {
            return Err(de::Error::custom("Duplicate JSON field"));
        }
        Ok(self.value)
    }
}

impl<'de> Deserialize<'de> for Parsed {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct JsonVisitor;
        impl<'de> Visitor<'de> for JsonVisitor {
            type Value = Parsed;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON value")
            }
            fn visit_unit<E: de::Error>(self) -> Result<Parsed, E> {
                Ok(Parsed::default())
            }
            fn visit_bool<E: de::Error>(self, value: bool) -> Result<Parsed, E> {
                Ok(Parsed::scalar(value))
            }
            fn visit_i64<E: de::Error>(self, value: i64) -> Result<Parsed, E> {
                Ok(Parsed::scalar(value))
            }
            fn visit_u64<E: de::Error>(self, value: u64) -> Result<Parsed, E> {
                Ok(Parsed::scalar(value))
            }
            fn visit_f64<E: de::Error>(self, value: f64) -> Result<Parsed, E> {
                serde_json::Number::from_f64(value)
                    .map(Parsed::scalar)
                    .ok_or_else(|| E::custom("Invalid JSON number"))
            }
            fn visit_str<E: de::Error>(self, value: &str) -> Result<Parsed, E> {
                Ok(Parsed::scalar(value))
            }
            fn visit_string<E: de::Error>(self, value: String) -> Result<Parsed, E> {
                Ok(Parsed::scalar(value))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Parsed, A::Error> {
                let mut parsed = Parsed::default();
                let mut values = Vec::new();
                while let Some(item) = seq.next_element::<Parsed>()? {
                    parsed.duplicate |= item.duplicate;
                    values.push(item.value);
                }
                parsed.value = Value::Array(values);
                Ok(parsed)
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Parsed, A::Error> {
                let mut parsed = Parsed::default();
                let mut values = serde_json::Map::new();
                while let Some((key, item)) = map.next_entry::<String, Parsed>()? {
                    // Observe every spelling before insertion: a second method
                    // cannot change registration or delivery semantics.
                    parsed.require_unique |= (key == "method"
                        && matches!(
                            item.value.as_str(),
                            Some(
                                "tools.register_guarded"
                                    | "message.send"
                                    | "message.cancel"
                                    | "message.list_pending"
                            )
                        ))
                        || (key == "result" && item.value.get("guarded").is_some());
                    parsed.duplicate |= item.duplicate;
                    parsed.duplicate |= values.insert(key, item.value).is_some();
                }
                parsed.value = Value::Object(values);
                Ok(parsed)
            }
        }
        deserializer.deserialize_any(JsonVisitor)
    }
}

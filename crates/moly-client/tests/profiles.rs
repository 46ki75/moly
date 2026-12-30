//! Portable configuration contract through the public Client SDK.
use moly_client::profile::{Catalog, Error};

const WORK: &str = r#"{"provider":"gateway","model":"family/model:λ","sessionStore":"workspace","credentialStore":"account","credentialRef":"work-api-key"}"#;

#[test]
fn catalogs_are_strict_named_objects() -> Result<(), Error> {
    let catalog = Catalog::parse(&format!(r#"{{"work":{WORK},"local":{WORK}}}"#))?;
    assert_eq!(catalog.names().collect::<Vec<_>>(), ["local", "work"]);
    let no_key = WORK.replace(r#","credentialRef":"work-api-key""#, "");
    Catalog::parse(&format!(r#"{{"local":{no_key}}}"#))?;
    for invalid in [
        "[]".into(),
        "{}".into(),
        format!(r#"{{"work":{WORK}}} trailing"#),
        format!(r#"{{"work":{WORK},"wo\u0072k":{WORK}}}"#),
        format!(r#"{{"../work":{WORK}}}"#),
        format!(r#"{{"work":{WORK},"bad":{{}}}}"#),
        r#"{"work":["a","b","c","d","e"]}"#.into(),
    ] {
        assert!(matches!(
            Catalog::parse(&invalid),
            Err(Error::InvalidCatalog)
        ));
    }
    Ok(())
}

#[test]
fn reject_unscoped_state_authority_and_ambiguous_fields() {
    for field in [
        r#""oauthToken":"canary""#,
        r#""history":[]"#,
        r#""previous_response_id":"canary""#,
        r#""command":"canary""#,
        r#""endpoint":"canary""#,
        r#""options":{"secret":"canary"}"#,
        r#""inherits":"base""#,
        r#""pr\u006fvider":"other""#,
    ] {
        let text = format!(r#"{{"work":{{{field},{}}}}}"#, &WORK[1..WORK.len() - 1]);
        assert!(serde_json::from_str::<serde_json::Value>(&text).is_ok());
        let Err(error) = Catalog::parse(&text) else {
            panic!("invalid profile accepted")
        };
        assert_eq!(error, Error::InvalidCatalog);
        assert!(!error.to_string().contains("canary"));
    }
}

#[test]
fn limits_are_utf8_bytes_and_references_are_not_paths() {
    let parse =
        |from: &str, to: &str| Catalog::parse(&format!(r#"{{"work":{}}}"#, WORK.replace(from, to)));
    assert!(parse("family/model:λ", &"λ".repeat(128)).is_ok());
    assert!(parse("gateway", &"x".repeat(64)).is_ok());
    for (from, to) in [
        ("gateway", "not allowed"),
        ("workspace", &"a".repeat(65)),
        ("family/model:λ", &"λ".repeat(129)),
        ("family/model:λ", " "),
        ("family/model:λ", r"one\ntwo"),
        ("account", ""),
        ("work-api-key", "../key"),
        (r#""work-api-key""#, "null"),
    ] {
        assert!(matches!(parse(from, to), Err(Error::InvalidCatalog)));
    }
    let mut text = format!(r#"{{"work":{WORK}}}"#);
    text.push_str(&" ".repeat(65536 - text.len()));
    assert!(Catalog::parse(&text).is_ok());
    text.push(' ');
    assert!(matches!(Catalog::parse(&text), Err(Error::CatalogTooLarge)));
}

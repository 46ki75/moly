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
fn resolve_only_the_requested_profile_without_inheriting_a_credential() -> Result<(), Error> {
    let local = r#"{"provider":"other","model":"model-B","sessionStore":"volatile","credentialStore":"memory"}"#;
    for input in [
        format!(r#"{{"work":{WORK},"Work":{local}}}"#),
        format!(r#"{{"Work":{local},"work":{WORK}}}"#),
    ] {
        let profiles = Catalog::parse(&input)?;
        let a = profiles.resolve("work")?;
        assert_eq!(a.name(), "work");
        assert_eq!(a.model(), "family/model:λ");
        assert_eq!(a.provider(), "gateway");
        assert_eq!(a.session_store(), "workspace");
        assert_eq!(a.credential_store(), "account");
        assert_eq!(a.credential_ref(), Some("work-api-key"));
        let b = profiles.resolve("Work")?;
        assert_eq!(b.name(), "Work");
        assert_eq!(b.model(), "model-B");
        assert_eq!(b.provider(), "other");
        assert_eq!(b.session_store(), "volatile");
        assert_eq!(b.credential_store(), "memory");
        assert_eq!(b.credential_ref(), None);
        assert_eq!(
            a.credential_ref(),
            profiles.resolve("work")?.credential_ref()
        );
    }
    Ok(())
}

#[test]
fn explicit_selection_never_guesses_a_default_or_echoes_bad_input() -> Result<(), Error> {
    let profiles = Catalog::parse(&format!(r#"{{"default":{WORK}}}"#))?;
    for name in ["", " default", "default\n", "../default", &"x".repeat(65)] {
        assert!(matches!(profiles.resolve(name), Err(Error::InvalidName)));
    }
    let Err(error) = profiles.resolve("private-sentinel") else {
        panic!("unknown profile accepted")
    };
    assert_eq!(error, Error::UnknownProfile);
    assert!(!error.to_string().contains("private-sentinel"));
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

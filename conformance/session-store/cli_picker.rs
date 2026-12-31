//! Synthetic display facts, not metadata acquisition or interactive input.
use super::{Failure, Row};
use crate::saving::{
    latest::{
        Blocker,
        Recency::{Accepted, Empty, Possible},
    },
    tests::{Sink, invocation, row},
};
use moly_client::protocol::store::{
    MAX_ITEMS,
    discovery::{MAX_WORKSPACE_BYTES, Scope},
};

fn named<'a>(id: u128, group: Option<&'a str>, title: Option<&'a str>) -> Row<'a> {
    Row {
        session: row(id, Empty),
        group,
        title,
    }
}

fn here(key: &str) -> Scope {
    Scope::Workspace {
        workspace: key.to_string(),
    }
}

#[test]
fn all_is_not_reveal_and_absence_is_not_a_verified_match() -> Result<(), Failure> {
    let cli = invocation(&[], false);
    let limit = "é".repeat(MAX_WORKSPACE_BYTES / 2);
    let invalid = format!("{limit}x");
    let keys = [
        None,
        Some(""),
        Some("a"),
        Some("A"),
        Some("A "),
        Some("A/sub"),
        Some("é"),
        Some("e\u{301}"),
        Some(limit.as_str()),
        Some(invalid.as_str()),
    ];
    for current in keys {
        for group in keys {
            let rows = [named(1, group, Some("private"))];
            let mut out = Vec::new();
            cli.picker(&Scope::All, current, &rows)?.show(&mut out)?;
            let visible = matches!(current, Some(key) if !key.is_empty() && key != invalid)
                && current == group;
            let label = if visible { r#""private""# } else { "[hidden]" };
            assert!(
                out == format!("No accepted input:\n  {} {label}\n", rows[0].session.id).as_bytes()
            );
        }
    }
    Ok(())
}

#[test]
fn a_filtered_batch_requires_an_exact_current_group_on_every_row() -> Result<(), Failure> {
    let cli = invocation(&["--connect", "endpoint"], false);
    let local = named(1, Some("A"), Some("local"));
    let mut out = Vec::new();
    cli.picker(&here("A"), Some("A"), &[local])?
        .show(&mut out)?;
    assert!(out.ends_with(b" \"local\"\n"));
    for group in [None, Some(""), Some("a"), Some("A ")] {
        let rows = [local, named(2, group, Some("private"))];
        assert!(cli.picker(&here("A"), Some("A"), &rows).is_err());
        assert!(cli.picker(&here("A"), group, &[local]).is_err());
    }
    assert!(cli.picker(&here("B"), Some("A"), &[local]).is_err());
    let invalid = "界".repeat(MAX_WORKSPACE_BYTES / 3 + 1);
    for bad in ["", invalid.as_str()] {
        assert!(
            cli.picker(&here(bad), Some(bad), &[named(1, Some(bad), None)])
                .is_err()
        );
    }
    Ok(())
}

#[test]
fn reveal_is_scoped_to_one_row_and_one_display() -> Result<(), Failure> {
    let cli = invocation(&[], false);
    let rows = [
        named(3, Some("A"), Some("local")),
        named(1, Some("B"), Some("other")),
        named(2, None, Some("unassociated")),
    ];
    let picker = cli.picker(&Scope::All, Some("A"), &rows)?;
    let mut original = Vec::new();
    picker.show(&mut original)?;
    assert!(
        original
            == format!(
                "No accepted input:\n  {} \"local\"\n  {} [hidden]\n  {} [hidden]\n",
                rows[0].session.id, rows[1].session.id, rows[2].session.id
            )
            .as_bytes()
    );
    for (index, title) in [(1, "other"), (2, "unassociated")] {
        let mut out = Vec::new();
        let id = rows[index].session.id;
        picker.reveal(id, &mut out)?;
        assert!(out == format!("  {id} \"{title}\"\n").as_bytes());
        let mut redraw = Vec::new();
        picker.show(&mut redraw)?;
        assert!(original == redraw);
    }
    let mut missing = Sink::default();
    assert!(matches!(
        picker.reveal(row(4, Empty).id, &mut missing),
        Err(Failure::Unknown)
    ));
    assert!(missing.bytes.is_empty() && missing.flushes == 0);

    // The same logical IDs in another binding do not inherit disclosure.
    let other = [
        named(3, None, None),
        named(1, None, Some("different")),
        named(2, Some("B"), None),
    ];
    let mut display = Vec::new();
    cli.picker(&Scope::All, Some("A"), &other)?
        .show(&mut display)?;
    assert!(
        display
            == format!(
                "No accepted input:\n  {} [hidden]\n  {} [hidden]\n  {} [hidden]\n",
                rows[0].session.id, rows[1].session.id, rows[2].session.id
            )
            .as_bytes()
    );
    Ok(())
}

#[test]
fn acceptance_not_title_or_blocker_controls_the_section() -> Result<(), Failure> {
    let mut rows = [
        named(1, Some("A"), Some("renamed")),
        named(2, None, None),
        named(3, Some("A"), None),
    ];
    rows[1].session.input = Possible { upper: u64::MAX };
    rows[2].session.input = Accepted {
        lower: 0,
        upper: u64::MAX,
    };
    rows[2].session.blocked = Some((Blocker::Damaged, false));
    let mut out = Vec::new();
    invocation(&[], false)
        .picker(&Scope::All, Some("A"), &rows)?
        .show(&mut out)?;
    let [a, b, c] = rows.map(|r| r.session.id);
    let expected = format!(
        "Accepted input:\n  {c} [untitled] (the saved session is damaged)\n\
         Acceptance uncertain:\n  {b} [hidden]\n\
         No accepted input:\n  {a} \"renamed\"\n"
    );
    assert!(out == expected.as_bytes());
    Ok(())
}

#[test]
fn hidden_titles_do_not_affect_any_section_or_its_order() -> Result<(), Failure> {
    let cli = invocation(&[], false);
    let long = "x".repeat(1_048_576);
    for input in [
        Empty,
        Possible { upper: 1 },
        Accepted { lower: 1, upper: 1 },
    ] {
        let display = |title| -> Result<Vec<u8>, Failure> {
            let mut rows = [
                named(1, None, title),
                named(2, Some("A"), Some("local")),
                named(3, Some("B"), title),
            ];
            for row in &mut rows {
                row.session.input = input;
            }
            let mut out = Vec::new();
            cli.picker(&Scope::All, Some("A"), &rows)?.show(&mut out)?;
            Ok(out)
        };
        let absent = display(None)?;
        for title in ["", "a", "z", "line\nbreak", long.as_str()] {
            assert!(display(Some(title))? == absent);
        }
    }
    Ok(())
}

#[test]
fn incompatible_modes_and_ambiguous_identities_never_produce_a_picker() -> Result<(), Failure> {
    let local = named(1, Some("A"), None);
    for cli in [invocation(&["--direct"], false), invocation(&[], true)] {
        assert!(cli.picker(&Scope::All, None, &[local]).is_err());
    }
    let cli = invocation(&[], false);
    let mut invalid = named(2, None, None);
    invalid.session.input = Accepted { lower: 4, upper: 3 };
    for bad in [
        named(1, None, Some("private")),
        named(0, None, None),
        invalid,
    ] {
        assert!(cli.picker(&Scope::All, Some("A"), &[local, bad]).is_err());
    }
    let rows: Vec<_> = (1..=MAX_ITEMS + 1)
        .map(|i| named(i as u128, None, None))
        .collect();
    assert!(cli.picker(&Scope::All, None, &rows).is_err());
    cli.picker(&Scope::All, None, &rows[..MAX_ITEMS])?;
    Ok(())
}

#[test]
fn previews_quote_untrusted_text_and_mark_truncation_outside_the_quotes() -> Result<(), Failure> {
    let cli = invocation(&[], false);
    let full = "🔍".repeat(80);
    let long = format!("{full}suffix");
    let escaped = r"\u{1f50d}".repeat(80);
    for (title, expected) in [
        ("[hidden]", r#""[hidden]""#.to_string()),
        ("", r#""""#.to_string()),
        (
            " \n\t\"\\\u{1b}\r\u{202e}",
            r#"" \n\t\"\\\u{1b}\r\u{202e}""#.to_string(),
        ),
        (full.as_str(), format!("\"{escaped}\"")),
        (long.as_str(), format!("\"{escaped}\"...")),
    ] {
        let rows = [named(1, Some("A"), Some(title))];
        let mut shown = Vec::new();
        let mut revealed = Vec::new();
        cli.picker(&here("A"), Some("A"), &rows)?.show(&mut shown)?;
        let id = rows[0].session.id;
        cli.picker(&Scope::All, None, &rows)?
            .reveal(id, &mut revealed)?;
        assert!(revealed == format!("  {id} {expected}\n").as_bytes());
        assert!(shown.ends_with(&revealed));
    }
    Ok(())
}

#[test]
fn both_outputs_report_incomplete_writes_without_private_diagnostics() -> Result<(), Failure> {
    let rows = [named(1, None, Some("private"))];
    let picker = invocation(&[], false).picker(&Scope::All, None, &rows)?;
    for reveal in [false, true] {
        let display = |out: &mut Sink| {
            if reveal {
                picker.reveal(rows[0].session.id, out)
            } else {
                picker.show(out)
            }
        };
        let mut full = Sink::default();
        display(&mut full)?;
        assert_eq!(full.flushes, 1);
        for cut in 0..=full.bytes.len() {
            let mut sink = Sink {
                stop: Some(cut),
                fail_flush: cut == full.bytes.len(),
                ..Sink::default()
            };
            let err = display(&mut sink).expect_err("output failed");
            assert!(matches!(err, Failure::Output));
            assert!(!format!("{err:?} {err}").contains("private"));
            assert!(sink.bytes == full.bytes[..cut]);
        }
    }
    Ok(())
}

//! One hypothetical Server proposal at a time. No access to a real terminal.
use super::{Failure, Intent, Original};
use crate::saving::{
    Workspace,
    tests::{Sink, invocation, session_id},
};
use moly_client::protocol::store::discovery::MAX_WORKSPACE_BYTES;
use std::io;

const HERE: Workspace<'static> = Workspace {
    directory: "/repo/src",
    group: "/repo",
};
const THERE: Workspace<'static> = Workspace {
    directory: "/repo/tests",
    ..HERE
};

fn change<'a>(original: Original<'a>, proposed: Workspace<'a>) -> Intent<'a> {
    Intent::Continue {
        session: session_id(1),
        original,
        proposed,
    }
}

fn unexpected() -> io::Result<Option<bool>> {
    panic!("unexpected prompt")
}

#[test]
fn inspection_and_exact_matches_need_no_confirmation() -> Result<(), Failure> {
    let mut sink = Sink::default();
    let cli = invocation(&["--connect", "endpoint"], false);
    cli.check_location(Intent::Inspect, &mut sink, unexpected)?;
    cli.check_location(change(Original::Known(HERE), HERE), &mut sink, unexpected)?;
    assert!(sink.bytes.is_empty() && sink.flushes == 0);
    Ok(())
}

#[test]
fn compare_both_exact_server_locations_on_each_proposal() -> Result<(), Failure> {
    let cli = invocation(&[], false);
    for proposed in [
        THERE,
        Workspace {
            directory: "/repo/SRC",
            ..HERE
        },
        Workspace {
            directory: "/repo/src ",
            ..HERE
        },
        Workspace {
            group: "/repo/src",
            ..HERE
        },
        Workspace {
            directory: "/other/src",
            group: "/other",
        },
    ] {
        for (session, yes) in [(1, true), (1, false), (2, false)] {
            let mut sink = Sink::default();
            let id = session_id(session);
            let proposal = Intent::Continue {
                session: id,
                original: Original::Known(HERE),
                proposed,
            };
            let result = cli.check_location(proposal, &mut sink, || Ok(Some(yes)));
            if yes {
                result?;
            } else {
                assert!(matches!(result, Err(Failure::Unconfirmed)));
            }
            let expected = format!(
                "Session {id}: original Agent Server directory \"/repo/src\" (group \"/repo\").\n\
                 Proposed Agent Server directory \"{}\" (group \"{}\"). Confirm this location? [y/N]\n",
                proposed.directory, proposed.group,
            );
            assert!(sink.bytes == expected.as_bytes() && sink.flushes == 1);
        }
    }
    Ok(())
}

#[test]
fn unknown_original_directory_is_neither_a_match_nor_a_permanent_block() -> Result<(), Failure> {
    let cli = invocation(&[], false);
    for (group, label) in [
        (Some("/repo"), "\"/repo\""),
        (Some("/old"), "\"/old\""),
        (None, "unknown"),
    ] {
        let mut sink = Sink::default();
        cli.check_location(
            change(Original::UnknownDirectory { group }, HERE),
            &mut sink,
            || Ok(Some(true)),
        )?;
        let expected = format!(
            "Session {}: original Agent Server directory unknown (group {label}).\n\
             Proposed Agent Server directory \"/repo/src\" (group \"/repo\"). Confirm this location? [y/N]\n",
            session_id(1),
        );
        assert!(sink.bytes == expected.as_bytes() && sink.flushes == 1);
    }
    Ok(())
}

#[test]
fn missing_or_negative_answers_never_confirm_a_change() {
    let cli = invocation(&[], false);
    for original in [
        Original::Known(HERE),
        Original::UnknownDirectory {
            group: Some(HERE.group),
        },
        Original::UnknownDirectory { group: None },
    ] {
        for answer in [None, Some(false)] {
            let mut sink = Sink::default();
            let result = cli.check_location(change(original, THERE), &mut sink, || Ok(answer));
            assert!(matches!(result, Err(Failure::Unconfirmed)));
            assert_eq!(sink.flushes, 1);
        }
        let error = cli
            .check_location(change(original, THERE), &mut Vec::new(), || {
                Err(io::Error::other("private diagnostic"))
            })
            .expect_err("input failed");
        assert!(matches!(error, Failure::Input));
        assert!(!format!("{error:?} {error}").contains("private"));
    }
}

#[test]
fn incompatible_modes_and_invalid_facts_never_prompt() {
    let mut sink = Sink::default();
    for cli in [invocation(&["--direct"], false), invocation(&[], true)] {
        for intent in [Intent::Inspect, change(Original::Known(HERE), THERE)] {
            assert!(matches!(
                cli.check_location(intent, &mut sink, unexpected),
                Err(Failure::Mode)
            ));
        }
    }
    let cli = invocation(&[], false);
    let mut group = "β".repeat(MAX_WORKSPACE_BYTES / 2);
    group.push('x');
    for invalid in [
        Workspace {
            directory: "",
            ..HERE
        },
        Workspace {
            directory: "/a\0b",
            ..HERE
        },
        Workspace { group: "", ..HERE },
        Workspace {
            group: &group,
            ..HERE
        },
    ] {
        for (original, proposed) in [(HERE, invalid), (invalid, HERE), (invalid, invalid)] {
            assert!(matches!(
                cli.check_location(
                    change(Original::Known(original), proposed),
                    &mut sink,
                    unexpected
                ),
                Err(Failure::Invalid)
            ));
        }
    }
    for intent in [
        Intent::Continue {
            session: session_id(0),
            original: Original::Known(HERE),
            proposed: HERE,
        },
        change(Original::UnknownDirectory { group: Some("") }, THERE),
        change(
            Original::UnknownDirectory {
                group: Some(&group),
            },
            THERE,
        ),
    ] {
        assert!(matches!(
            cli.check_location(intent, &mut sink, unexpected),
            Err(Failure::Invalid)
        ));
    }
    assert!(sink.bytes.is_empty() && sink.flushes == 0);
}

#[test]
fn show_the_whole_change_as_quoted_data_before_reading_an_answer() -> Result<(), Failure> {
    let cli = invocation(&[], false);
    let group = "β".repeat(MAX_WORKSPACE_BYTES / 2);
    let exact = Workspace {
        group: &group,
        ..HERE
    };
    cli.check_location(
        change(Original::Known(exact), exact),
        &mut Vec::new(),
        unexpected,
    )?;

    let old = Workspace {
        directory: "/a\n\"",
        group: "/b\u{1b}",
    };
    let new = Workspace {
        directory: "/c\\\r",
        group: "/d\u{202e}",
    };
    let proposal = || change(Original::Known(old), new);
    let mut full = Vec::new();
    cli.check_location(proposal(), &mut full, || Ok(Some(true)))?;
    let expected = format!(
        r#"Session {}: original Agent Server directory "/a\n\"" (group "/b\u{{1b}}").
Proposed Agent Server directory "/c\\\r" (group "/d\u{{202e}}"). Confirm this location? [y/N]
"#,
        session_id(1),
    );
    assert!(full == expected.as_bytes());
    for cut in 0..=full.len() {
        let mut sink = Sink {
            stop: Some(cut),
            fail_flush: cut == full.len(),
            ..Sink::default()
        };
        let error = cli
            .check_location(proposal(), &mut sink, unexpected)
            .expect_err("incomplete");
        assert!(matches!(error, Failure::Output));
        assert!(!format!("{error:?} {error}").contains("private"));
        assert!(sink.bytes == full[..cut]);
    }
    Ok(())
}

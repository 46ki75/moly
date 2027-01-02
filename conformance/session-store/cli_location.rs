//! Synthetic Server proposals and UI interactions. No terminal or execution.
use super::{Intent, Original};
use crate::saving::{
    Invocation, Workspace,
    deletion::Target,
    review::{Check, Decision, Failure, Prompt, Review},
    tests::{Sink, invocation, session_id},
};
use moly_client::protocol::store::{Revision, discovery::MAX_WORKSPACE_BYTES};
use std::{io, ptr};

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

fn ask<'a>(
    review: &mut Review,
    cli: &Invocation,
    proposal: &'a Intent<'a>,
    out: &mut Sink,
) -> Result<Prompt<'a, Intent<'a>>, Failure> {
    let flushes = out.flushes;
    let Check::Ask(prompt) = review.check_location(cli, proposal, out)? else {
        panic!("missing workspace prompt")
    };
    assert_eq!(out.flushes, flushes + 1);
    Ok(prompt)
}

fn stale<T>(review: &mut Review, prompt: Prompt<'_, T>) {
    assert!(matches!(
        review.finish(prompt, Ok(Some(Decision::Confirm))),
        Err(Failure::Stale)
    ));
}

#[test]
fn a_delayed_yes_cannot_survive_a_redraw() -> Result<(), Failure> {
    let cli = invocation(&[], false);
    let proposal = change(Original::Known(HERE), THERE);
    let mut review = Review::default();
    let mut out = Sink::default();
    let mut next = Sink::default();
    let old = ask(&mut review, &cli, &proposal, &mut out)?;
    let current = ask(&mut review, &cli, &proposal, &mut next)?;
    assert!(out.bytes == next.bytes);
    assert!(matches!(
        review.finish(current, Ok(Some(Decision::Decline))),
        Err(Failure::Unconfirmed)
    ));
    stale(&mut review, old);
    Ok(())
}

#[test]
fn stale_and_foreign_answers_leave_the_new_location_prompt_intact() -> Result<(), Failure> {
    let cli = invocation(&[], false);
    let first = change(Original::Known(HERE), THERE);
    let replacement = change(Original::UnknownDirectory { group: None }, HERE);
    let mut review = Review::default();
    let mut other = Review::default();
    let mut out = Sink::default();
    for answer in [
        Ok(Some(Decision::Confirm)),
        Ok(Some(Decision::Decline)),
        Ok(None),
        Err(io::Error::other("private diagnostic")),
    ] {
        let old = ask(&mut review, &cli, &first, &mut out)?;
        let redraw = ask(&mut review, &cli, &replacement, &mut out)?;
        let foreign = ask(&mut other, &cli, &replacement, &mut out)?;
        let current = ask(&mut review, &cli, &replacement, &mut out)?;
        assert!(matches!(review.finish(old, answer), Err(Failure::Stale)));
        stale(&mut review, redraw);
        stale(&mut review, foreign);
        let confirmed = review.finish(current, Ok(Some(Decision::Confirm)))?;
        assert!(ptr::eq(confirmed, &replacement));
        assert!(!review.is_pending());
    }
    Ok(())
}

#[test]
fn switching_between_location_and_deletion_withdraws_the_previous_prompt() -> Result<(), Failure> {
    let cli = invocation(&[], false);
    let proposal = change(Original::Known(HERE), THERE);
    let target = Target {
        session: session_id(1),
        revision: Revision(0),
        destination: "local",
    };
    let mut review = Review::default();
    let mut out = Sink::default();
    let old = ask(&mut review, &cli, &proposal, &mut out)?;
    let deletion = review.show_deletion(&cli, &target, &mut out)?;
    stale(&mut review, old);
    let current = ask(&mut review, &cli, &proposal, &mut out)?;
    stale(&mut review, deletion);
    let confirmed = review.finish(current, Ok(Some(Decision::Confirm)))?;
    assert!(ptr::eq(confirmed, &proposal));
    Ok(())
}

#[test]
fn inspection_and_exact_matches_need_no_confirmation() -> Result<(), Failure> {
    let mut sink = Sink::default();
    let cli = invocation(&["--connect", "endpoint"], false);
    let mut review = Review::default();
    let proposal = change(Original::Known(HERE), THERE);
    for intent in [Intent::Inspect, change(Original::Known(HERE), HERE)] {
        let old = ask(&mut review, &cli, &proposal, &mut Sink::default())?;
        assert!(matches!(
            review.check_location(&cli, &intent, &mut sink)?,
            Check::NoPrompt
        ));
        stale(&mut review, old);
    }
    assert!(sink.bytes.is_empty() && sink.flushes == 0);
    Ok(())
}

#[test]
fn compare_both_exact_server_locations_on_each_proposal() -> Result<(), Failure> {
    let cli = invocation(&[], false);
    let mut review = Review::default();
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
            let prompt = ask(&mut review, &cli, &proposal, &mut sink)?;
            if yes {
                let confirmed = review.finish(prompt, Ok(Some(Decision::Confirm)))?;
                assert!(ptr::eq(confirmed, &proposal));
            } else {
                assert!(matches!(
                    review.finish(prompt, Ok(Some(Decision::Decline))),
                    Err(Failure::Unconfirmed)
                ));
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
        let mut review = Review::default();
        let proposal = change(Original::UnknownDirectory { group }, HERE);
        let prompt = ask(&mut review, &cli, &proposal, &mut sink)?;
        let confirmed = review.finish(prompt, Ok(Some(Decision::Confirm)))?;
        assert!(ptr::eq(confirmed, &proposal));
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
fn missing_or_negative_answers_never_confirm_a_change() -> Result<(), Failure> {
    let mut review = Review::default();
    let cli = invocation(&[], false);
    for original in [
        Original::Known(HERE),
        Original::UnknownDirectory {
            group: Some(HERE.group),
        },
        Original::UnknownDirectory { group: None },
    ] {
        let proposal = change(original, THERE);
        for answer in [None, Some(Decision::Decline)] {
            let prompt = ask(&mut review, &cli, &proposal, &mut Sink::default())?;
            assert!(matches!(
                review.finish(prompt, Ok(answer)),
                Err(Failure::Unconfirmed)
            ));
            assert!(!review.is_pending());
        }
        let prompt = ask(&mut review, &cli, &proposal, &mut Sink::default())?;
        let Err(error) = review.finish(prompt, Err(io::Error::other("private diagnostic"))) else {
            panic!("confirmed on input failure")
        };
        assert!(!review.is_pending());
        assert!(matches!(error, Failure::Input));
        assert!(!format!("{error:?} {error}").contains("private"));
    }
    Ok(())
}

#[test]
fn incompatible_modes_and_invalid_facts_never_prompt() -> Result<(), Failure> {
    let mut sink = Sink::default();
    let cli = invocation(&[], false);
    let mut review = Review::default();
    let proposal = change(Original::Known(HERE), THERE);
    for mode in [invocation(&["--direct"], false), invocation(&[], true)] {
        for intent in [Intent::Inspect, change(Original::Known(HERE), THERE)] {
            let old = ask(&mut review, &cli, &proposal, &mut Sink::default())?;
            assert!(matches!(
                review.check_location(&mode, &intent, &mut sink),
                Err(Failure::Mode)
            ));
            stale(&mut review, old);
        }
    }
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
                review.check_location(
                    &cli,
                    &change(Original::Known(original), proposed),
                    &mut sink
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
        let old = ask(&mut review, &cli, &proposal, &mut Sink::default())?;
        assert!(matches!(
            review.check_location(&cli, &intent, &mut sink),
            Err(Failure::Invalid)
        ));
        stale(&mut review, old);
    }
    assert!(sink.bytes.is_empty() && sink.flushes == 0);
    Ok(())
}

fn escaped_change() -> Intent<'static> {
    let old = Workspace {
        directory: "/a\n\"",
        group: "/b\u{1b}",
    };
    let new = Workspace {
        directory: "/c\\\r",
        group: "/d\u{202e}",
    };
    change(Original::Known(old), new)
}

#[test]
fn show_the_whole_change_as_quoted_data_before_reading_an_answer() -> Result<(), Failure> {
    let cli = invocation(&[], false);
    let group = "β".repeat(MAX_WORKSPACE_BYTES / 2);
    let exact = Workspace {
        group: &group,
        ..HERE
    };
    let mut review = Review::default();
    assert!(matches!(
        review.check_location(
            &cli,
            &change(Original::Known(exact), exact),
            &mut Vec::new()
        )?,
        Check::NoPrompt
    ));

    let proposal = escaped_change();
    let mut full = Sink::default();
    let prompt = ask(&mut review, &cli, &proposal, &mut full)?;
    let expected = format!(
        r#"Session {}: original Agent Server directory "/a\n\"" (group "/b\u{{1b}}").
Proposed Agent Server directory "/c\\\r" (group "/d\u{{202e}}"). Confirm this location? [y/N]
"#,
        session_id(1),
    );
    assert!(full.bytes == expected.as_bytes());
    review.finish(prompt, Ok(Some(Decision::Confirm)))?;
    Ok(())
}

#[test]
fn a_failed_replacement_also_withdraws_the_location_prompt() -> Result<(), Failure> {
    let cli = invocation(&[], false);
    let proposal = change(Original::Known(HERE), THERE);
    let replacement = escaped_change();
    let mut review = Review::default();
    let mut full = Sink::default();
    let _ = ask(&mut review, &cli, &replacement, &mut full)?;
    for cut in 0..=full.bytes.len() {
        let old = ask(&mut review, &cli, &proposal, &mut Sink::default())?;
        let mut sink = Sink {
            stop: Some(cut),
            fail_flush: cut == full.bytes.len(),
            ..Sink::default()
        };
        let Err(error) = review.check_location(&cli, &replacement, &mut sink) else {
            panic!("incomplete workspace prompt")
        };
        assert!(matches!(error, Failure::Output));
        assert!(!format!("{error:?} {error}").contains("private"));
        assert!(sink.bytes == full.bytes[..cut] && !review.is_pending());
        stale(&mut review, old);
    }
    Ok(())
}

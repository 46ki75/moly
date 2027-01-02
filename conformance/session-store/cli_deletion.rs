//! Synthetic UI interactions only. No terminal, Store or deletion operation.
use super::Target;
use crate::saving::{
    review::{Decision, Failure, Review},
    tests::{Sink, invocation, session_id},
};
use moly_client::protocol::store::Revision;
use std::{io, ptr};

fn target(id: u128, revision: u64, destination: &str) -> Target<'_> {
    Target {
        session: session_id(id),
        revision: Revision(revision),
        destination,
    }
}

#[test]
fn identify_only_the_reviewed_session_and_warn_about_forks() -> Result<(), Failure> {
    let cli = invocation(&["--connect", "endpoint"], false);
    for (id, revision) in [(1, 0), (2, u64::MAX)] {
        let selected = target(id, revision, "one\n\"\\\r\u{1b}β\u{202e} ");
        let mut review = Review::default();
        let mut out = Sink::default();
        let prompt = review.show_deletion(&cli, &selected, &mut out)?;
        let expected = format!(
            r#"Saved session {} (revision {revision}) in "one\n\"\\\r\u{{1b}}\u{{3b2}}\u{{202e}} ".
Copies of shared history may remain in forks.
Delete only this session? [y/N]
"#,
            session_id(id),
        );
        assert!(out.bytes == expected.as_bytes() && out.flushes == 1);
        let confirmed = review.finish(prompt, Ok(Some(Decision::Confirm)))?;
        assert!(ptr::eq(confirmed, &selected));
        assert!(!review.is_pending());
    }
    Ok(())
}

#[test]
fn delayed_answers_cannot_follow_a_redraw_or_redirect_to_another_target() -> Result<(), Failure> {
    let cli = invocation(&[], false);
    let first = target(1, 2, "local");
    for replacement in [
        &target(2, 2, "local"),
        &target(1, 2, "other"),
        &target(1, 3, "local"),
        // Different observations can have identical display facts.
        &target(1, 2, "local"),
        &first,
    ] {
        let mut review = Review::default();
        let mut out = Sink::default();
        let old = review.show_deletion(&cli, &first, &mut out)?;
        let current = review.show_deletion(&cli, replacement, &mut out)?;
        assert!(matches!(
            review.finish(old, Ok(Some(Decision::Confirm))),
            Err(Failure::Stale)
        ));
        let confirmed = review.finish(current, Ok(Some(Decision::Confirm)))?;
        assert!(ptr::eq(confirmed, replacement));
        assert_eq!(out.flushes, 2);
    }
    Ok(())
}

#[test]
fn withdrawal_and_return_to_the_same_target_never_revive_a_prompt() -> Result<(), Failure> {
    let cli = invocation(&[], false);
    let a = target(1, 0, "local");
    let b = target(2, 0, "local");
    let mut review = Review::default();
    let mut out = Vec::new();
    let old = review.show_deletion(&cli, &a, &mut out)?;
    review.withdraw();
    assert!(matches!(
        review.finish(old, Ok(Some(Decision::Confirm))),
        Err(Failure::Stale)
    ));

    let old = review.show_deletion(&cli, &a, &mut out)?;
    let other = review.show_deletion(&cli, &b, &mut out)?;
    let current = review.show_deletion(&cli, &a, &mut out)?;
    for stale in [other, old] {
        assert!(matches!(
            review.finish(stale, Ok(Some(Decision::Confirm))),
            Err(Failure::Stale)
        ));
    }
    assert!(matches!(
        review.finish(current, Ok(Some(Decision::Decline))),
        Err(Failure::Unconfirmed)
    ));
    Ok(())
}

#[test]
fn otherwise_identical_reviews_cannot_exchange_answers() -> Result<(), Failure> {
    let cli = invocation(&[], false);
    let selected = target(1, 2, "same");
    let mut left = Review::default();
    let mut right = Review::default();
    let mut out = Vec::new();
    let own = right.show_deletion(&cli, &selected, &mut out)?;
    for answer in [
        Ok(Some(Decision::Confirm)),
        Ok(Some(Decision::Decline)),
        Ok(None),
        Err(io::Error::other("private diagnostic")),
    ] {
        let foreign = left.show_deletion(&cli, &selected, &mut out)?;
        assert!(matches!(right.finish(foreign, answer), Err(Failure::Stale)));
    }
    let confirmed = right.finish(own, Ok(Some(Decision::Confirm)))?;
    assert!(ptr::eq(confirmed, &selected));
    Ok(())
}

#[test]
fn only_an_explicit_affirmative_answer_confirms_deletion() -> Result<(), Failure> {
    let cli = invocation(&[], false);
    let selected = target(1, 0, "local");
    let mut review = Review::default();
    for answer in [None, Some(Decision::Decline)] {
        let prompt = review.show_deletion(&cli, &selected, &mut Vec::new())?;
        assert!(matches!(
            review.finish(prompt, Ok(answer)),
            Err(Failure::Unconfirmed)
        ));
        assert!(!review.is_pending());
    }
    let prompt = review.show_deletion(&cli, &selected, &mut Vec::new())?;
    let Err(error) = review.finish(prompt, Err(io::Error::other("private diagnostic"))) else {
        panic!("confirmed on input failure")
    };
    assert!(matches!(error, Failure::Input));
    assert!(!format!("{error:?} {error}").contains("private"));
    assert!(!review.is_pending());
    Ok(())
}

#[test]
fn invalid_replacements_retire_the_old_prompt_without_output() -> Result<(), Failure> {
    let cli = invocation(&[], false);
    let selected = target(1, 0, "local");
    let mut review = Review::default();
    let mut out = Sink::default();
    for mode in [invocation(&["--direct"], false), invocation(&[], true)] {
        let old = review.show_deletion(&cli, &selected, &mut Vec::new())?;
        assert!(matches!(
            review.show_deletion(&mode, &selected, &mut out),
            Err(Failure::Mode)
        ));
        assert!(matches!(
            review.finish(old, Ok(Some(Decision::Confirm))),
            Err(Failure::Stale)
        ));
    }
    for invalid in &[target(0, 1, "local"), target(1, 1, ""), target(1, 1, " \t")] {
        let old = review.show_deletion(&cli, &selected, &mut Vec::new())?;
        assert!(matches!(
            review.show_deletion(&cli, invalid, &mut out),
            Err(Failure::Invalid)
        ));
        assert!(matches!(
            review.finish(old, Ok(Some(Decision::Confirm))),
            Err(Failure::Stale)
        ));
    }
    assert!(out.bytes.is_empty() && out.flushes == 0);
    Ok(())
}

#[test]
fn incomplete_redraw_leaves_neither_prompt_pending() -> Result<(), Failure> {
    let cli = invocation(&[], false);
    let selected = target(1, 2, "private destination");
    let replacement = target(2, 3, "private destination");
    let mut review = Review::default();
    let mut full = Vec::new();
    let _ = review.show_deletion(&cli, &replacement, &mut full)?;
    for cut in 0..=full.len() {
        let old = review.show_deletion(&cli, &selected, &mut Vec::new())?;
        let mut out = Sink {
            stop: Some(cut),
            fail_flush: cut == full.len(),
            ..Sink::default()
        };
        let Err(error) = review.show_deletion(&cli, &replacement, &mut out) else {
            panic!("incomplete prompt")
        };
        assert!(matches!(error, Failure::Output));
        assert!(!format!("{error:?} {error}").contains("private"));
        assert!(out.bytes == full[..cut] && !review.is_pending());
        assert!(matches!(
            review.finish(old, Ok(Some(Decision::Confirm))),
            Err(Failure::Stale)
        ));
    }
    Ok(())
}

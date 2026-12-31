//! Synthetic acceptance evidence at one observation, not discovery v1 pages.
use super::{
    Blocker, Choice, Observation, Reason,
    Recency::{self, Accepted, Empty, Possible},
    Session,
};
use crate::saving::tests::invocation;
use moly_client::protocol::{
    SessionId,
    store::discovery::{MAX_WORKSPACE_BYTES, Scope},
};

const HERE: &str = "worktree";

fn row(id: u128, input: Recency) -> Session {
    Session {
        id: SessionId(format!("{id:032x}").parse().expect("fixture UUID")),
        input,
        blocked: None,
    }
}

fn snapshot<'a>(workspace: &str, sessions: &'a [Session]) -> Observation<'a> {
    Observation::Complete {
        scope: Scope::Workspace {
            workspace: workspace.into(),
        },
        sessions,
    }
}

fn choose(rows: &[Session], interactive: bool) -> Choice {
    invocation(&[], false).latest(
        interactive,
        || Some(HERE),
        |key| {
            assert_eq!(key, HERE);
            snapshot(key, rows)
        },
    )
}

fn fallback(rows: &[Session], reason: Reason) {
    assert_eq!(choose(rows, true), Choice::WorkspacePicker(reason));
    assert_eq!(choose(rows, false), Choice::Error(reason));
    assert!(!reason.to_string().is_empty());
}

#[test]
fn incompatible_modes_and_unresolved_workspaces_never_query() {
    for cli in [
        invocation(&["--direct"], false),
        invocation(&["--direct"], true),
        invocation(&["--connect", "endpoint"], true),
    ] {
        assert_eq!(
            cli.latest(true, || panic!("scope"), |_| panic!("query")),
            Choice::Error(Reason::Mode)
        );
    }
    let cli = invocation(&[], false);
    let limit = "é".repeat(MAX_WORKSPACE_BYTES / 2);
    let too_long = format!("{limit}x");
    for bad in [None, Some(""), Some(too_long.as_str())] {
        assert_eq!(
            cli.latest(true, || bad, |_| panic!("query")),
            Choice::Error(Reason::Workspace)
        );
    }
    assert_eq!(
        cli.latest(
            true,
            || Some(&limit),
            |key| {
                assert_eq!(key, limit);
                snapshot(key, &[])
            }
        ),
        Choice::WorkspacePicker(Reason::Empty)
    );
}

#[test]
fn only_a_complete_current_workspace_can_supply_a_winner() {
    let cli = invocation(&["--discover"], false);
    let rows = [row(1, Accepted { lower: 1, upper: 1 })];
    for observation in [
        Observation::Incomplete,
        Observation::Complete {
            scope: Scope::All,
            sessions: &rows,
        },
        snapshot("Worktree", &rows),
        snapshot("worktree ", &rows),
    ] {
        let result = cli.latest(true, || Some(HERE), |_| observation);
        assert_eq!(result, Choice::WorkspacePicker(Reason::Incomplete));
    }
    assert_eq!(
        cli.latest(false, || Some(HERE), |_| Observation::Incomplete),
        Choice::Error(Reason::Incomplete)
    );
}

#[test]
fn inconsistent_rows_never_establish_a_winner() {
    let valid = row(1, Accepted { lower: 5, upper: 6 });
    for invalid in [
        row(1, Empty),
        row(0, Empty),
        row(2, Accepted { lower: 2, upper: 1 }),
    ] {
        fallback(&[valid, invalid], Reason::Invalid);
        fallback(&[invalid, valid], Reason::Invalid);
    }
}

#[test]
fn no_accepted_input_differs_from_a_missing_receipt() {
    fallback(&[], Reason::Empty);
    fallback(&[row(1, Empty), row(2, Empty)], Reason::Empty);
    fallback(
        &[row(1, Empty), row(2, Possible { upper: 0 })],
        Reason::Uncertain,
    );
    // A single definitely nonempty session needs no relative ordering.
    let only = row(
        2,
        Accepted {
            lower: 0,
            upper: u64::MAX,
        },
    );
    assert_eq!(
        choose(&[row(1, Empty), only], false),
        Choice::Selected(only.id)
    );
}

#[test]
fn a_possible_later_acceptance_matters_only_if_it_can_change_the_session() {
    // The first session definitely accepted at 7 and might have accepted again.
    let first = row(
        1,
        Accepted {
            lower: 7,
            upper: u64::MAX,
        },
    );
    let older = row(2, Possible { upper: 6 });
    let newer = row(3, Accepted { lower: 8, upper: 9 });
    assert_eq!(choose(&[older, first], true), Choice::Selected(first.id));
    fallback(&[first, row(2, Possible { upper: 7 })], Reason::Uncertain);
    fallback(&[first, newer], Reason::Uncertain);
    fallback(
        &[row(1, Accepted { lower: 7, upper: 8 }), newer],
        Reason::Uncertain,
    );
    fallback(
        &[
            row(1, Accepted { lower: 9, upper: 9 }),
            row(2, Accepted { lower: 9, upper: 9 }),
        ],
        Reason::Tie,
    );
}

#[test]
fn a_known_blocker_never_promotes_an_older_session() {
    let older = row(
        1,
        Accepted {
            lower: 1,
            upper: u64::MAX - 1,
        },
    );
    let mut last = row(
        2,
        Accepted {
            lower: u64::MAX,
            upper: u64::MAX,
        },
    );
    for reason in [
        Blocker::HeldElsewhere,
        Blocker::Damaged,
        Blocker::UnknownAvailability,
    ] {
        assert!(!reason.to_string().is_empty());
        for inspect in [true, false] {
            last.blocked = Some((reason, inspect));
            for interactive in [true, false] {
                assert_eq!(
                    choose(&[last, older], interactive),
                    Choice::Blocked {
                        session: last.id,
                        reason,
                        inspect
                    }
                );
            }
            let other = row(3, last.input);
            fallback(&[last, other], Reason::Tie);
            let mut blocked_older = older;
            blocked_older.blocked = last.blocked;
            assert_eq!(
                choose(&[blocked_older, other], true),
                Choice::Selected(other.id)
            );
        }
    }
}

// Enumerate every concrete ranking permitted by a small evidence set. A tie,
// no input or different winners in different rankings precludes selection.
fn rankings(input: Recency) -> Vec<Option<u64>> {
    match input {
        Empty => vec![None],
        Possible { upper } => std::iter::once(None).chain((0..=upper).map(Some)).collect(),
        Accepted { lower, upper } => (lower..=upper).map(Some).collect(),
    }
}

#[test]
fn selects_exactly_the_unanimous_unique_winners_of_small_rankings() {
    let mut states = vec![Empty];
    for upper in 0..=2 {
        states.push(Possible { upper });
        for lower in 0..=upper {
            states.push(Accepted { lower, upper });
        }
    }
    for &a in &states {
        for &b in &states {
            for &c in &states {
                let rows = [row(1, a), row(2, b), row(3, c)];
                let mut possible = [true; 3];
                let mut always_empty = true;
                let mut always_tied = true;
                for x in rankings(a) {
                    for y in rankings(b) {
                        for z in rankings(c) {
                            let order = [x, y, z];
                            let top = x.max(y).max(z);
                            always_empty &= top.is_none();
                            always_tied &=
                                top.is_some() && order.iter().filter(|&&t| t == top).count() > 1;
                            for i in 0..3 {
                                possible[i] &= order[i].is_some()
                                    && (0..3).all(|j| i == j || order[i] > order[j]);
                            }
                        }
                    }
                }
                if let Some(i) = possible.iter().position(|&wins| wins) {
                    for interactive in [true, false] {
                        assert_eq!(choose(&rows, interactive), Choice::Selected(rows[i].id));
                    }
                } else if always_empty {
                    fallback(&rows, Reason::Empty);
                } else if always_tied {
                    fallback(&rows, Reason::Tie);
                } else {
                    fallback(&rows, Reason::Uncertain);
                }
            }
        }
    }
}

//! Offline decisions on synthetic evidence, not a source of acceptance order.
use super::super::projection::{assert_projection, entry, entry_mut, fixture};
use super::{
    Acceptance::{self, Confirmed, Possible},
    Failure,
    Observation::{Incomplete, NoRename, Renamed},
    Preview, preview,
};
use moly_protocol::{
    SessionId,
    history::{
        ForkOrigin,
        v2::{ConversationHistory, Disposition, EntryData, HistoryEntry},
    },
};

fn at(rank: u64) -> Acceptance {
    Confirmed {
        earliest: rank,
        latest: rank,
    }
}

fn unnamed(last: u64) -> ConversationHistory {
    let mut h = fixture(last, None);
    h.header.name = None;
    h
}

// A writer can lose ownership with its successful start receipt still
// waiting. Another writer can close the interruption before consumption.
fn interrupted() -> ConversationHistory {
    let mut h = unnamed(26);
    h.entries
        .retain(|e| matches!(e.sequence, 1 | 10 | 11 | 15 | 21 | 26));
    for (start, close) in [(1, 10), (11, 15), (21, 26)] {
        let run_id = entry(&h, start).id;
        let end = entry_mut(&mut h, close);
        end.parent_id = Some(run_id);
        end.data = EntryData::End {
            run_id,
            disposition: Disposition::Interrupted,
        };
    }
    h
}

fn automatic(view: Preview<'_>, start: &HistoryEntry, expected: &str) {
    let Preview::Automatic { source, text } = view else {
        panic!("missing automatic title");
    };
    assert_eq!(source, start.id);
    assert!(text == expected, "unexpected title");
}

#[test]
fn first_acceptance_can_be_on_an_unselected_branch() -> Result<(), Failure> {
    let mut h = interrupted();
    h.entries.reverse();
    for head in [None, Some(10), Some(15), Some(26)] {
        h.selection.head = head.map(|n| entry(&h, n).id);
        let [a, b, c] = [1, 11, 21].map(|n| entry(&h, n));
        let starts = [a, b, c];
        let titles = ["Synthetic ☃", "Synthetic failure", "Synthetic interruption"];
        for first in 0..3 {
            for second in (0..3).filter(|i| *i != first) {
                let mut ranks = [at(u64::MAX); 3];
                ranks[first] = at(0);
                ranks[second] = at(1);
                let mut facts = [(a, ranks[0]), (c, ranks[2]), (b, ranks[1])];
                for _ in 0..3 {
                    automatic(preview(&h, NoRename(&facts))?, starts[first], titles[first]);
                    facts.rotate_left(1);
                }
            }
        }
    }
    Ok(())
}

#[test]
fn ambiguous_first_input_is_not_an_empty_session() -> Result<(), Failure> {
    let h = interrupted();
    let [a, b, c] = [1, 11, 21].map(|n| entry(&h, n));
    let known = Confirmed {
        earliest: 2,
        latest: 4,
    };
    for rival in [
        Possible { earliest: 0 },
        Possible { earliest: 4 },
        Confirmed {
            earliest: 3,
            latest: 5,
        },
        at(4),
        known,
    ] {
        let facts = [(a, known), (b, rival), (c, at(6))];
        assert!(matches!(preview(&h, NoRename(&facts))?, Preview::Uncertain));
    }
    let tied = [(a, at(0)), (b, at(0)), (c, at(1))];
    assert!(matches!(preview(&h, NoRename(&tied))?, Preview::Uncertain));
    let facts = [(c, Possible { earliest: 5 }), (b, at(6)), (a, known)];
    automatic(preview(&h, NoRename(&facts))?, a, "Synthetic ☃");
    let h = unnamed(1);
    let a = entry(&h, 1);
    let possible = [(a, Possible { earliest: u64::MAX })];
    assert!(matches!(
        preview(&h, NoRename(&possible))?,
        Preview::Uncertain
    ));
    let certain = [(
        a,
        Confirmed {
            earliest: 0,
            latest: u64::MAX,
        },
    )];
    automatic(preview(&h, NoRename(&certain))?, a, "Synthetic ☃");
    assert!(matches!(
        preview(&unnamed(0), NoRename(&[]))?,
        Preview::Empty
    ));
    Ok(())
}

#[test]
fn require_every_start_once_from_the_same_view() {
    let h = unnamed(26);
    let other = h.clone();
    let [a, b, c] = [1, 11, 21].map(|n| entry(&h, n));
    for facts in [
        &[(a, at(0)), (b, at(1))][..],
        &[(a, at(0)), (b, at(1)), (c, at(2)), (a, at(3))],
        &[(a, at(0)), (b, at(1)), (b, at(2))],
        &[(a, at(0)), (b, at(1)), (entry(&other, 21), at(2))],
        &[
            (a, at(0)),
            (b, at(1)),
            (
                c,
                Confirmed {
                    earliest: 3,
                    latest: 2,
                },
            ),
        ],
    ] {
        assert_eq!(preview(&h, NoRename(facts)).err(), Some(Failure::Evidence));
    }
    for non_start in [2, 3, 4, 5, 8, 10, 16] {
        let facts = [(entry(&h, non_start), at(0)), (b, at(1)), (c, at(2))];
        assert_eq!(preview(&h, NoRename(&facts)).err(), Some(Failure::Evidence));
    }
}

#[test]
fn invalid_siblings_and_copied_fork_inputs_cannot_supply_titles() {
    let mut h = unnamed(26);
    entry_mut(&mut h, 24).parent_id = None;
    let facts = [
        (entry(&h, 1), at(0)),
        (entry(&h, 11), at(1)),
        (entry(&h, 21), at(2)),
    ];
    assert!(matches!(
        preview(&h, NoRename(&facts)),
        Err(Failure::History(_))
    ));
    let mut h = unnamed(10);
    h.header.forked_from = Some(ForkOrigin {
        session_id: SessionId::new(),
        entry_id: Some(entry(&h, 10).id),
    });
    assert_eq!(
        preview(&h, NoRename(&[(entry(&h, 1), at(0))])).err(),
        Some(Failure::Fork)
    );
}

#[test]
fn rename_wins_before_or_after_a_default_without_changing_history() -> Result<(), Failure> {
    let mut h = unnamed(10);
    h.selection.head = Some(entry(&h, 10).id);
    let manual = " untrimmed\tname\n".repeat(100);
    let renamed = |h: &ConversationHistory| -> Result<(), Failure> {
        assert!(matches!(preview(h, Renamed(&manual))?, Preview::Existing(s) if s == manual));
        Ok(())
    };
    renamed(&unnamed(0))?;
    let before = h.to_jsonl()?;
    let start = entry(&h, 1);
    automatic(
        preview(&h, NoRename(&[(start, at(1))]))?,
        start,
        "Synthetic ☃",
    );
    renamed(&h)?;
    assert!(matches!(preview(&h, Incomplete)?, Preview::Uncertain));
    assert!(h.to_jsonl()? == before);
    h.header.name = Some("initial".into());
    let facts = [(entry(&h, 1), at(1))];
    assert!(matches!(
        preview(&h, NoRename(&facts))?,
        Preview::Existing("initial")
    ));
    assert!(matches!(preview(&h, Incomplete)?, Preview::Uncertain));
    renamed(&h)?;
    assert_projection(&h, &[1, 2, 5, 7, 8, 9], &["call-a", "call-b"]);
    Ok(())
}

#[test]
fn defaults_are_short_plain_text_from_the_first_line_only() -> Result<(), Failure> {
    let mut h = unnamed(10);
    let mut check = |input: &str, expected: &str| -> Result<(), Failure> {
        entry_mut(&mut h, 1).data = EntryData::Start { text: input.into() };
        let a = entry(&h, 1);
        automatic(preview(&h, NoRename(&[(a, at(0))]))?, a, expected);
        Ok(())
    };
    for end in [
        "\r\n", "\n", "\r", "\x0b", "\x0c", "\u{85}", "\u{2028}", "\u{2029}",
    ] {
        check(&format!("\tA\tB{end}later"), "A B")?;
        check(&format!(" {end}later"), "[blank first line]")?;
    }
    check("\0\u{2002}\x7f", "[blank first line]")?;
    check(" \"a\\b\"\0x\x1by ", "\"a\\b\" x y")?;
    check("a\u{a0}\u{2009}\t🦀e\u{301}", "a   🦀e\u{301}")?;
    check(&"🦀".repeat(80), &"🦀".repeat(80))?;
    check(&"🦀".repeat(81), &format!("{}…", "🦀".repeat(79)))?;
    check(&"🦀".repeat(16_384), &format!("{}…", "🦀".repeat(79)))?;
    check(&" ".repeat(65_536), "[blank first line]")?;
    Ok(())
}

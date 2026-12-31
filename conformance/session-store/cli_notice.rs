//! Synthetic display facts and memory-only output. No terminal or Store access.
use super::{Destination, Failure, Locations, Notice, Workspace};
use crate::saving::{Plan, Preference, tests::invocation};
use std::io::{self, Write};

const HERE: Workspace<'static> = Workspace {
    directory: "/repo/src",
    group: "/repo",
};

fn same() -> Option<Locations<'static>> {
    Some(Locations {
        client: HERE,
        server: HERE,
    })
}

fn local(_: &()) -> Option<Destination> {
    Some(Destination::Jsonl("/private/data".into()))
}

fn persistent() -> Plan<()> {
    invocation(&[], false)
        .fresh(
            false,
            || Ok(Preference::Configured(())),
            |_| panic!("unexpected default"),
        )
        .expect("configured")
}

#[test]
fn direct_and_volatile_plans_need_no_disclosure() -> Result<(), Failure> {
    let mut sink = Sink::default();
    let mut notice = Notice::default();
    for plan in [Plan::<()>::Direct, Plan::Volatile] {
        notice.show(
            &plan,
            |_| panic!("looked up destination"),
            || panic!("looked up workspaces"),
            &mut sink,
        )?;
    }
    assert!(sink.bytes.is_empty() && sink.flushes == 0);
    Ok(())
}

#[test]
fn disclosure_tracks_effective_storage_across_fresh_plans() -> Result<(), Failure> {
    let mut notice = Notice::default();
    let mut sink = Sink::default();
    notice.show(&persistent(), local, same, &mut sink)?;
    let text = std::str::from_utf8(&sink.bytes).expect("display");
    for item in [
        "\"/private/data\"",
        "explicit deletion",
        "--no-session",
        "workspace group",
        "exact Agent Server execution directory",
        "sensitive metadata",
        "prompts",
        "source code",
        "tool data",
        "replay metadata",
        "plaintext",
        "secrets",
    ] {
        assert!(text.contains(item), "missing disclosure: {item}");
    }
    assert!(!text.contains(HERE.directory) && !text.contains('?'));
    assert_eq!(sink.flushes, 1);
    sink.bytes.clear();
    notice.show(&persistent(), local, same, &mut sink)?;
    assert!(sink.bytes.is_empty() && sink.flushes == 1);

    // Only the host supplies display metadata. The binding cannot be printed.
    struct Binding;
    for label in ["/private/data", "account two"] {
        sink.bytes.clear();
        notice.show(
            &Plan::Configured(Binding),
            |_| Some(Destination::Other(label.into())),
            same,
            &mut sink,
        )?;
        let text = std::str::from_utf8(&sink.bytes).expect("display");
        assert!(text.contains(label) && text.contains("--no-session"));
        assert!(!text.contains("plaintext"));
    }
    assert_eq!(sink.flushes, 3);
    notice.show(&persistent(), local, same, &mut sink)?;
    assert_eq!(sink.flushes, 4);
    Notice::default().show(&persistent(), local, same, &mut sink)?;
    assert_eq!(sink.flushes, 5);
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn bundled_notice_quotes_the_actual_candidate_without_control_sequences() -> Result<(), Failure> {
    let plan = invocation(&[], false)
        .fresh(
            false,
            || Ok(Preference::<()>::Automatic),
            |_| Some("/a\n\\n\"\u{1b}\u{202e}λ ".into()),
        )
        .expect("candidate");
    let mut out = Vec::new();
    Notice::default().show(&plan, |_| panic!("configured lookup"), same, &mut out)?;
    let text = std::str::from_utf8(&out).expect("display");
    assert!(text.contains(r#""/a\n\\n\"\u{1b}\u{202e}\u{3bb} /moly/sessions""#));
    assert!(text.contains("plaintext"));
    assert!(text.bytes().all(|c| c == b'\n' || (32..127).contains(&c)));
    Ok(())
}

#[test]
fn mismatch_is_independent_of_the_once_per_invocation_notice() -> Result<(), Failure> {
    let mut notice = Notice::default();
    let mut sink = Sink::default();
    for server in [
        Workspace {
            directory: "/other/src",
            group: "/other\t",
        },
        Workspace {
            directory: "/repo/\n\\n",
            ..HERE
        },
        Workspace {
            group: "/repo/src",
            ..HERE
        },
    ] {
        for _ in 0..2 {
            sink.bytes.clear();
            let facts = || {
                Some(Locations {
                    client: HERE,
                    server,
                })
            };
            notice.show(&persistent(), local, facts, &mut sink)?;
            let text = std::str::from_utf8(&sink.bytes).expect("display");
            assert_eq!(text.contains("--no-session"), sink.flushes == 1);
            let mismatch = format!(
                "Workspace mismatch: CLI \"/repo/src\" (group \"/repo\"); saving for Agent Server \"{}\" (group \"{}\").\n",
                server.directory.escape_default(),
                server.group.escape_default(),
            );
            assert!(text.ends_with(&mismatch));
            if sink.flushes > 1 {
                assert!(text == mismatch);
            }
        }
    }
    assert_eq!(sink.flushes, 6);

    sink.bytes.clear();
    let client = Workspace {
        directory: "/x\r\u{1b}",
        group: "/x\u{202e}\"",
    };
    notice.show(
        &persistent(),
        local,
        || {
            Some(Locations {
                client,
                server: HERE,
            })
        },
        &mut sink,
    )?;
    assert!(
        sink.bytes
            .starts_with(br#"Workspace mismatch: CLI "/x\r\u{1b}" (group "/x\u{202e}\"")"#)
    );
    Ok(())
}

#[test]
fn missing_facts_fail_before_output_even_after_prior_success() -> Result<(), Failure> {
    let mut notice = Notice::default();
    let mut sink = Sink::default();
    notice.show(&persistent(), local, same, &mut sink)?;
    sink.bytes.clear();
    for destination in [
        None,
        Some(Destination::Jsonl(String::new())),
        Some(Destination::Other(" ".into())),
    ] {
        assert!(matches!(
            notice.show(&persistent(), |_| destination, same, &mut sink),
            Err(Failure::Missing)
        ));
    }
    assert!(matches!(
        notice.show(&persistent(), local, || None, &mut sink),
        Err(Failure::Missing)
    ));
    for invalid in [
        Workspace {
            directory: "",
            ..HERE
        },
        Workspace { group: "", ..HERE },
    ] {
        for (client, server) in [(invalid, HERE), (HERE, invalid)] {
            assert!(matches!(
                notice.show(
                    &persistent(),
                    local,
                    || Some(Locations { client, server }),
                    &mut sink
                ),
                Err(Failure::Missing)
            ));
        }
    }
    assert!(sink.bytes.is_empty() && sink.flushes == 1);
    Ok(())
}

#[derive(Default)]
struct Sink {
    bytes: Vec<u8>,
    flushes: usize,
    stop: Option<usize>,
    fail_flush: bool,
}

impl Write for Sink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let n = self.stop.map_or(bytes.len(), |end| {
            bytes.len().min(end.saturating_sub(self.bytes.len()))
        });
        self.bytes.extend_from_slice(&bytes[..n]);
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.flushes += 1;
        if self.fail_flush {
            return Err(io::Error::other("private diagnostic"));
        }
        Ok(())
    }
}

#[test]
fn incomplete_disclosure_never_counts_as_shown() -> Result<(), Failure> {
    let different = || {
        Some(Locations {
            client: HERE,
            server: Workspace {
                directory: "/repo/tests",
                ..HERE
            },
        })
    };
    // Test the notice alone, too: a second failed write for a mismatch
    // could otherwise hide an ignored first error.
    check_cuts(same)?;
    check_cuts(different)
}

fn check_cuts(locations: fn() -> Option<Locations<'static>>) -> Result<(), Failure> {
    let mut full = Vec::new();
    Notice::default().show(&persistent(), local, locations, &mut full)?;
    for cut in 0..=full.len() {
        let mut notice = Notice::default();
        let mut sink = Sink {
            stop: Some(cut),
            fail_flush: cut == full.len(),
            ..Sink::default()
        };
        let err = notice
            .show(&persistent(), local, locations, &mut sink)
            .expect_err("incomplete");
        assert!(matches!(err, Failure::Output));
        assert!(!format!("{err:?} {err}").contains("private"));
        assert!(sink.bytes == full[..cut]);
        let mut next = Vec::new();
        notice.show(&persistent(), local, locations, &mut next)?;
        assert!(next == full);
    }
    Ok(())
}

#[test]
fn failed_redisclosure_invalidates_even_the_previous_destination() -> Result<(), Failure> {
    let mut notice = Notice::default();
    let mut first = Vec::new();
    notice.show(&persistent(), local, same, &mut first)?;

    // A different destination may have been visible despite flush failure.
    let mut sink = Sink {
        fail_flush: true,
        ..Sink::default()
    };
    let changed = |_: &()| Some(Destination::Jsonl("/other".into()));
    assert!(matches!(
        notice.show(&persistent(), changed, same, &mut sink),
        Err(Failure::Output)
    ));
    assert!(!sink.bytes.is_empty());
    let mut next = Vec::new();
    notice.show(&persistent(), local, same, &mut next)?;
    assert!(next == first);
    Ok(())
}

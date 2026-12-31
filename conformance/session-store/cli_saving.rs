//! No ambient environment, filesystem, credentials or component launches.
use super::latest::{Recency, Session};
use super::{Invocation, Plan, Preference, Refusal};
use crate::parse_args;
use moly_client::protocol::SessionId;
use std::{
    ffi::OsString,
    io::{self, Write},
};

pub(super) fn session_id(id: u128) -> SessionId {
    SessionId(format!("{id:032x}").parse().expect("fixture UUID"))
}

pub(super) fn row(id: u128, input: Recency) -> Session {
    Session {
        id: session_id(id),
        input,
        blocked: None,
    }
}

#[derive(Default)]
pub(super) struct Sink {
    pub(super) bytes: Vec<u8>,
    pub(super) flushes: usize,
    pub(super) stop: Option<usize>,
    pub(super) fail_flush: bool,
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

pub(super) fn invocation(args: &[&str], opt_out: bool) -> Invocation {
    let args: Vec<_> = args.iter().map(|s| s.to_string()).collect();
    let mode = parse_args(&args).expect("valid mode").expect("not help");
    Invocation::new(&mode, opt_out)
}

fn no_env(_: &str) -> Option<OsString> {
    panic!("unexpected default destination lookup")
}

fn no_preference() -> Result<Preference<()>, Refusal> {
    panic!("unexpected storage preference lookup")
}

#[test]
fn direct_mode_never_consults_session_storage() {
    for args in [&["--direct"][..], &["--direct", "--profile", "local"]] {
        for opt_out in [false, true] {
            let cli = invocation(args, opt_out);
            for required in [false, true] {
                assert!(matches!(
                    cli.fresh(required, no_preference, no_env),
                    Ok(Plan::Direct)
                ));
            }
        }
    }
}

#[test]
fn opt_out_applies_to_every_fresh_conversation_without_resolving_storage() {
    for args in [
        &[][..],
        &["--connect", "endpoint"],
        &["--discover"],
        &["--profile", "local"],
        #[cfg(target_os = "linux")]
        &["--edit", "fixture"],
    ] {
        let cli = invocation(args, true);
        for required in [false, true, false] {
            let choice = cli.fresh(required, no_preference, no_env);
            if required {
                assert!(matches!(choice, Err(Refusal::Required)));
            } else {
                assert!(matches!(choice, Ok(Plan::Volatile)));
            }
        }
    }
}

#[test]
fn explicit_policies_never_substitute_the_default() {
    let cli = invocation(&["--connect", "endpoint"], false);
    let ephemeral = || Ok(Preference::<()>::Ephemeral);
    assert!(matches!(
        cli.fresh(false, ephemeral, no_env),
        Ok(Plan::Volatile)
    ));
    assert!(matches!(
        cli.fresh(true, ephemeral, no_env),
        Err(Refusal::Required)
    ));

    // The policy need not know the representation of a trusted binding.
    for required in [false, true] {
        let selected = String::from("synthetic");
        let choice = cli.fresh(required, || Ok(Preference::Configured(&selected)), no_env);
        assert!(matches!(
            choice, Ok(Plan::Configured(binding)) if std::ptr::eq(binding, &selected)
        ));
        assert!(matches!(
            cli.fresh::<()>(required, || Err(Refusal::Unavailable), no_env),
            Err(Refusal::Unavailable)
        ));
    }
}

fn automatic() -> Result<Preference<()>, Refusal> {
    Ok(Preference::Automatic)
}

#[test]
fn automatic_saving_requires_a_supported_destination() {
    let cli = invocation(&[], false);
    for required in [false, true] {
        if cfg!(target_os = "linux") {
            assert!(matches!(
                cli.fresh(required, automatic, |_| Some("/data".into())),
                Ok(Plan::Bundled(root)) if root == "/data/moly/sessions"
            ));
            assert!(matches!(
                cli.fresh(required, automatic, |_| None),
                Err(Refusal::Destination)
            ));
        } else {
            assert!(matches!(
                cli.fresh(required, automatic, no_env),
                Err(Refusal::Unsupported)
            ));
        }
    }
}

#[cfg(target_os = "linux")]
#[test]
fn linux_default_uses_the_exact_data_home_and_only_falls_back_for_absence_or_empty() {
    let cli = invocation(&["--edit", "fixture"], false);
    for base in ["/", "/home/λ", "/data/a b \t\n", "/literal/$HOME"] {
        let mut names = Vec::new();
        let plan = cli.fresh(false, automatic, |key| {
            names.push(key);
            Some(base.into())
        });
        assert_eq!(names, ["XDG_DATA_HOME"]);
        let expected = format!("{}/moly/sessions", base.trim_end_matches('/'));
        assert!(matches!(plan, Ok(Plan::Bundled(root)) if root == expected));
    }
    for data in [None, Some(OsString::new())] {
        let mut names = Vec::new();
        let plan = cli.fresh(true, automatic, |key| {
            names.push(key);
            match key {
                "XDG_DATA_HOME" => data.clone(),
                "HOME" => Some("/user λ ".into()),
                _ => panic!("unexpected lookup"),
            }
        });
        assert_eq!(names, ["XDG_DATA_HOME", "HOME"]);
        assert!(
            matches!(plan, Ok(Plan::Bundled(root)) if root == "/user λ /.local/share/moly/sessions")
        );
    }
}

#[cfg(target_os = "linux")]
#[test]
fn linux_default_never_repairs_invalid_bases_or_resolves_against_the_workspace() {
    use std::os::unix::ffi::OsStringExt;
    let cli = invocation(&[], false);
    for invalid in [
        "relative".into(),
        "   ".into(),
        "~/data".into(),
        "/fixture\0data".into(),
        OsString::from_vec(b"/invalid\xff".to_vec()),
    ] {
        for key in ["XDG_DATA_HOME", "HOME"] {
            let choice = cli.fresh(false, automatic, |name| {
                if name == key {
                    Some(invalid.clone())
                } else if name == "XDG_DATA_HOME" {
                    None
                } else {
                    panic!("invalid explicit base must not fall back")
                }
            });
            assert!(matches!(choice, Err(Refusal::Destination)));
        }
    }
    assert!(matches!(
        cli.fresh(false, automatic, |_| Some(OsString::new())),
        Err(Refusal::Destination)
    ));
}

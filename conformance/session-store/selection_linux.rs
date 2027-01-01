//! Move the execution head without appending input or losing a sibling.
use super::super::{fork::records, id};
use super::*;
use crate::core::queued_tools::config;
use moly_protocol::MessageMode;

#[tokio::test]
async fn selection_preserves_the_tree_and_retires_delayed_addresses_even_after_aba() -> Test {
    let entries = records(26);
    let f = Fixture::seed_at(&entries, Some(id(26))).await?;
    let (c, _rx) = Connection::new();
    let mut m = Mailbox::new(f.open().await?)?;
    let original = m.activation();
    let delayed = target(&original, &c, 1);
    allow(&mut m, &c)?;
    for (i, head) in [Some(id(15)), Some(id(26)), None, Some(id(10))]
        .into_iter()
        .enumerate()
    {
        let before = m.activation();
        let revision = 26 + i as u64;
        m.select_head(&before, &c, revision, head)?;
        assert!(matches!(m.next().await.take()?, Progress::Selected));
        assert_eq!(
            m.start(target(&before, &c, 2), "late".into(), 0),
            Err(Reject::Fenced)
        );
        let mut writer = m.take_writer()?;
        assert_eq!(writer.view.grant.guaranteed_commits, 99_998 - i as u32);
        // Reopen without a subsequent input. The last entry has not
        // changed, even when the explicit selection is the virtual root.
        let fresh = f.reopen(&mut writer).await?;
        assert!(fresh.view.entries == entries);
        let candidate = project(&fresh.view.recording.history).expect("boundary");
        assert_eq!(candidate.revision, revision + 1);
        assert!(candidate.head == head);
        assert_eq!(candidate.messages.is_empty(), head.is_none());
        m = Mailbox::new(fresh)?;
        assert_eq!(m.start(delayed, "late".into(), 0), Err(Reject::Stale));
        assert_eq!(
            m.cancel(target(&m.activation(), &c, 1), 0),
            Err(Reject::Stale)
        );
        assert_eq!(
            m.select_head(&before, &c, revision + 1, None),
            Err(Reject::Stale)
        );
    }
    m.start(target(&m.activation(), &c, 1), "new branch".into(), 0)?;
    let Progress::Accepted {
        run, work: Some(_), ..
    } = m.next().await.take()?
    else {
        return Err("missing start".into());
    };
    m.cancel_run(run, 1)?;
    assert!(matches!(
        m.next().await.take()?,
        Progress::Ended {
            disposition: Disposition::Cancelled,
            ..
        }
    ));
    let mut writer = m.take_writer()?;
    let mut fresh = f.reopen(&mut writer).await?;
    assert!(fresh.view.entries.starts_with(&entries));
    let branch = &fresh.view.recording.history.entries[entries.len()..];
    assert_eq!(branch.len(), 2);
    assert!(branch[0].parent_id == Some(id(10)) && branch[0].sequence == 31);
    assert!(matches!(&branch[0].data, EntryData::Start { text } if text == "new branch"));
    fresh.release().await?;
    Ok(())
}

#[tokio::test]
async fn selection_refuses_stale_sources_and_non_boundary_targets_without_writes() -> Test {
    let entries = records(26);
    let f = Fixture::seed_at(&entries, Some(id(15))).await?;
    let mut m = Mailbox::new(f.open().await?)?;
    let (c, _rx) = Connection::new();
    let (closed, _other) = Connection::new();
    closed.close();
    let a = m.activation();
    assert_eq!(m.select_head(&a, &closed, 26, None), Err(Reject::Stale));
    for stale in [0, 25, 27, u64::MAX] {
        assert_eq!(m.select_head(&a, &c, stale, None), Err(Reject::Stale));
    }
    assert_eq!(
        m.select_head(&a, &c, 26, Some(id(15))),
        Err(Reject::Invalid)
    );
    for bad in [1, 9, 14, 16, 20, 25, 27] {
        m.select_head(&a, &c, 26, Some(id(bad)))?;
        assert!(matches!(
            m.next().await.take(),
            Err(Failure::Refused(Refusal::Invalid))
        ));
    }
    let mut writer = m.take_writer()?;
    let mut fresh = f.reopen(&mut writer).await?;
    assert!(fresh.view.entries == entries);
    assert!(fresh.view.grant.summary.head == Some(id(15)));
    assert_eq!(fresh.view.grant.summary.revision.0, 26);
    assert_eq!(fresh.view.grant.guaranteed_commits, 99_999);
    fresh.release().await?;
    Ok(())
}

#[tokio::test]
async fn selection_never_redirects_a_turn_or_its_held_input() -> Test {
    let f = Fixture::seed(&[]).await?;
    let mut m = Mailbox::new(f.open().await?)?;
    let (c, _rx) = Connection::new();
    let a = m.activation();
    m.start(target(&a, &c, 1), "first".into(), 0)?;
    queued(&m).await?;
    assert_eq!(m.select_head(&a, &c, 0, None), Err(Reject::Busy));
    let Progress::Accepted {
        run,
        work: Some(work),
        ..
    } = m.next().await.take()?
    else {
        return Err("missing run".into());
    };
    assert_eq!(m.select_head(&a, &c, 1, None), Err(Reject::Busy));
    assert!(!work.is_cancelled());
    let follow = |text| queued_start::input(&f, MessageMode::FollowUp, text, None);
    let queued_id = m.enqueue(&a, &c, follow("next"), config()?)?;
    queued_start::complete(&mut m, run, 1).await?;
    assert_eq!(m.select_head(&a, &c, 3, None), Err(Reject::Busy));
    assert_eq!(m.reserved(), Some(queued_id));
    let Progress::Delivered {
        message_id,
        run,
        work: Some(_),
        ..
    } = m.next().await.take()?
    else {
        return Err("missing queued delivery".into());
    };
    assert_eq!(message_id, queued_id);
    assert_eq!(m.select_head(&a, &c, 4, None), Err(Reject::Busy));
    let pending = m.enqueue(&a, &c, follow("held"), config()?)?;
    m.cancel_run(run, 2)?;
    assert_eq!(m.select_head(&a, &c, 4, None), Err(Reject::Busy));
    assert!(matches!(
        m.next().await.take()?,
        Progress::Ended {
            disposition: Disposition::Cancelled,
            ..
        }
    ));
    assert_eq!(m.select_head(&a, &c, 5, None), Err(Reject::Busy));
    assert!(m.pending().any(|p| p.message_id == pending && p.held));
    m.discard(pending)?;
    assert_eq!(m.select_head(&a, &c, 0, None), Err(Reject::Stale));
    m.select_head(&a, &c, 5, None)?;
    assert!(matches!(m.next().await.take()?, Progress::Selected));
    let mut writer = m.take_writer()?;
    assert_eq!(writer.view.entries.len(), 5);
    assert!(writer.view.grant.summary.head.is_none());
    writer.release().await?;
    Ok(())
}

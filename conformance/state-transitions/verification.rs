//! Scripted repair of a single numeric boundary. Never run proposal text.
use super::*;

const BASE: Snapshot<'static> = Snapshot {
    path: TARGET,
    version: 8,
    bytes: b"exclusive_limit=6\n",
};

// Interpret one canonical data format, not code. The specification accepts
// exactly 0..=7, independently of how the file represents the cutoff.
fn check(after: &str) -> Value {
    let limit = after
        .strip_prefix("exclusive_limit=")
        .and_then(|s| s.strip_suffix('\n'))
        .and_then(|s| s.parse::<u8>().ok())
        .filter(|n| after == format!("exclusive_limit={n}\n"));
    let Some(limit) = limit else {
        return json!({"status":"unsupported"});
    };
    for count in u8::MIN..=u8::MAX {
        let expected = count <= 7;
        let actual = count < limit;
        if expected != actual {
            return json!({"status":"failed", "count":count, "expected":expected, "actual":actual});
        }
    }
    json!({"status":"passed", "cases":256})
}

fn checked(args: Value) -> Result<Prepared<'static>, Value> {
    let mut proposal = prepare(BASE, args)?;
    let after = proposal.output["after"].as_str().expect("prepared text");
    proposal.output["check"] = check(after);
    if proposal.output.to_string().len() > MAX_OUTPUT {
        return Err(failure(
            "tool_result_too_large",
            "Checked preview exceeds output limit",
        ));
    }
    Ok(proposal)
}

fn evaluate(args: Value) -> Value {
    match checked(args) {
        Ok(proposal) => proposal.checked_preview(BASE),
        Err(error) => error,
    }
}

#[tokio::test]
async fn a_failed_check_can_inform_a_new_preview_without_applying_either_edit() -> TestResult {
    bounded(async {
        let mut fixture = Fixture::new().await?;
        let (client, mut events) = fixture.client().await?;
        fixture.configure(&client).await?;
        let session = client.create_session().await?;
        client.subscribe(session, 0).await?;
        let mut definition = preview_definition();
        definition
            .description
            .push_str(" Also check the proposed exclusive limit.");
        let tool = Tool::new(definition, |args| std::future::ready(Ok(evaluate(args))));
        client.register_tools(session, vec![tool]).await?;
        let run = client
            .start_run(
                session,
                "Preview a limit accepting exactly 0 through 7.".into(),
            )
            .await?;

        let mut request = fixture.next_request().await?;
        let mut expected = Vec::new();
        for (id, replacement, verdict) in [
            (
                "first",
                "7",
                json!({"status":"failed", "count":7, "expected":true, "actual":false}),
            ),
            ("repair", "8", json!({"status":"passed", "cases":256})),
        ] {
            // The fixture scripts the repair; no live model chooses the next edit.
            let args = batch(&[("6", replacement)]);
            request
                .respond(tool_batch_response(&[(id, TOOL, args)]))
                .await?;
            request = fixture.next_request().await?;
            let messages = request.body["messages"]
                .as_array()
                .ok_or("missing history")?;
            expected.push((
                id,
                json!({
                    "status":"proposal_only", "approved":false, "applied":false,
                    "path":TARGET, "version":8, "before":"exclusive_limit=6\n",
                    "after":format!("exclusive_limit={replacement}\n"), "check":verdict
                }),
            ));
            assert_eq!(messages.len(), 1 + 2 * expected.len());
            let (exchanges, _) = messages[1..].as_chunks::<2>();
            for ([assistant, result], (call_id, output)) in exchanges.iter().zip(&expected) {
                assert!(assistant["role"] == "assistant");
                assert!(assistant["tool_calls"][0]["id"] == *call_id);
                assert_tool_output(result, call_id, output.clone())?;
            }
        }
        request
            .respond(final_response("Checked, not applied."))
            .await?;
        let committed = until_terminal(&mut events, run).await?;
        assert_tool_leases(&committed, 2);
        assert!(matches!(
            committed.last().ok_or("missing terminal")?.kind,
            EventKind::RunCompleted { .. }
        ));
        client.close();
        fixture.stop().await
    })
    .await
}

#[test]
fn check_evidence_must_fit_the_same_serialized_result_limit() {
    let args = |extra: usize| batch(&[("6", &format!("8\n{}", "x".repeat(extra)))]);
    let padding = MAX_OUTPUT - evaluate(args(0)).to_string().len();
    let exact = evaluate(args(padding));
    assert_eq!(exact.to_string().len(), MAX_OUTPUT);
    assert!(exact["check"]["status"] == "unsupported");
    let over = args(padding + 1);
    assert!(
        prepare(BASE, over.clone()).is_ok(),
        "preview alone still fits"
    );
    let result = evaluate(over);
    assert!(
        result
            == failure(
                "tool_result_too_large",
                "Checked preview exceeds output limit"
            )
    );
}

#[test]
fn exact_edits_can_fail_on_either_side_of_the_boundary() {
    for limit in u8::MIN..=u8::MAX {
        let candidate = evaluate(batch(&[("6", &limit.to_string())]));
        assert!(candidate["status"] == "proposal_only");
        assert!(candidate["after"] == format!("exclusive_limit={limit}\n"));
        let expected = match limit {
            0..=7 => json!({"status":"failed", "count":limit, "expected":true, "actual":false}),
            8 => json!({"status":"passed", "cases":256}),
            _ => json!({"status":"failed", "count":8, "expected":false, "actual":true}),
        };
        assert!(
            candidate["check"] == expected,
            "wrong verdict at cutoff {limit}"
        );
    }
}

#[test]
fn only_the_checked_bytes_at_the_checked_version_can_pass() {
    let correct = batch(&[("6", "8")]);
    let passed = checked(correct.clone()).expect("checked proposal");
    assert!(passed.output["check"] == json!({"status":"passed", "cases":256}));
    let newer = Snapshot { version: 9, ..BASE };
    let stale = passed.checked_preview(newer);
    assert!(stale["error"]["code"] == "stale_snapshot" && stale.get("check").is_none());
    // A correct-looking first replacement must not certify the rest of a batch.
    let renamed = evaluate(batch(&[("6", "8"), ("exclusive_limit", "other")]));
    assert!(renamed["after"] == "other=8\n" && renamed["check"]["status"] == "unsupported");
    let mut claim = correct;
    claim["check"] = json!({"status":"passed"});
    let invalid = evaluate(claim);
    assert!(invalid["error"]["code"] == "invalid_params" && invalid.get("check").is_none());
    for new in ["8\nextra=1", "8 ", "08", "+8", "256", ""] {
        let result = evaluate(batch(&[("6", new)]));
        assert!(result["status"] == "proposal_only" && result["check"]["status"] == "unsupported");
    }
}

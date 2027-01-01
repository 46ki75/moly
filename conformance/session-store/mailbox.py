"""Synthetic saved-turn receipt gates and lost replies. No crash durability."""

import json
import os
import runpy
import sys
from pathlib import Path


peer = runpy.run_path(str(Path(__file__).with_name("owned_peer.py")))
receive, reply = peer["receive"], peer["reply"]


def records(ids, early_end):
    # Reconstruct exact fixture bytes from IDs alone, including after restart.
    entries = []
    for i, identity in enumerate(ids):
        if i == 3:
            timestamp = 30
            data = dict(kind="start", text="queued")
        elif i == 4:
            timestamp = 40
            data = dict(kind="end", run_id=ids[3], disposition="cancelled")
        elif i == 0:
            timestamp = 10
            data = dict(kind="start", text="fixture")
        elif i == 1 and not early_end:
            timestamp = 30
            data = dict(kind="assistant", text="result", tool_calls=[], metadata=None,
                        attribution=dict(provider="mock", binding="fixture", model="synthetic"))
        else:
            timestamp = 20 if early_end else 30
            data = dict(kind="end", run_id=ids[0], disposition=early_end or "completed")
        entry = dict(type="entry", id=identity, parent_id=ids[i - 1] if i else None,
                     sequence=i + 1, timestamp_ms=timestamp, data=data)
        entries.append(json.dumps(entry, separators=(",", ":")))
    return entries


def close_output():
    peer["block"]()
    os.close(1)
    peer["block"]()  # Keep the child alive until retirement.


def main():
    session, scenario, argument, *extra = sys.argv[1:]
    early_end = None
    if scenario in {"failed", "failed_eof", "lose_failed", "miss_failed"}:
        early_end = "failed"
    elif scenario in {"cancel", "cancel_eof", "lose_cancel", "refuse_start"}:
        early_end = "cancelled"
    loss = {"lose_start": 1, "lose_answer": 2, "lose_end": 3, "lose_cancel": 2,
            "refuse_start": 1, "miss_end": 3, "lose_failed": 2, "miss_failed": 2,
            "lose_queued": 4, "miss_queued": 4, "miss_queued_page": 4,
            "base_queued_eof": 4, "retry_queued_eof": 4, "advanced_queued": 4}.get(scenario)
    close_at = {"stdout_loss": 1, "cancel_eof": 2, "failed_eof": 2, "queue_end_eof": 3,
                "queue_full_eof": 3, "queue_start_eof": 4, "retry_queued_eof": 4}.get(scenario)
    capacity = 6 if "queue" in scenario else 3
    if scenario.startswith("release_"):
        capacity = 0
    if scenario == "queue_full":
        capacity = 5
    if scenario == "queue_full_eof":
        capacity = 3  # Exactly one complete turn; no room even for a head change.
    marker = Path(extra[0] if extra else argument) if loss else None
    retry = marker is not None and marker.exists()
    ids = []
    if retry:
        operation, *ids = marker.read_text().split()
        assert len(ids) == loss
        if scenario in {"refuse_start", "miss_end", "miss_failed", "miss_queued", "miss_queued_page",
                        "base_queued_eof"}:
            ids.pop()  # Reacquisition at the old base proves nonpublication.
    lost_retry = retry and marker.with_suffix(".retry").exists()
    claim = peer["uid"](101 + int(retry) + int(lost_retry))
    rpc, params = receive("initialize")
    assert params == dict(protocol_version=2, history_version=2)
    reply(rpc, role="session_store", **params)
    rpc, params = receive("store.configure")
    assert params == dict(namespace="fixture", options={}, credential=None)
    reply(rpc, namespace="fixture", durability="process_crash")
    rpc, params = receive("store.acquire")
    assert params == dict(session_id=session)
    header = json.dumps(dict(type="session", format_version=2, session_id=session,
                             created_at_ms=0, scope="full_tree"))
    view = dict(session_id=session, revision=str(len(ids)), count=len(ids),
                head=ids[-1] if ids else None)
    if retry and scenario == "advanced_queued":
        # A successor selected the root instead of publishing the queued start.
        # The original writer has never reacquired at revision three.
        view.update(count=3, head=None)
    reply(rpc, header=header, claim=claim, guaranteed_commits=capacity - len(ids),
          summary=dict(availability="in_use", **view))
    if retry and scenario == "advanced_queued":
        sys.stdin.buffer.read(1)
        return
    read = peer["read_page"](view, 0)
    if retry and scenario == "miss_queued_page" and not lost_retry:
        marker.with_suffix(".retry").touch()
        return
    close_after_read = retry and scenario == "base_queued_eof"
    if close_after_read:
        peer["block"]()
    reply(read, offset=0, entries=records(ids, early_end),
          next_offset=None, **view)
    if close_after_read:
        return close_output()

    if scenario.startswith("release_"):
        rpc, params = receive("store.release")
        assert params == dict(session_id=session, claim=claim)
        peer["block"]()
        if scenario == "release_lost":
            return
        if scenario == "release_stale":
            reply(rpc, code="stale_owner")
        else:
            assert scenario in ("release_ok", "release_false", "release_foreign")
            target = peer["uid"](1) if scenario == "release_foreign" else session
            reply(rpc, session_id=target, released=scenario != "release_false")
        sys.stdin.buffer.read(1)
        return

    if scenario == "before_queued":
        peer["block"]()
        return
    if retry and len(ids) < loss:
        return peer["release"](session, claim)

    operations = set()
    while True:
        rpc, params = receive("store.commit")
        if not retry:
            operation = params["operation_id"]
            assert operation not in operations
            operations.add(operation)
            ids.append(params["head"])
        n = len(ids)
        assert params == dict(session_id=session, claim=claim, operation_id=operation,
                              base_revision=str(n - 1), revision=str(n), head=ids[-1],
                              entries=records(ids, early_end)[-1:])
        if not retry and n == loss:
            marker.write_text(" ".join([operation, *ids]))
            if scenario == "refuse_start":
                reply(rpc, code="limit_exceeded")
                sys.stdin.buffer.read(1)
            return
        if retry and scenario == "lose_queued" and not lost_retry:
            marker.with_suffix(".retry").touch()
            return
        if (scenario in {"cancel", "failed"} or n == close_at or (scenario == "complete" and n > 1)
                or (scenario == "queue" and n >= 3)):
            peer["block"]()
        reply(rpc, session_id=session, operation_id=operation,
              revision=str(n), durable_through=str(n))
        if n == close_at:
            return close_output()
        if scenario == "idle_loss":
            peer["block"]()
            return
        last = {"queue": 5, "queue_start_eof": 4}.get(scenario, loss or (2 if early_end else 3))
        if retry or n == last:
            return peer["release"](session, claim)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        sys.exit(1)

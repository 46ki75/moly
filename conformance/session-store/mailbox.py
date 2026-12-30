"""Synthetic saved-turn receipt gates and lost replies. No crash durability."""

import json
import os
import runpy
import sys
from pathlib import Path


peer = runpy.run_path(str(Path(__file__).with_name("owned_peer.py")))
receive, reply = peer["receive"], peer["reply"]


def records(ids, cancelled):
    # Reconstruct exact fixture bytes from IDs alone, including after restart.
    entries = []
    for i, identity in enumerate(ids):
        if i == 0:
            timestamp = 10
            data = dict(kind="start", text="fixture")
        elif i == 1 and not cancelled:
            timestamp = 30
            data = dict(kind="assistant", text="result", tool_calls=[], metadata=None,
                        attribution=dict(provider="mock", binding="fixture", model="synthetic"))
        else:
            timestamp = 20 if cancelled else 30
            data = dict(kind="end", run_id=ids[0],
                        disposition="cancelled" if cancelled else "completed")
        entry = dict(type="entry", id=identity, parent_id=ids[i - 1] if i else None,
                     sequence=i + 1, timestamp_ms=timestamp, data=data)
        entries.append(json.dumps(entry, separators=(",", ":")))
    return entries


def main():
    session, scenario, argument = sys.argv[1:]
    cancelled = scenario in {"cancel", "lose_cancel", "refuse_start"}
    loss = {"lose_start": 1, "lose_answer": 2, "lose_end": 3, "lose_cancel": 2,
            "refuse_start": 1, "miss_end": 3}.get(scenario)
    marker = Path(argument) if loss else None
    retry = marker is not None and marker.exists()
    ids = []
    if retry:
        operation, *ids = marker.read_text().split()
        assert len(ids) == loss
        if scenario in {"refuse_start", "miss_end"}:
            ids.pop()  # Reacquisition at the old base proves nonpublication.
    claim = peer["uid"](102 if retry else 101)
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
    reply(rpc, header=header, claim=claim, guaranteed_commits=3 - len(ids),
          summary=dict(availability="in_use", **view))
    reply(peer["read_page"](view, 0), offset=0, entries=records(ids, cancelled),
          next_offset=None, **view)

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
                              entries=records(ids, cancelled)[-1:])
        if not retry and n == loss:
            marker.write_text(" ".join([operation, *ids]))
            if scenario == "refuse_start":
                reply(rpc, code="limit_exceeded")
                sys.stdin.buffer.read(1)
            return
        if scenario in {"cancel", "stdout_loss"} or (scenario == "complete" and n > 1):
            peer["block"]()
        reply(rpc, session_id=session, operation_id=operation,
              revision=str(n), durable_through=str(n))
        if scenario == "stdout_loss":
            peer["block"]()
            os.close(1)
            peer["block"]()  # Keep the child alive until retirement.
            return
        if scenario == "idle_loss":
            peer["block"]()
            return
        if retry or n == (2 if cancelled else 3):
            return peer["release"](session, claim)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        sys.exit(1)

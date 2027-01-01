"""One synthetic guarded batch, with receipt gates and restart evidence only."""

import json
import os
import runpy
import sys
from pathlib import Path
from uuid import UUID


peer = runpy.run_path(str(Path(__file__).with_name("owned_peer.py")))
receive, reply, block = peer["receive"], peer["reply"], peer["block"]

# Eight protected commits can cover one optional steer after the batch.
STEER = {"steer", "steer_loss", "lose_steer", "miss_steer", "preview_loss"}


def records(ids, scenario):
    # Recreate the exact compact bytes from synthetic identities, never saved payloads.
    entries = []
    for n, identity in enumerate(ids, 1):
        if n == 1:
            time = 10
            data = dict(kind="start", text="fixture")
        elif n == 2:
            time = 20
            data = dict(kind="assistant", text=None,
                        tool_calls=[dict(id="c0", name="echo", arguments={})], metadata=None,
                        attribution=dict(provider="mock", binding="fixture", model="synthetic"))
        elif n == 3 and scenario == "full":
            time = 20
            data = dict(kind="end", run_id=ids[0], disposition="failed")
        elif n == 3:
            time = 20
            data = dict(kind="admit", assistant_id=ids[1], max_output_bytes=[32])
        elif n == 4:
            time = 20
            data = dict(kind="dispatch", assistant_id=ids[1], call_index=0)
        elif n == 5 and scenario != "unanswered":
            time = 30
            data = dict(kind="tool_result", dispatch_id=ids[3], output=None)
        elif n == 6 and scenario in STEER:
            time = 30
            data = dict(kind="steer", text="queued")
        else:
            time = 40
            disposition = "failed" if scenario == "failed_eof" else "cancelled"
            data = dict(kind="end", run_id=ids[0], disposition=disposition)
        entry = dict(type="entry", id=identity, parent_id=ids[n - 2] if n > 1 else None,
                     sequence=n, timestamp_ms=time, data=data)
        entries.append(json.dumps(entry, separators=(",", ":")))
    return entries


def main():
    session, scenario, _port, *args = sys.argv[1:]
    uncertain = {"lose_result": 5, "miss_result": 5, "lose_steer": 6, "miss_steer": 6}.get(scenario)
    close_at = {"dispatch_loss": 4, "result_loss": 5, "preview_loss": 5,
                "steer_loss": 6, "failed_eof": 6}.get(scenario)
    last = {"unanswered": 5, "full": 3}.get(scenario, 7 if scenario in STEER else 6)
    marker = Path(args[0]) if uncertain else None
    retry = marker is not None and marker.exists()
    ids = []
    if retry:
        operation, *ids = marker.read_text().split()
        assert len(ids) == uncertain
        if scenario in {"miss_result", "miss_steer"}:
            ids.pop()
    claim = peer["uid"](101 + int(retry))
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
    capacity = 6 if scenario == "full" else 7
    if scenario in STEER:
        capacity = 8
    reply(rpc, header=header, claim=claim, guaranteed_commits=capacity - len(ids),
          summary=dict(availability="in_use", **view))
    reply(peer["read_page"](view, 0), offset=0, entries=records(ids, scenario),
          next_offset=None, **view)
    if retry and len(ids) < uncertain:
        # The old base rules out publication. Reject even an exact resend.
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
        # A published result or steer requires the original operation under the new claim.
        assert params == dict(session_id=session, claim=claim, operation_id=operation,
                              base_revision=str(n - 1), revision=str(n), head=ids[-1],
                              entries=records(ids, scenario)[-1:])
        if not retry and n >= 4:
            block()  # Intent, result, optional steer and end, before each receipt.
            if n == uncertain:
                assert all(str(UUID(i)) == i for i in [operation, *ids])
                marker.write_text(" ".join([operation, *ids]))
                return
        reply(rpc, session_id=session, operation_id=operation,
              revision=str(n), durable_through=str(n))
        if n == close_at:
            block()  # Wait for the completed join, not just the pipe write.
            os.close(1)
            block()  # Remain alive while the mailbox observes loss of stdout.
            return
        if retry or n == last:
            return peer["release"](session, claim)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        sys.exit(1)

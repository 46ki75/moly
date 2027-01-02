"""Scripted MSSP v2 restarts for synthetic inputs. No crash durability."""

import json
import os
import socket
import sys
from pathlib import Path
from uuid import UUID


FRAME = 4 * 1024 * 1024


def uid(n):
    return f"00000000-0000-4000-8000-{n:012}"


def receive(method):
    request = json.loads(sys.stdin.buffer.readline(FRAME + 2))
    assert request["method"] == method
    return request["id"], request["params"]


def reply(rpc_id, **result):
    frame = dict(version=1, id=rpc_id, type="response", result=result)
    if "code" in result:
        frame = dict(version=1, id=rpc_id, type="error",
                     error=dict(message="Session Store request failed", **result))
    sys.stdout.buffer.write(json.dumps(frame).encode() + b"\n")
    sys.stdout.buffer.flush()


def block():
    # Signal that we saw the full request; no receipt before cancellation.
    with socket.create_connection(("127.0.0.1", int(sys.argv[3])), timeout=40) as sock:
        assert sock.recv(1) == b"?"
        sock.sendall(b"!")
        sock.recv(1)


def read_page(view, offset):
    rpc, params = receive("store.read")
    assert params == dict(session_id=view["session_id"], revision=view["revision"],
                          offset=offset, limit=64)
    return rpc


def bad_page(view, scenario, entries):
    # Each page is individually legal. Only the acquisition or the
    # combination of pages reveals the mismatch.
    if scenario == "page_sequence":
        entries[0] = json.dumps(dict(json.loads(entries[0]), sequence=2))
    reply(read_page(view, 0), offset=0, entries=entries[:1], next_offset=1, **view)
    if scenario == "page_head":
        view["head"] = None
    if scenario == "page_count":
        view["count"] = 3
    reply(read_page(view, 1), offset=1, entries=entries[1:],
          next_offset=2 if view["count"] == 3 else None, **view)
    sys.stdin.buffer.read(1)


def head_only(marker, attempt, session, claim, scenario):
    rpc, params = receive("store.commit")
    operation = marker.read_text() if attempt else params["operation_id"]
    assert params == dict(session_id=session, claim=claim, operation_id=operation,
                          base_revision="2", revision="3", head=None, entries=[])
    gated = scenario in ("head_gate", "head_eof")
    if gated:
        block()
    elif not attempt:
        marker.write_text(operation)
        return
    reply(rpc, session_id=session, operation_id=operation, revision="3", durable_through="3")
    if scenario == "head_eof":
        return lose_stdout()
    release(session, claim)


def lose_stdout():
    # Keep the peer alive on both sides of EOF to isolate idle pipe loss.
    block()
    os.close(1)
    block()


def recovery_commit(session, claim, operation, ack, end):
    # Rebuild the exact compact records from synthetic IDs, never a saved payload.
    def record(identity, sequence, **data):
        return json.dumps(dict(type="entry", id=identity, parent_id=uid(4), sequence=sequence,
                               timestamp_ms=42, data=data), separators=(",", ":"))

    entries = [record(ack, 6, kind="acknowledge", dispatch_id=uid(4)),
               record(end, 7, kind="end", run_id=uid(1), disposition="interrupted")]
    return dict(session_id=session, claim=claim, operation_id=operation,
                base_revision="5", revision="7", head=end, entries=entries)


def release(session, claim):
    rpc, params = receive("store.release")
    assert params == dict(session_id=session, claim=claim)
    reply(rpc, session_id=session, released=True)
    sys.stdin.buffer.read(1)


def main():
    scenario, path = sys.argv[1:3]
    marker = Path(path)
    second = marker.with_suffix(".retry")
    third = marker.with_suffix(".again")
    attempt = 2 if second.exists() else int(marker.exists())
    if third.exists():
        attempt = 3
    session = uid(100)
    claim = uid(101 if scenario == "reused_claim" else 101 + attempt)
    if scenario == "old_claim" and attempt == 3:
        claim = uid(102)  # A, B, C, B
    rpc, params = receive("initialize")
    assert params == dict(protocol_version=2, history_version=2)
    reply(rpc, role="session_store", **params)
    rpc, params = receive("store.configure")
    assert params == dict(namespace="fixture", options={}, credential=None)
    reply(rpc, namespace="fixture", durability="process_crash")

    header = json.dumps(dict(type="session", format_version=2, session_id=session,
                             created_at_ms=0, scope="full_tree"))
    start = json.dumps(dict(type="entry", id=uid(1), parent_id=None, sequence=1,
                            timestamp_ms=0, data=dict(kind="start", text="fixture")))
    end = dict(type="entry", id=uid(2), parent_id=uid(1), sequence=2, timestamp_ms=0,
               data=dict(kind="end", disposition="interrupted", run_id=uid(1)))
    original = " " + json.dumps(end, sort_keys=True, separators=(",", ":"))
    entries = [start]
    revision, head, grant = "1", uid(1), 8
    rollback = attempt == 2 and scenario in ("rollback", "read_loss")
    retry = scenario in ("published", "later", "retry_refused", "rollback", "read_loss",
                         "cancel_after", "cancel_retry", "resume", "backfill",
                         "old_claim", "pin_head", "pin_count") and not rollback
    recovery = scenario.startswith("recovery_")
    partial = scenario in ("partial_bytes", "partial_grant", "partial_ok")
    retry = retry or partial
    if scenario.startswith("page_"):
        entries.append(original)
        revision, head = "3", uid(2)
    elif scenario in ("head_gate", "head_eof", "head_full"):
        entries.append(original)
        revision, head = "2", uid(2)
        grant = 0 if scenario == "head_full" else 1
    elif scenario in ("other_owner", "head_backfill", "head_later"):
        entries.append(original)
        revision, head = "2", uid(2)
        if attempt and scenario != "other_owner":
            # The pending root selection at revision 3 has no entries.
            sequence = 3 if scenario == "head_backfill" else 4
            entries.append(json.dumps(dict(json.loads(start), id=uid(3), sequence=sequence)))
            revision, head, grant = "4", uid(3), 6
        elif attempt == 2:
            # A different operation selects root after a failed read.
            revision, head, grant = "3", None, 7
    elif scenario == "future_head" and attempt:
        entries.append(original)
        revision, head, grant = "2", uid(3), 7
        if attempt == 2:
            revision, grant = "3", 6
            entries.append(json.dumps(dict(json.loads(start), id=uid(3),
                                           parent_id=uid(2), sequence=3)))
    elif scenario == "pin_pair" or recovery:
        assistant = dict(kind="assistant", text=None,
                         tool_calls=[dict(id="c0", name="echo", arguments={})])
        entries.append(json.dumps(dict(end, data=assistant)))
        revision, head = "2", uid(2)
        if recovery:
            admit = dict(kind="admit", assistant_id=uid(2), max_output_bytes=[4])
            dispatch = dict(kind="dispatch", assistant_id=uid(2), call_index=0)
            for i, data in enumerate((admit, dispatch), 3):
                entries.append(json.dumps(dict(end, id=uid(i), parent_id=uid(i - 1),
                                               sequence=i, data=data)))
            revision, head = "5", uid(4)  # Above the last entry sequence.
            expected = None
            if scenario == "recovery_last":
                grant = 1
            elif scenario == "recovery_empty":
                grant = 0
            elif scenario == "recovery_max":
                revision = str(2**64 - 1)
            elif attempt and scenario == "recovery_published":
                expected = recovery_commit(session, claim, *marker.read_text().split())
                entries.extend(expected["entries"])
                revision, head, grant = expected["revision"], expected["head"], 7
    elif attempt == 1 and scenario == "pin_count":
        revision = "3"  # No room for the pending entry in this count.
    elif attempt and (retry or scenario in ("changed_pending", "changed_selection", "spent_twice")):
        entries.append(original.lstrip() if scenario == "changed_pending" else original)
        revision, head, grant = "2", uid(2), 7
        if partial:
            entries.append(json.dumps(dict(json.loads(start), id=uid(3), sequence=3)))
            if scenario == "partial_bytes" and attempt == 2:
                entries[-1] += " "
            entries.append(json.dumps(dict(end, id=uid(4), parent_id=uid(3), sequence=4,
                                           data=dict(end["data"], run_id=uid(3)))))
            revision, head = "4", uid(4)
            grant = 9 if scenario == "partial_grant" and attempt == 2 else 10
        elif scenario == "later":
            revision, head, grant = "8", None, 1
        elif scenario == "resume" and attempt == 2:
            revision, head, grant = "3", None, 6
        elif scenario == "backfill":
            revision = "3"
            if attempt == 2:
                revision = "4"  # Backfill below the prior pin, not the pending revision.
                entries.append(json.dumps(dict(json.loads(start), id=uid(3),
                                               parent_id=uid(2), sequence=3)))
        elif scenario == "pin_head":
            head = None
        if scenario == "spent_twice":
            grant = 6  # Only one new commit could have spent a slot.
    elif attempt:
        grant = 7 if scenario == "regression" else 10
        if scenario == "changed_prefix":
            entries[0] += " "
        if scenario == "changed_header":
            header += " "
    if attempt and scenario in ("changed_selection", "changed_head"):
        head = None

    rpc, params = receive("store.acquire")
    assert params == dict(session_id=session)
    view = dict(session_id=session, revision=revision, head=head, count=len(entries))
    if attempt and scenario == "pin_pair":
        view.update(revision="4", head=uid(4), count=4)
        grant = 6  # Admission and intent shared a commit, not two.
    reply(rpc, header=header, claim=claim, guaranteed_commits=grant,
          summary=dict(availability="in_use", **view))
    if scenario.startswith("page_"):
        return bad_page(view, scenario, entries)
    rpc = read_page(view, 0)
    if attempt == 1 and partial:
        reply(rpc, offset=0, entries=entries[:3], next_offset=3, **view)
        read_page(view, 3)
        second.touch()
        return
    if attempt == 1 and scenario in ("read_loss", "backfill", "resume", "old_claim",
                                     "pin_count", "pin_pair", "pin_head",
                                     "other_owner", "future_head"):
        second.touch()
        return
    if attempt == 2 and scenario == "old_claim":
        third.touch()
        return
    reply(rpc, offset=0, entries=entries, next_offset=None, **view)

    if recovery:
        if scenario in ("recovery_empty", "recovery_max", "recovery_stale") or (
                attempt and expected is None):
            return release(session, claim)
        rpc, params = receive("store.commit")
        if attempt:
            assert params == expected
        else:
            ids = [params["operation_id"], *(json.loads(e)["id"] for e in params["entries"])]
            assert all(str(UUID(i)) == i and i != claim for i in ids)
            assert params == recovery_commit(session, claim, *ids)
            if scenario in ("recovery_gate", "recovery_eof"):
                block()
            elif scenario != "recovery_last":
                marker.write_text(" ".join(ids))
                if scenario == "recovery_conflict":
                    reply(rpc, code="revision_conflict")
                    return sys.stdin.buffer.read(1)
                return  # Lost receipt.
        reply(rpc, session_id=session, operation_id=params["operation_id"],
              revision="7", durable_through="7")
        if scenario == "recovery_eof":
            return lose_stdout()
        return release(session, claim)
    if scenario == "head_full":
        return release(session, claim)
    if scenario in ("head_gate", "head_eof", "head_backfill", "head_later") or (
            scenario == "other_owner" and not attempt):
        return head_only(marker, attempt, session, claim, scenario)
    if attempt and not retry and scenario not in ("before", "refused", "idle", "cancel_before",
                                                   "future_head", "other_owner"):
        # A retry against contradictory evidence must not look successful.
        sys.stdin.buffer.read(1)
        return
    if not attempt and scenario in ("idle", "future_head"):
        marker.touch()
        # Lose stdout but keep the child alive through the host's post-read check.
        os.close(1)
    elif not attempt or retry:
        rpc, params = receive("store.commit")
        operation = marker.read_text() if attempt else params["operation_id"]
        if scenario == "pin_pair":
            assert params["base_revision"] == "2" and params["revision"] == "4"
            assert len(params["entries"]) == 2 and params["head"] == uid(4)
            marker.write_text(operation)
            return
        assert params == dict(session_id=session, claim=claim, operation_id=operation,
                              base_revision="1", revision="2", head=uid(2), entries=[original])
        if not attempt:
            # Only the operation ID crosses processes, never record payloads.
            marker.write_text(operation)
            if scenario.startswith("cancel_"):
                return block()
            if scenario != "refused":
                return  # Lost receipt.
            reply(rpc, code="revision_conflict")
        elif scenario == "retry_refused":
            reply(rpc, code="revision_conflict")
        elif scenario == "rollback":
            second.touch()
            return
        elif scenario == "cancel_retry" and attempt == 1:
            second.touch()
            return block()
        else:
            reply(rpc, session_id=session, operation_id=operation, revision="2", durable_through="2")
            if scenario == "later":
                # Only one new decision can follow. It must use the latest
                # claim and base, not the older retry's operation or revision.
                rpc, params = receive("store.commit")
                next_id = params["operation_id"]
                assert next_id != operation
                assert params == dict(session_id=session, claim=claim, operation_id=next_id,
                                      base_revision="8", revision="9", head=uid(2), entries=[])
                reply(rpc, session_id=session, operation_id=next_id,
                      revision="9", durable_through="9")

    if attempt and scenario != "retry_refused":
        return release(session, claim)
    sys.stdin.buffer.read(1)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        sys.exit(1)

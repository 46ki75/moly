"""Scripted fresh creation; no journal or real durability."""

import json
import os
import runpy
import sys
from pathlib import Path
from uuid import UUID


peer = runpy.run_path(str(Path(__file__).with_name("owned_peer.py")))
receive, reply, block = peer["receive"], peer["reply"], peer["block"]


def main():
    scenario, path, _port = sys.argv[1:]
    marker = Path(path)
    marker.touch(exist_ok=False)
    rpc, params = receive("initialize")
    assert params == dict(protocol_version=2, history_version=2)
    reply(rpc, role="session_store", **params)
    rpc, params = receive("store.configure")
    assert params == dict(namespace="fixture", options={}, credential="synthetic-store")
    if scenario == "reconfigure":
        block()  # Admission happened, but store.create cannot be sent yet.
    if scenario == "volatile":
        reply(rpc, namespace="fixture", durability="volatile")
        return
    reply(rpc, namespace="fixture", durability="process_crash")
    rpc, params = receive("store.create")
    session, operation, header = params["session_id"], params["operation_id"], params["header"]
    assert UUID(operation) != UUID(session)
    assert json.loads(header) == dict(type="session", format_version=2, session_id=session,
                                     created_at_ms=42, scope="full_tree", workspace="tree-A",
                                     name=None, forked_from=None)
    marker.write_text(session + " " + operation)
    if scenario in {"gated", "lost"}:
        block()
    if scenario == "lost":
        os.close(1)
        return
    if scenario == "collision":
        reply(rpc, code="already_exists")
        return
    reply(rpc, session_id=session, operation_id=peer["uid"](3) if scenario == "wrong" else operation,
          revision="0", durable_through=None if scenario == "missing" else "0")
    if scenario in {"wrong", "missing"}:
        return

    rpc, params = receive("store.acquire")
    assert params == dict(session_id=session)
    if scenario == "gated":
        block()
    if scenario == "contended":
        reply(rpc, code="in_use")
        return
    claim = peer["uid"](4)
    pin = dict(session_id=session, revision="0", count=0, head=None)
    if scenario in {"advanced", "hidden", "selected"}:
        pin.update(revision="1", count=int(scenario != "advanced"),
                   head=peer["uid"](1) if scenario == "selected" else None)
    if scenario == "header":
        header += " "  # Valid and equivalent, but different bytes.
    reply(rpc, claim=claim, guaranteed_commits=0 if scenario == "empty_budget" else 3,
          summary=dict(availability="in_use", **pin), header=header)
    if scenario in {"advanced", "hidden", "selected", "header"}:
        return  # No read of a changed tree is expected.

    rpc = peer["read_page"](pin, 0)
    if scenario in {"gated", "handoff"}:
        block()
    if scenario == "read_failure":
        reply(rpc, code="unavailable")
        return
    reply(rpc, offset=0, entries=[], next_offset=None, **pin)
    if scenario == "handoff":
        block()
        os.close(1)
        block()
    elif scenario == "idle":
        block()
        sys.exit(0)
    else:
        peer["release"](session, claim)
        sys.exit(0)


if __name__ == "__main__":
    try:
        main()
        sys.stdin.buffer.read(1)  # Keep the child alive through the response.
    except Exception:
        sys.exit(1)

"""Single-channel discovery v1 fixture. No files, credentials, or diagnostics."""
import json
import os
import socket
import sys
from uuid import UUID

SCENARIO = sys.argv[1]
HISTORY = int(sys.argv[2])
FRAME = 4 * 1024 * 1024
ONE, TWO, THREE = (str(UUID(int=n)) for n in (1, 2, 3))


def gate():
    with socket.create_connection(("127.0.0.1", int(sys.argv[3])), timeout=40) as sock:
        assert sock.recv(1) == b"?"
        sock.sendall(b"!")
        sock.recv(1)
        raise AssertionError


def receive(rpc, method):
    line = sys.stdin.buffer.readline(FRAME + 2)
    assert line.endswith(b"\n") and len(line) <= FRAME + 1
    message = json.loads(line)
    params = message["params"]
    assert message == dict(version=1, type="request", id=rpc,
                           method="store.discovery." + method, params=params)
    if SCENARIO == method + "_gate":
        gate()
    return params


def send(rpc, value):
    frame = dict(version=1, type="response", id=rpc, result=value)
    if isinstance(value, str):
        frame = dict(version=1, type="error", id=rpc,
                     error=dict(code=value, message="Session Store request failed"))
    sys.stdout.buffer.write(json.dumps(frame).encode() + b"\n")
    sys.stdout.buffer.flush()


def inspect():
    request = receive(3, "inspect")
    sid = request["session_id"]
    assert request == dict(session_id=sid)
    if SCENARIO == "missing":
        return send(3, "not_found")
    blank = SCENARIO in ("empty", "empty_expired")
    integrity = (dict(kind="intact") if SCENARIO == "intact" else
                 dict(kind="later_writes_may_be_lost", verified_bytes="909"))
    header = dict(type="session", format_version=HISTORY, session_id=sid,
                  scope="full_tree", created_at_ms=0)
    head = {"absent_head": THREE, "duplicate": ONE}.get(SCENARIO, TWO)
    pin = dict(session_id=sid, revision="4", count=0 if blank else 2,
               head=None if blank else head, integrity=integrity)
    padding = "\t" * {"split": 400_000, "long": 800_000}.get(SCENARIO, 1)
    send(3, dict(view=pin, availability="in_use", header=padding + json.dumps(header) + " "))
    for offset in range(1 if blank else 2):
        rpc = 4 + offset
        assert receive(rpc, "read") == dict(view=pin, offset=offset, limit=64)
        if SCENARIO == "empty_expired" or (SCENARIO == "expired" and offset == 1):
            return send(rpc, "revision_conflict")
        key = ONE if not offset or SCENARIO == "duplicate" else TWO
        parent = ONE if offset else None
        if offset and SCENARIO == "orphan":
            parent = THREE
        if SCENARIO in ("reverse", "duplicate"):
            parent = None
        sequence = (3 - offset) if SCENARIO == "reverse" else (1 + 2 * offset)
        data = dict(kind="user" if HISTORY == 1 else "start", text="fixture")
        if HISTORY == 2 and offset and SCENARIO != "transition":
            data = dict(kind="assistant", text="fixture", tool_calls=[])
        entry = dict(type="entry", id=key, sequence=sequence, timestamp_ms=0,
                     parent_id=parent, data=data)
        text = " " + json.dumps(entry) + "\t"
        final = blank or offset == 1
        page = dict(view=pin, entries=[] if blank else [text], offset=offset,
                    next_offset=None if final else 1)
        if final and SCENARIO == "lost_warning":
            page["view"] = dict(pin, integrity=dict(kind="intact"))
        if final and SCENARIO == "wrong_offset":
            page["offset"] = 0
        if final and SCENARIO == "wrong_id":
            rpc += 1
        send(rpc, page)


def serve():
    assert sys.flags.isolated and os.environ["STORE_EXPLICIT"] == "fixture"
    assert os.name == "nt" or "PATH" not in os.environ
    versions = dict(discovery_version=1, history_version=HISTORY)
    assert receive(1, "negotiate") == versions
    hello = dict(role="session_store", read_only=True, **versions)
    if SCENARIO == "legacy":
        return send(1, "unknown_method")
    if SCENARIO == "writer":
        return send(1, dict(hello, read_only=False))
    if SCENARIO == "other_history":
        return send(1, dict(hello, history_version=3 - HISTORY))
    send(1, hello)
    assert receive(2, "bind") == dict(namespace="fixture", options={"synthetic": True})
    if SCENARIO == "denied":
        return send(2, "denied")
    if SCENARIO == "redirect":
        return send(2, dict(namespace="other", read_only=True))
    send(2, dict(namespace="fixture", read_only=True))
    if SCENARIO in ("catalog", "broken_next", "next_gate"):
        query = receive(3, "list")
        after = query["after"]
        assert query == dict(scope=dict(kind="workspace", workspace="A"),
                             after=after, limit=1)
        assert after in (None, ONE, TWO)
        if after == TWO and SCENARIO == "next_gate":
            gate()
        if after and SCENARIO == "broken_next":
            return send(3, "unavailable")
        more = {None: ONE, ONE: TWO, TWO: None}[after]
        return send(3, dict(items=[], next_after=more, unverified_scope=after is None))
    if SCENARIO in ("filtered", "exposed", "list_gate"):
        query = receive(3, "list")
        assert query == dict(scope=dict(kind="workspace", workspace="A"), after=ONE, limit=2)
        items = []
        if SCENARIO == "exposed":
            items.append(dict(kind="problem", session_id=TWO, code="denied"))
        return send(3, dict(items=items, next_after=TWO, unverified_scope=True))
    if SCENARIO == "all":
        assert receive(3, "list") == dict(scope=dict(kind="all"), after=None, limit=1)
        item = dict(kind="problem", session_id=ONE, code="unavailable")
        return send(3, dict(items=[item], next_after=None, unverified_scope=False))
    inspect()


serve()
sys.stdin.buffer.read()

"""Single-fault MSSP peer. Only synthetic inputs; no payload diagnostics."""

import json
import os
import socket
import sys
from pathlib import Path


FRAME = 4 * 1024 * 1024
CREDENTIAL = "synthetic-store-credential"
SCENARIO = sys.argv[2]


def receive(*methods, rpc_id=None):
    line = sys.stdin.buffer.readline(FRAME + 2)
    assert line.endswith(b"\n") and len(line) <= FRAME + 1
    request = json.loads(line)
    assert request["method"] in methods
    assert request["type"] == "request" and request["version"] == 1
    assert set(request) == {"method", "params", "type", "version", "id"}
    assert request["id"] == rpc_id if rpc_id is not None else request["id"] > 2
    return request


def send(frame):
    sys.stdout.buffer.write(frame + b"\n")
    sys.stdout.buffer.flush()


def response(rpc_id, result):
    return json.dumps({"version": 1, "type": "response", "id": rpc_id,
                       "result": result}).encode()


def reject(rpc_id, code):
    send(json.dumps({"version": 1, "type": "error", "id": rpc_id,
                     "error": {"code": code, "message": "Session Store request failed"}}).encode())


def gate():
    # Keep the socket open even if stdin closes. The host observes process exit.
    sock = socket.create_connection(("127.0.0.1", int(sys.argv[3])), timeout=40)
    assert sock.recv(1) == b"?"
    sock.sendall(b"!")
    return sock


def dispatch_marker():
    # A fixture exception after dispatch must not look like a successful
    # injection followed by the host observing a damaged reply.
    global marker
    path = Path(sys.argv[3])
    path.touch(exist_ok=False)
    marker = path


def volatile_receipt(params):
    return {"session_id": params["session_id"], "operation_id": params["operation_id"],
            "revision": params.get("revision", "0"), "durable_through": None}


def write_fault():
    request = receive("store.create", "store.commit")
    rpc_id = request["id"]
    params = request["params"]
    receipt = volatile_receipt(params)
    if SCENARIO == "wrong_id":
        rpc_id += 1
    elif SCENARIO == "wrong_operation":
        receipt["operation_id"] = params["session_id"]
    elif SCENARIO == "durability":
        receipt["durable_through"] = receipt["revision"]
    frame = response(rpc_id, receipt)
    if SCENARIO == "malformed":
        frame = frame[:-1] + b'mssp-private-diagnostic'
    elif SCENARIO == "oversized":
        frame = frame.ljust(FRAME + 1)
    dispatch_marker()
    if SCENARIO == "wrong_error":
        reject(rpc_id, "already_initialized")
    elif SCENARIO == "uncertain":
        reject(rpc_id, "uncertain")
    elif SCENARIO == "oversized":
        # Stop at the byte that exceeds the payload budget. No additional
        # write after the host is entitled to terminate the channel.
        sys.stdout.buffer.write(frame)
        sys.stdout.buffer.flush()
    elif SCENARIO != "eof":
        send(frame)


def history_pages(session, history):
    # Local preflight must not dispatch a bad entry or consume an RPC ID.
    params = receive("store.commit", rpc_id=4)["params"]
    assert params["session_id"] == session
    entry, = params["entries"]
    record = json.loads(entry)
    kind, wrong_kind = ("user", "start") if history == 1 else ("start", "user")
    assert record["data"]["kind"] == kind
    send(response(4, volatile_receipt(params)))
    read = dict(session_id=session, revision="1", offset=0, limit=1)
    page = dict(session_id=session, revision="1", offset=0, head=None, count=1,
                entries=[entry], next_offset=None)
    assert receive("store.read", rpc_id=5)["params"] == read
    send(response(5, page))
    assert receive("store.read", rpc_id=6)["params"] == read
    record["data"]["kind"] = wrong_kind
    page["entries"] = [json.dumps(record)]
    dispatch_marker()
    send(response(6, page))


def main():
    assert sys.flags.no_site and "site" not in sys.modules
    assert sys.flags.isolated and sys.argv[1] == "literal $STORE_EXPLICIT %STORE_EXPLICIT% ; &"
    assert os.environ["STORE_EXPLICIT"] == "fixture"
    assert "MOLY_STORE_TEST_HOST_ONLY" not in os.environ
    assert os.name == "nt" or "PATH" not in os.environ
    assert all(CREDENTIAL not in arg for arg in sys.argv)
    assert all(CREDENTIAL not in item for item in (*os.environ.keys(), *os.environ.values()))
    history = 2 if SCENARIO in ("history_v2", "v2_wrong_echo") else 1
    protocol = 2 if SCENARIO in ("missing_capacity", "invalid_capacity") else 1
    capacity_fault = protocol == 2 or SCENARIO == "unexpected_capacity"
    versions = {"protocol_version": protocol, "history_version": history}
    assert receive("initialize", rpc_id=1)["params"] == versions
    if SCENARIO == "initialize_gate":
        gate().recv(1)
        return
    hello = {"role": "session_store", **versions}
    if SCENARIO == "v2_wrong_echo":
        hello["history_version"] = 1
    elif SCENARIO in hello:
        hello[SCENARIO] = "model_provider" if SCENARIO == "role" else 2
    send(response(1, hello))
    if SCENARIO in hello or SCENARIO == "v2_wrong_echo":
        return
    assert receive("store.configure", rpc_id=2)["params"] == {
        "namespace": "fixture", "options": {"synthetic": True}, "credential": CREDENTIAL,
    }
    if SCENARIO == "unsolicited":
        future = {"version": 1, "type": "error", "id": 3,
                  "error": {"code": "invalid_params", "message": "Session Store request failed"}}
        ready = response(2, {"namespace": "fixture", "durability": "volatile"})
        send(ready + b"\n" + json.dumps(future).encode())
        receive("store.commit", rpc_id=3)
        return
    if SCENARIO == "denied":
        return reject(2, "denied")
    if SCENARIO == "hold":
        print("mssp-private-diagnostic", file=sys.stderr, flush=True)
        sock = gate()
        assert sock.recv(1) == b"+"
    send(response(2, {"namespace": "other" if SCENARIO == "namespace" else "fixture",
                      "durability": "process_crash" if SCENARIO in ("stronger", "persistent_receipt") else "volatile"}))
    if SCENARIO == "idle_exit":
        gate().close()
        return
    if SCENARIO in ("namespace", "stronger", "weaker"):
        return
    if SCENARIO == "hold":
        sock.recv(1)
    elif SCENARIO == "persistent_receipt":
        for synced in (True, False):
            request = receive("store.create", "store.commit")
            p = request["params"]
            revision = p.get("revision", "0")
            if not synced:
                dispatch_marker()
            send(response(request["id"], {"session_id": p["session_id"], "operation_id": p["operation_id"],
                                          "revision": revision, "durable_through": revision if synced else None}))
    elif SCENARIO == "closed_input":
        os.close(0)
        gate().recv(1)
    elif SCENARIO == "prefix_gate":
        assert sys.stdin.buffer.read(1) == b"{"
        gate().recv(1)
    elif SCENARIO == "commit_gate":
        receive("store.commit")
        gate().recv(1)
    elif SCENARIO in ("stale_owner", "revision_conflict"):
        reject(receive("store.commit")["id"], SCENARIO)
    elif capacity_fault or SCENARIO in ("retirement", "history_v1", "history_v2"):
        if capacity_fault:
            # A crossed acquisition API must not dispatch or consume an ID.
            receive("store.list", rpc_id=3)
            send(response(3, dict(sessions=[], next_after=None)))
        req = receive("store.acquire", rpc_id=4 if capacity_fault else 3)
        session = req["params"]["session_id"]
        header = dict(type="session", format_version=history, session_id=session,
                      created_at_ms=0, scope="full_tree")
        summary = dict(session_id=session, revision="0", head=None, count=0, availability="in_use")
        result = dict(summary=summary, header=json.dumps(header),
                      claim="00000000-0000-4000-8000-000000000001")
        if SCENARIO == "unexpected_capacity":
            result["guaranteed_commits"] = 0
        elif SCENARIO == "invalid_capacity":
            result["guaranteed_commits"] = -1
        send(response(req["id"], result))
        if capacity_fault:
            return
        if SCENARIO != "retirement":
            return history_pages(session, history)
        reject(receive("store.inspect")["id"], "not_found")
        reject(receive("store.inspect")["id"], "denied")
    elif SCENARIO == "release":
        reject(receive("store.release")["id"], "invalid_params")
    elif SCENARIO == "bad_read":
        send(response(receive("store.list")["id"], {}))
    else:
        write_fault()


if __name__ == "__main__":
    marker = None
    try:
        main()
        # Leave the supervised child alive until the host observes the reply.
        if SCENARIO not in ("eof", "idle_exit", "closed_input"):
            sys.stdin.buffer.read(1)
    except Exception:
        if marker is not None:
            marker.unlink(missing_ok=True)
        sys.exit(1)

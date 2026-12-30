"""Disposable MSSP v1 peer for synthetic interoperability tests only.

One channel, one volatile namespace. Check the fixture's record structure and
links here; Rust owns full history v1 typed-content validation.
"""

import json
import math
import re
import sys
import uuid


FRAME = 4 * 1024 * 1024
PAGE = 1024 * 1024
MAX_U64 = (1 << 64) - 1
PARAMS = {
    "initialize": "protocol_version history_version",
    "store.configure": "namespace options credential",
    "store.list": "after limit",
    "store.create": "session_id operation_id header",
    "store.inspect": "session_id",
    "store.acquire": "session_id",
    "store.release": "session_id claim",
    "store.read": "session_id revision offset limit",
    "store.commit": "session_id claim operation_id base_revision revision head entries",
}


class Failure(Exception):
    pass


def require(condition, code="invalid_params"):
    if not condition:
        raise Failure(code)


def unique(pairs):
    obj = dict(pairs)
    require(len(obj) == len(pairs))
    return obj


def invalid_number(_):
    raise Failure("invalid_params")


def parse_integer(token):
    value = int(token)
    require(-(1 << 63) <= value <= MAX_U64)
    # Negative zero is not an unsigned field on the Rust history wire.
    return -0.0 if token == "-0" else value


def parse_float(token):
    value = float(token)
    require(math.isfinite(value))
    return value


def check_json(value, depth=0):
    # CPython's decoder alone accepts escaped lone surrogates and has a
    # runtime-specific recursion ceiling. Check keys as well as string values.
    if isinstance(value, str):
        value.encode("utf-8")
    elif isinstance(value, (dict, list)):
        require(depth < 127)
        if isinstance(value, dict):
            for key in value:
                key.encode("utf-8")
            value = value.values()
        for item in value:
            check_json(item, depth + 1)


def decode(text):
    try:
        value = json.loads(text, object_pairs_hook=unique, parse_constant=invalid_number,
                           parse_int=parse_integer, parse_float=parse_float)
        check_json(value)
        return value
    except (ValueError, RecursionError):
        raise Failure("invalid_params") from None


def integer(value, low=0, high=MAX_U64):
    return type(value) is int and low <= value <= high


def identity(value):
    require(isinstance(value, str) and len(value) == 36)
    try:
        parsed = uuid.UUID(value)
    except ValueError:
        raise Failure("invalid_params") from None
    require(parsed.int and str(parsed) == value)


def revision(value):
    require(isinstance(value, str) and re.fullmatch(r"0|[1-9][0-9]{0,19}", value))
    number = int(value)
    require(number <= MAX_U64)
    return number


def record(text):
    require(isinstance(text, str) and "\r" not in text and "\n" not in text)
    try:
        size = len(text.encode())
    except UnicodeEncodeError:
        raise Failure("invalid_params") from None
    require(0 < size <= PAGE)
    obj = decode(text)
    require(isinstance(obj, dict))
    return obj, size


def float_adjustment(value):
    # Both use shortest binary64 round trips, but Python pads one-digit
    # exponents, and writes 1e-05 where the v1 codec writes 0.00001.
    if isinstance(value, float):
        mantissa, _, exponent = repr(value).partition("e")
        if exponent == "-05":
            return 1 if "." in mantissa else 2
        if exponent.startswith("-0"):
            return -1
    elif isinstance(value, dict):
        return sum(map(float_adjustment, value.values()))
    elif isinstance(value, list):
        return sum(map(float_adjustment, value))
    return 0


def check_size(obj):
    # The v1 projection writes missing optional fields as explicit nulls.
    # Keep the original record string, not this size-check representation.
    try:
        encoded = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode()
        require(len(encoded) + float_adjustment(obj) <= PAGE)
    except (UnicodeError, ValueError, RecursionError):
        raise Failure("invalid_params") from None


def check_header(text, session_id):
    header, _ = record(text)
    required = {"type", "format_version", "session_id", "created_at_ms", "scope"}
    require(required <= header.keys() <= required | {"name", "workspace", "forked_from"})
    require(header["type"] == "session" and integer(header["format_version"], 1, 1))
    require(header["session_id"] == session_id and header["scope"] == "full_tree")
    require(integer(header["created_at_ms"]))
    for key in ("name", "workspace"):
        require(header.get(key) is None or isinstance(header[key], str))
    fork = header.get("forked_from")
    if fork is not None:
        require(isinstance(fork, dict) and fork.keys() == {"session_id", "entry_id"})
        identity(fork["session_id"])
        require(fork["session_id"] != session_id)
        if fork["entry_id"] is not None:
            identity(fork["entry_id"])
    for key in ("name", "workspace", "forked_from"):
        header.setdefault(key, None)
    check_size(header)


def entry_links(entry, last, end):
    require(entry.keys() == {"type", "id", "parent_id", "sequence", "timestamp_ms", "data"})
    require(entry["type"] == "entry" and integer(entry["timestamp_ms"]))
    require(integer(entry["sequence"], last + 1, end))
    key, parent, data = entry["id"], entry["parent_id"], entry["data"]
    identity(key)
    if parent is not None:
        identity(parent)
    require(isinstance(data, dict) and data.get("kind") in (
        "user", "assistant", "tool_result", "system_prompt", "tools", "provider_state", "session_metadata",
    ))

    # Only retain links needed to resolve results on this branch, not payloads.
    calls, result = set(), None
    if data["kind"] == "assistant":
        data.setdefault("metadata", None)
        data.setdefault("attribution", None)
        require(isinstance(data.get("tool_calls"), list))
        for call in data["tool_calls"]:
            require(isinstance(call, dict) and isinstance(call.get("id"), str))
            require(call["id"] and call["id"] not in calls)
            calls.add(call["id"])
    elif data["kind"] == "tool_result":
        assistant, call = data.get("assistant_id"), data.get("call_id")
        require(isinstance(assistant, str) and isinstance(call, str))
        result = (assistant, call)
    check_size(entry)
    return key, parent, calls, result


def batch(params):
    last = revision(params["base_revision"])
    end = revision(params["revision"])
    require(end > last)
    entries = params["entries"]
    require(isinstance(entries, list) and len(entries) <= 64)
    if params["head"] is not None:
        identity(params["head"])
    links, size = {}, 0
    for text in entries:
        entry, length = record(text)
        size += length
        require(size <= PAGE)
        key, parent, calls, result = entry_links(entry, last, end)
        require(key not in links)
        links[key] = (parent, calls, result)
        last = entry["sequence"]
    return links


class Session:
    def __init__(self, session_id, header):
        self.session_id = session_id
        self.header = header
        self.revision = "0"
        self.head = self.claim = None
        self.entries = []
        self.graph = {}
        self.operations = {}

    def summary(self):
        return dict(session_id=self.session_id, revision=self.revision, head=self.head,
                    count=len(self.entries), availability="in_use" if self.claim else "available")

    def read(self, params):
        require(params["revision"] == self.revision, "revision_conflict")
        offset, count = params["offset"], len(self.entries)
        require(integer(offset, 0, count))
        page, size = [], 0
        for text in self.entries[offset:offset + params["limit"]]:
            size += len(text.encode())
            if size > PAGE:
                break
            page.append(text)
        next_offset = offset + len(page)
        return dict(session_id=self.session_id, revision=self.revision, head=self.head,
                    count=count, offset=offset, entries=page,
                    next_offset=next_offset if next_offset < count else None)

    def commit(self, params, links):
        require(params["base_revision"] == self.revision, "revision_conflict")
        entries, head = params["entries"], params["head"]
        require(len(self.entries) + len(entries) <= 100000)
        graph = self.graph.copy()
        for key, (parent, calls, result) in links.items():
            require(key not in graph and (parent is None or parent in graph))
            if result is not None:
                assistant, call = result
                ancestor = parent
                while ancestor is not None and ancestor != assistant:
                    ancestor, _, prior = graph[ancestor]
                    require(prior != result)
                require(ancestor == assistant and call in graph[assistant][1])
            graph[key] = (parent, calls, result)
        require(head is None or head in graph)
        self.graph = graph
        self.entries.extend(entries)
        self.head, self.revision = head, params["revision"]


class Store:
    def __init__(self):
        self.initialized = self.configured = False
        self.sessions = {}

    def request(self, method, params):
        require(method in PARAMS, "unknown_method")
        if method == "initialize":
            require(not self.initialized, "already_initialized")
        else:
            require(self.initialized, "not_initialized")
            if method == "store.configure":
                require(not self.configured, "already_configured")
            else:
                require(self.configured, "not_configured")
        require(params.keys() == set(PARAMS[method].split()))
        if method == "initialize":
            require(all(integer(v, 0, 65535) for v in params.values()))
            require(all(v == 1 for v in params.values()), "incompatible_version")
            self.initialized = True
            return dict(role="session_store", **params)
        if method == "store.configure":
            name = params["namespace"]
            require(isinstance(name, str) and re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", name))
            require(params["options"] == {} and params["credential"] is None)
            self.configured = True
            return dict(namespace=name, durability="volatile")
        if "limit" in params:
            require(integer(params["limit"], 1, 64))
        if method == "store.list":
            after, limit = params["after"], params["limit"]
            if after is not None:
                identity(after)
            keys = sorted(k for k in self.sessions if after is None or k > after)
            return dict(sessions=[self.sessions[k].summary() for k in keys[:limit]],
                        next_after=keys[limit - 1] if len(keys) > limit else None)

        sid = params["session_id"]
        for key in ("session_id", "operation_id", "claim"):
            if key in params:
                identity(params[key])
        if method == "store.read":
            revision(params["revision"])
            require(integer(params["offset"], 0, 100000))
        if method == "store.create":
            check_header(params["header"], sid)
        links = batch(params) if method == "store.commit" else None
        session = self.sessions.get(sid)
        require(session is not None or method == "store.create", "not_found")
        if method == "store.acquire":
            require(session.claim is None, "in_use")
            session.claim = str(uuid.uuid4())
            return dict(summary=session.summary(), header=session.header, claim=session.claim)
        if method == "store.inspect":
            return dict(summary=session.summary(), header=session.header)
        if method == "store.read":
            return session.read(params)
        if "claim" in params:
            require(params["claim"] == session.claim, "stale_owner")
        if method == "store.release":
            session.claim = None
            return dict(session_id=sid, released=True)

        return self.write(session, method, params, links)

    def write(self, session, method, params, links):
        # Check ownership before retrying, but compare changes without claims.
        sid, op = params["session_id"], params["operation_id"]
        change = (method, {k: v for k, v in params.items() if k != "claim"})
        if session is not None and op in session.operations:
            previous, receipt = session.operations[op]
            require(previous == change, "operation_conflict")
            return receipt
        if method == "store.create":
            require(session is None, "already_exists")
            session = Session(sid, params["header"])
            self.sessions[sid] = session
        else:
            session.commit(params, links)
        receipt = dict(session_id=sid, operation_id=op, revision=session.revision, durable_through=None)
        session.operations[op] = (change, receipt)
        return receipt


def main():
    store = Store()
    previous = 0
    while True:
        line = sys.stdin.buffer.readline(FRAME + 1)
        if not line.endswith(b"\n") or b"\r" in line:
            return
        try:
            request = decode(line.decode("utf-8"))
            require(isinstance(request, dict))
            require(request.keys() == {"version", "type", "id", "method", "params"})
            require(integer(request["version"], 1, 1) and request["type"] == "request")
            require(integer(request["id"], previous + 1, (1 << 32) - 1))
            require(isinstance(request["method"], str) and isinstance(request["params"], dict))
        except (Failure, UnicodeError):
            return
        previous = request["id"]
        try:
            result = store.request(request["method"], request["params"])
            reply = dict(version=1, type="response", id=previous, result=result)
        except Failure as error:
            detail = dict(code=str(error), message="Session Store request failed")
            reply = dict(version=1, type="error", id=previous, error=detail)
        payload = json.dumps(reply, ensure_ascii=False, separators=(",", ":")).encode()
        sys.stdout.buffer.write(payload + b"\n")
        sys.stdout.buffer.flush()


if __name__ == "__main__":
    main()

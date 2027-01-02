"""Disposable MSSP v1/v2 peer for synthetic interoperability tests only.

One channel, one volatile namespace. Check typed entries, v1 structural links,
v2 run evidence and both whole-tree snapshot byte limits.
"""

import copy
import json
import math
import re
import sys
import uuid
from typing import NamedTuple


FRAME = 4 * 1024 * 1024
PAGE = 1024 * 1024
MAX_SNAPSHOT_BYTES = 67_108_864
MAX_OUTPUT = PAGE - 512
MAX_COMMITS = 100_000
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
ASSISTANT_FIELDS = "kind text tool_calls metadata attribution"
V1_FIELDS = {
    "user": "kind text",
    "assistant": ASSISTANT_FIELDS,
    "tool_result": "kind assistant_id call_id output",
    "system_prompt": "kind text",
    "tools": "kind tools",
    "provider_state": "kind scope state",
    "session_metadata": "kind name",
}
V2_FIELDS = {
    "start": "kind text",
    "steer": "kind text",
    "assistant": ASSISTANT_FIELDS,
    "admit": "kind assistant_id max_output_bytes",
    "dispatch": "kind assistant_id call_index",
    "tool_result": "kind dispatch_id output",
    "end": "kind run_id disposition",
    "acknowledge": "kind dispatch_id",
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
    # exponents, and writes 1e-05 where the history codec writes 0.00001.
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


def check_size(obj, limit=PAGE):
    # Fill optional fields on decoded records only. Keep the original strings.
    try:
        encoded = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode()
        size = len(encoded) + float_adjustment(obj)
        require(size <= limit)
        return size
    except (UnicodeError, ValueError, RecursionError):
        raise Failure("invalid_params") from None


class Records(NamedTuple):
    """Validated header or entry batch, with one LF per record in each size."""

    original: int
    compact: int
    links: dict


def check_header(text, session_id, history):
    header, size = record(text)
    required = {"type", "format_version", "session_id", "created_at_ms", "scope"}
    require(required <= header.keys() <= required | {"name", "workspace", "forked_from"})
    require(header["type"] == "session" and integer(header["format_version"], history, history))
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
    return Records(size + 1, check_size(header) + 1, {})


def nonblank(value):
    # Python counts four extra C0 separators as Unicode whitespace.
    require(isinstance(value, str) and re.search(r"\S|[\x1c-\x1f]", value))


def check_payload(value, depth=0):
    require(depth <= 64)
    if isinstance(value, (dict, list)):
        children = value.values() if isinstance(value, dict) else value
        for item in children:
            check_payload(item, depth + 1)


def check_provider_data(data):
    if data is not None:
        require(isinstance(data, dict) and data.keys() == {"format", "value"})
        nonblank(data["format"])
        check_payload(data["value"])


def check_assistant(data, *, max_calls=None):
    text, calls = data["text"], data["tool_calls"]
    require(isinstance(calls, list) and (max_calls is None or len(calls) <= max_calls))
    require(isinstance(text, str) or (text is None and calls))
    ids = set()
    for call in calls:
        require(isinstance(call, dict) and call.keys() == {"id", "name", "arguments"})
        nonblank(call["id"])
        nonblank(call["name"])
        require(call["id"] not in ids and isinstance(call["arguments"], dict))
        ids.add(call["id"])
        check_payload(call["arguments"])
    check_provider_data(data["metadata"])
    attribution = data["attribution"]
    if attribution is not None:
        require(isinstance(attribution, dict) and attribution.keys() == {"provider", "binding", "model"})
        for value in attribution.values():
            nonblank(value)
    return ids


def v1_fields(data):
    # Only retain links needed to resolve results on this branch, not payloads.
    kind = data["kind"]
    if kind in ("user", "system_prompt"):
        require(isinstance(data["text"], str))
    elif kind == "assistant":
        return check_assistant(data), None
    elif kind == "tool_result":
        identity(data["assistant_id"])
        nonblank(data["call_id"])
        check_payload(data["output"])
        return set(), (data["assistant_id"], data["call_id"])
    elif kind == "tools":
        require(isinstance(data["tools"], list))
        names = set()
        for tool in data["tools"]:
            require(isinstance(tool, dict) and tool.keys() == {"name", "description", "input_schema"})
            nonblank(tool["name"])
            require(tool["name"] not in names and isinstance(tool["description"], str))
            names.add(tool["name"])
            require(isinstance(tool["input_schema"], dict))
            check_payload(tool["input_schema"])
    elif kind == "provider_state":
        scope = data["scope"]
        require(isinstance(scope, dict) and scope.keys() == {"provider", "binding"})
        nonblank(scope["provider"])
        nonblank(scope["binding"])
        check_provider_data(data["state"])
    elif kind == "session_metadata":
        require(data["name"] is None or isinstance(data["name"], str))
    return set(), None


def v2_fields(key, parent, data):
    kind = data["kind"]
    require(key != parent and (kind == "start" or parent is not None))
    if kind in ("start", "steer"):
        text = data["text"]
        require(isinstance(text, str) and 1 <= len(text.encode()) <= 65536)
    elif kind == "assistant":
        check_assistant(data, max_calls=32)
    elif kind == "admit":
        bounds = data["max_output_bytes"]
        require(data["assistant_id"] == parent and isinstance(bounds, list) and 1 <= len(bounds) <= 32)
        require(all(integer(bound, 1, MAX_OUTPUT) for bound in bounds))
    elif kind == "dispatch":
        identity(data["assistant_id"])
        require(data["assistant_id"] not in (key, parent) and integer(data["call_index"], 0, 31))
    elif kind in ("tool_result", "acknowledge"):
        require(data["dispatch_id"] == parent)
        if kind == "tool_result":
            check_payload(data["output"])
            return check_size(data["output"], MAX_OUTPUT)
    elif kind == "end":
        identity(data["run_id"])
        require(data["disposition"] in ("completed", "failed", "cancelled", "interrupted"))
        require(data["run_id"] != key and (data["disposition"] != "completed" or data["run_id"] != parent))
    return None


def batch(params, history):
    last = revision(params["base_revision"])
    end = revision(params["revision"])
    require(end > last)
    entries = params["entries"]
    require(isinstance(entries, list) and len(entries) <= 64)
    if params["head"] is not None:
        identity(params["head"])
    fields = V2_FIELDS if history == 2 else V1_FIELDS
    links, size, compact = {}, 0, 0
    for text in entries:
        entry, length = record(text)
        size += length
        require(size <= PAGE)
        require(entry.keys() == {"type", "id", "parent_id", "sequence", "timestamp_ms", "data"})
        require(entry["type"] == "entry" and integer(entry["timestamp_ms"]))
        require(integer(entry["sequence"], last + 1, end))
        key, parent, data = entry["id"], entry["parent_id"], entry["data"]
        identity(key)
        if parent is not None:
            identity(parent)
        require(key not in links and isinstance(data, dict))
        kind = data.get("kind")
        require(isinstance(kind, str) and kind in fields)
        if kind == "assistant":
            data.setdefault("metadata", None)
            data.setdefault("attribution", None)
        require(data.keys() == set(fields[kind].split()))
        if history == 2:
            evidence = (data, v2_fields(key, parent, data))
        else:
            evidence = v1_fields(data)
        links[key] = (parent, evidence)
        compact += check_size(entry)
        last = entry["sequence"]
    return Records(size + len(entries), compact + len(entries), links)


class RunOrder:
    """Session-wide v2 evidence in sequence order, independent of selection."""

    def __init__(self):
        self.run = self.tip = self.pending = None
        self.phase = self.assistant = None
        self.count = self.index = 0
        self.bounds = ()

    def advance(self, graph, key, parent, data, output_size):
        kind = data["kind"]
        if kind == "start":
            require(self.run is None and self.pending is None)
            require(parent is None or graph[parent] == "end")
            self.run = self.tip = key
            self.phase = "model"
            return
        if kind == "acknowledge":
            # A leaf, not a result or a new tip, even after failed closure.
            require(parent == self.pending)
            self.pending = None
            self.phase = "acknowledged"
            return

        require(self.run is not None and parent == self.tip)
        if kind == "end":
            require(data["run_id"] == self.run)
            disposition = data["disposition"]
            if disposition == "completed":
                require(self.phase == "answer")
            elif disposition == "interrupted":
                require(self.pending is None)
            else:
                require(self.phase != "acknowledged")
            # Failure and cancellation leave an unanswered attempt pending.
            self.run = None
            return
        if kind == "assistant":
            require(self.phase in ("model", "after_batch"))
            self.assistant = key
            self.count = len(data["tool_calls"])
            self.phase = "proposed" if self.count else "answer"
        elif kind == "admit":
            require(self.phase == "proposed" and len(data["max_output_bytes"]) == self.count)
            self.bounds = tuple(data["max_output_bytes"])
            self.index = 0
            self.phase = "ready"
        elif kind == "dispatch":
            require(self.phase == "ready" and data["assistant_id"] == self.assistant)
            require(data["call_index"] == self.index)
            self.pending = key
            self.phase = "dispatched"
        elif kind == "tool_result":
            require(self.phase == "dispatched")
            require(output_size <= self.bounds[self.index], "limit_exceeded")
            self.pending = None
            self.index += 1
            self.phase = "after_batch" if self.index == self.count else "ready"
        elif kind == "steer":
            require(self.phase == "after_batch")
            self.phase = "model"
        self.tip = key


class Session:
    def __init__(self, session_id, header, history, records):
        self.session_id = session_id
        self.header = header
        # Only the immutable prefix accumulates. Each commit replaces the selection.
        self.original = records.original
        self.compact = records.compact
        self.revision = "0"
        self.head = self.claim = None
        self.entries = []
        self.graph = {}
        self.runs = RunOrder() if history == 2 else None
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

    def remaining_commits(self):
        # One receipt for creation, then one per distinct successful commit.
        return MAX_COMMITS - (len(self.operations) - 1)

    def commit(self, params, records, protocol):
        require(params["base_revision"] == self.revision, "revision_conflict")
        if protocol == 2:
            require(self.remaining_commits() > 0, "limit_exceeded")
        entries, head = params["entries"], params["head"]
        require(len(self.entries) + len(entries) <= 100000, "limit_exceeded")
        selection = check_size(dict(type="selection", head=head, revision=int(params["revision"]))) + 1
        original = self.original + records.original
        compact = self.compact + records.compact
        require(original + selection <= MAX_SNAPSHOT_BYTES, "limit_exceeded")

        # Stage both indexes until every new entry and the selection pass.
        graph = self.graph.copy()
        runs = copy.copy(self.runs)
        for key, (parent, evidence) in records.links.items():
            require(key not in graph and (parent is None or parent in graph))
            if runs is not None:
                data, output_size = evidence
                runs.advance(graph, key, parent, data, output_size)
                graph[key] = data["kind"]
                continue
            calls, result = evidence
            if result is not None:
                assistant, call = result
                ancestor = parent
                while ancestor is not None and ancestor != assistant:
                    ancestor, _, prior = graph[ancestor]
                    require(prior != result)
                require(ancestor == assistant and call in graph[assistant][1])
            graph[key] = (parent, calls, result)
        # As in the history codecs, v1 checks the selected path before compact
        # size, v2 after it. Both check original bytes before walking the tree.
        valid_head = head is None or head in graph
        if runs is None:
            require(valid_head)
        require(compact + selection <= MAX_SNAPSHOT_BYTES, "limit_exceeded")
        if runs is not None:
            require(valid_head)
        self.original, self.compact = original, compact
        self.graph, self.runs = graph, runs
        self.entries.extend(entries)
        self.head, self.revision = head, params["revision"]


class Store:
    def __init__(self, v1_only=False):
        self.supported = (1,) if v1_only else (1, 2)
        self.protocol = self.history = None
        self.configured = False
        self.sessions = {}

    def request(self, method, params):
        require(method in PARAMS, "unknown_method")
        if method == "initialize":
            require(self.history is None, "already_initialized")
        else:
            require(self.history is not None, "not_initialized")
            if method == "store.configure":
                require(not self.configured, "already_configured")
            else:
                require(self.configured, "not_configured")
        require(params.keys() == set(PARAMS[method].split()))
        if method == "initialize":
            require(all(integer(v, 0, 65535) for v in params.values()))
            require(all(v in self.supported for v in params.values()), "incompatible_version")
            self.protocol = params["protocol_version"]
            self.history = params["history_version"]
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
            records = check_header(params["header"], sid, self.history)
        elif method == "store.commit":
            records = batch(params, self.history)
        session = self.sessions.get(sid)
        require(session is not None or method == "store.create", "not_found")
        if method == "store.acquire":
            require(session.claim is None, "in_use")
            session.claim = str(uuid.uuid4())
            result = dict(summary=session.summary(), header=session.header, claim=session.claim)
            if self.protocol == 2:
                result["guaranteed_commits"] = session.remaining_commits()
            return result
        if method == "store.inspect":
            return dict(summary=session.summary(), header=session.header)
        if method == "store.read":
            return session.read(params)
        if "claim" in params:
            require(params["claim"] == session.claim, "stale_owner")
        if method == "store.release":
            session.claim = None
            return dict(session_id=sid, released=True)

        return self.write(session, method, params, records)

    def write(self, session, method, params, records):
        # Check ownership before retrying, but compare changes without claims.
        sid, op = params["session_id"], params["operation_id"]
        change = (method, {k: v for k, v in params.items() if k != "claim"})
        if session is not None and op in session.operations:
            previous, receipt = session.operations[op]
            require(previous == change, "operation_conflict")
            return receipt
        if method == "store.create":
            require(session is None, "already_exists")
            session = Session(sid, params["header"], self.history, records)
            self.sessions[sid] = session
        else:
            session.commit(params, records, self.protocol)
        receipt = dict(session_id=sid, operation_id=op, revision=session.revision, durable_through=None)
        session.operations[op] = (change, receipt)
        return receipt


def main():
    if sys.argv[1:] not in ([], ["--v1-only"]):
        raise SystemExit(2)
    store = Store(v1_only="--v1-only" in sys.argv[1:])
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

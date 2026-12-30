"""Disposable journal experiment, not a Store, general parser or wire schema.

Only synthetic history/branched.jsonl is used. Rust independently validates
the projected snapshots. No component, credentials or user files are needed.
"""

from copy import deepcopy
import hashlib
import json
from pathlib import Path
import sys


def encode(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()


def line(previous, record):
    # Exact fixture encoding only. This detects accidental changes, not tampering
    # or truncation at an earlier valid boundary.
    check = hashlib.sha256(previous + encode(record)).hexdigest()
    return encode({"check": check, "record": record}) + b"\n"


def fixture():
    path = Path(__file__).resolve().parents[1] / "history" / "branched.jsonl"
    header, *entries, selected = map(json.loads, path.read_bytes().splitlines())
    entries.sort(key=lambda e: e["sequence"])
    heads = {e["sequence"]: e["id"] for e in entries}
    operations = []
    base = 0
    for revision, head in [(4, heads[4]), (9, heads[9]), (14, heads[14]),
                           (20, heads[20]), (25, heads[25]), (26, None),
                           (selected["revision"], selected["head"])]:
        operations.append({
            "op": f"fixture-{len(operations)}", "base": base, "revision": revision,
            "entries": [e for e in entries if base < e["sequence"] <= revision], "head": head,
        })
        base = revision
    return header, operations


HEADER, OPS = fixture()
FIRST = line(b"", {"journal": 1, "session": HEADER})


class Conflict(Exception):
    pass


def u64(value):
    # bool is a subclass of int, and 0.0 compares equal to 0.
    return type(value) is int and 0 <= value < 1 << 64


class Journal:
    """Small in-memory oracle for one acquisition. Reopen never repairs bytes."""

    def __init__(self, data):
        records = data.split(b"\n")
        tail = records.pop()
        if not records or records.pop(0) + b"\n" != FIRST:
            raise ValueError("missing or invalid header")
        self.owner = object()
        self.seen = {}
        self.entries = []
        self.head = None
        self.revision = 0
        self.lines = [FIRST]
        self.partial = False
        for raw in records:
            op = json.loads(raw)["record"]
            if raw + b"\n" != line(self.lines[-1], op) or op["op"] in self.seen:
                raise ValueError("corrupt or duplicate commit")
            self.commit(self.owner, op)
        self.partial = bool(tail)

    def commit(self, owner, op):
        if owner is not self.owner or self.partial:
            raise Conflict("no write authority")
        key = op["op"]
        if not isinstance(key, str) or not key:
            raise ValueError("invalid operation identity")
        if key in self.seen:
            encoded, revision = self.seen[key]
            if encoded != encode(op):
                raise Conflict("changed retry")
            return revision
        if not u64(op["base"]) or not u64(op["revision"]) or not isinstance(op["entries"], list):
            raise ValueError("invalid commit")
        if op["base"] != self.revision or op["revision"] <= self.revision:
            raise Conflict("stale revision")
        # Check structure before any mutation. The Rust history codec, not
        # this fixed-data experiment, owns validation of typed content.
        known = {entry["id"] for entry in self.entries}
        last = self.revision
        for entry in op["entries"]:
            sequence = entry["sequence"]
            if not u64(sequence) or not last < sequence <= op["revision"]:
                raise ValueError("invalid sequence")
            if not isinstance(entry["id"], str) or not entry["id"] or entry["id"] in known:
                raise ValueError("invalid identity")
            if entry["parent_id"] is not None and entry["parent_id"] not in known:
                raise ValueError("unresolved parent")
            known.add(entry["id"])
            last = sequence
        if op["head"] is not None and op["head"] not in known:
            raise ValueError("unresolved head")
        self.lines.append(line(self.lines[-1], op))
        self.entries.extend(deepcopy(op["entries"]))
        self.head = op["head"]
        self.revision = op["revision"]
        self.seen[key] = (encode(op), self.revision)
        return self.revision

    def snapshot(self):
        selection = {"type": "selection", "head": self.head, "revision": self.revision}
        return b"".join(encode(r) + b"\n" for r in [HEADER, *self.entries, selection]).decode()


def reject(operation, error, reason=None):
    try:
        operation()
    except error as exc:
        if reason is not None:
            assert str(exc) == reason
        return
    raise AssertionError("invalid operation succeeded")


def invalid_changes():
    journal = Journal(FIRST)
    first = OPS[0]["entries"][0]
    for update in (
        {"base": False},
        {"base": 0.0},
        {"revision": 4.0},
        {"revision": 1 << 64},
        {"entries": [dict(first, sequence=True)], "head": first["id"]},
        {"entries": [dict(first, sequence=1.0)], "head": first["id"]},
        {"op": None},
        {"entries": {}, "head": None},
        {"entries": [dict(first, id=1)], "head": 1},
    ):
        invalid = {**OPS[0], **update}
        reject(lambda: journal.commit(journal.owner, invalid), ValueError)
        reject(lambda: Journal(FIRST + line(FIRST, invalid)), ValueError)
        assert journal.lines == [FIRST] and not journal.seen

    # A caller may change nested data in its request after acknowledgment.
    request = deepcopy(OPS[0])
    journal.commit(journal.owner, request)
    saved = b"".join(journal.lines)
    before = journal.snapshot()
    request["entries"][-1]["data"]["text"] = "changed after commit"
    reject(lambda: journal.commit(journal.owner, request), Conflict, "changed retry")
    assert journal.snapshot() == Journal(saved).snapshot() == before

    # Valid framing and checksums must not make an invalid history acceptable.
    current, following = OPS[0:2]
    first, second = following["entries"]
    for update in (
        {"head": OPS[4]["head"]},
        {"entries": [dict(first, sequence=current["revision"]), second]},
        {"entries": [first, dict(second, sequence=following["revision"] + 1)]},
        {"entries": [second, first]},
        {"entries": [dict(first, parent_id=second["id"]), second]},
        {"entries": [first, dict(second, id=current["head"])], "head": current["head"]},
    ):
        invalid = {**following, **update}
        reject(lambda: journal.commit(journal.owner, invalid), ValueError)
        reject(lambda: Journal(saved + line(journal.lines[-1], invalid)), ValueError)
        assert b"".join(journal.lines) == saved and journal.snapshot() == before
    assert journal.commit(journal.owner, following) == following["revision"]


def projections():
    invalid_changes()
    for cut in range(len(FIRST)):
        reject(lambda: Journal(FIRST[:cut]), ValueError)
    journal = Journal(FIRST)
    snapshots = [journal.snapshot()]
    for op in OPS:
        previous = b"".join(journal.lines)
        journal.commit(journal.owner, op)
        change = journal.lines[-1]
        # A complete JSON value without the final LF is not a committed record.
        for cut in range(len(change)):
            recovered = Journal(previous + change[:cut])
            assert recovered.partial == (cut != 0)
            assert recovered.snapshot() == snapshots[-1]
        reject(lambda: recovered.commit(recovered.owner, op), Conflict, "no write authority")
        reopened = Journal(previous + change)
        assert not reopened.partial
        snapshots.append(reopened.snapshot())

    lines = journal.lines
    complete = b"".join(lines)
    # A well-formed change in the *last* line cannot rely on a subsequent
    # link or revision mismatch to reveal the corruption.
    changed = complete.replace(b"fixture-6", b"fixture-7")
    reject(lambda: Journal(changed), ValueError, "corrupt or duplicate commit")
    reject(lambda: Journal(lines[0] + b"{\n" + b"".join(lines[1:])), ValueError)
    reject(lambda: Journal(complete.replace(lines[2], b"")), ValueError)
    reject(lambda: Journal(complete + line(lines[-1], OPS[0])), ValueError)

    # Simulate a lost reply, restart, and later commits. Check ownership before
    # duplicate detection, and exact duplicates before the stale revision check.
    stale = journal.owner
    journal = Journal(complete)
    op = OPS[0]
    reject(lambda: journal.commit(stale, op), Conflict, "no write authority")
    assert journal.commit(journal.owner, op) == op["revision"]
    for update in ({"head": None}, {"entries": []}, {"base": 1}, {"revision": 5}):
        reject(lambda: journal.commit(journal.owner, {**op, **update}), Conflict, "changed retry")
    fresh = dict(op="new", base=journal.revision, revision=journal.revision + 1,
                 entries=[], head=None)
    reject(lambda: journal.commit(stale, fresh), Conflict, "no write authority")
    reject(lambda: journal.commit(journal.owner, {**fresh, "base": 0}), Conflict, "stale revision")
    reject(lambda: journal.commit(journal.owner, {**fresh, "revision": journal.revision}),
           Conflict, "stale revision")
    assert b"".join(journal.lines) == complete
    assert journal.snapshot() == snapshots[-1]
    return snapshots


def paused_writer(directory, change, sync, ready):
    import fcntl
    import os
    import signal

    with (directory / "owner.lock").open("a+b") as owner:
        fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with (directory / "journal").open("ab", buffering=0) as file:
            assert file.write(change) == len(change)
            if sync:
                os.fsync(file.fileno())
            signal.alarm(15)
            ready.send_bytes(b"written")
            signal.pause()


def interrupt(directory, change, sync):
    import fcntl
    import multiprocessing
    import signal

    # One isolated interpreter, no inherited journal or lock descriptors.
    ctx = multiprocessing.get_context("fork")
    receiver, sender = ctx.Pipe(duplex=False)
    with receiver, sender:
        child = ctx.Process(target=paused_writer, args=(directory, change, sync, sender))
        child.start()
        try:
            sender.close()
            assert receiver.poll(10) and receiver.recv_bytes() == b"written"
            with (directory / "owner.lock").open("a+b") as contender:
                reject(lambda: fcntl.flock(contender, fcntl.LOCK_EX | fcntl.LOCK_NB),
                       BlockingIOError)
        finally:
            child.kill()
            child.join(5)
            assert child.exitcode == -signal.SIGKILL
            child.close()


def filesystem():
    import fcntl
    import tempfile

    # One entry batch, then a selection-only change. No acknowledgment before death.
    with tempfile.TemporaryDirectory() as tmp:
        directory = Path(tmp)
        file = directory / "journal"
        journal = Journal(FIRST)
        for op in OPS:
            before = b"".join(journal.lines)
            journal.commit(journal.owner, op)
            if op["revision"] not in (9, 31):
                continue
            change = journal.lines[-1]
            for cut, sync in [(0, False), (len(change) // 2, False), (len(change) - 1, False),
                              (len(change), False), (len(change), True)]:
                file.write_bytes(before)
                interrupt(directory, change[:cut], sync)
                with (directory / "owner.lock").open("a+b") as owner:
                    fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    data = file.read_bytes()
                    assert data == before + change[:cut]
                    recovered = Journal(data)
                    assert recovered.partial == (0 < cut < len(change))
                    assert recovered.revision == (op["revision"] if cut == len(change) else op["base"])
                    if cut == len(change):
                        assert recovered.snapshot() == journal.snapshot()
                        assert recovered.commit(recovered.owner, op) == op["revision"]
                        assert b"".join(recovered.lines) == data
                    assert file.read_bytes() == data


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Assertions required")
    if sys.argv[1:] == ["projections"]:
        print(json.dumps(projections()))
    elif sys.argv[1:] == ["filesystem"] and sys.platform == "linux":
        filesystem()
        print("ok")
    else:
        raise SystemExit("Expected projections or filesystem (Linux)")

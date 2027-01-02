"""Exercise the volatile peer's request handler at the actual snapshot limit."""
import json
import runpy
import sys
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID

peer = SimpleNamespace(**runpy.run_path(str(Path(__file__).with_name("peer.py"))))
PAGE = 1_048_576
LIMIT = 67_108_864


def uid(n):
    return str(UUID(int=n))


def encode(record):
    return json.dumps(record, ensure_ascii=False, separators=(",", ":"))


def size(text):
    return len(text.encode()) + 1  # Include the JSONL delimiter.


def reject(request, params, code):
    try:
        request("store.commit", params)
    except peer.Failure as error:
        assert str(error) == code
    else:
        raise AssertionError(f"expected {code}")


def exercise(protocol, history):
    request = peer.Store().request
    request("initialize", dict(protocol_version=protocol, history_version=history))
    request("store.configure", dict(namespace="fixture", options={}, credential=None))
    session = dict(session_id=uid(1001))
    header = dict(**session, type="session", format_version=history, created_at_ms=0, scope="full_tree")
    original = encode(header) + " " * 100
    compact = encode(dict(header, name=None, workspace=None, forked_from=None))
    request("store.create", dict(**session, operation_id=uid(1002), header=original))
    claim = request("store.acquire", session)["claim"]

    def commit(base, revision, head, entries):
        return dict(**session, claim=claim, operation_id=uid(2000 + revision),
                    base_revision=str(base), revision=str(revision), head=head, entries=entries)

    def entry(n, parent, **data):
        return encode(dict(type="entry", id=uid(n), parent_id=parent, sequence=n,
                           timestamp_ms=0, data=data))

    def answer(n, length=0):
        return entry(n, uid(n - 1), kind="assistant", text="x" * length, tool_calls=[])

    # Each independent branch fills an original batch. Compact encoding adds
    # the two omitted assistant fields; that growth counts only toward the tree.
    user = "start" if history == 2 else "user"
    growth = len(',"metadata":null,"attribution":null')
    for base in range(0, 189, 3):
        first = entry(base + 1, None, kind=user, text="é")
        if history == 2:
            last = entry(base + 3, uid(base + 2), kind="end",
                         run_id=uid(base + 1), disposition="completed")
        else:
            last = entry(base + 3, uid(base + 2), kind="session_metadata", name=None)
        fill = PAGE - sum(len(line.encode()) for line in (first, answer(base + 2), last))
        entries = [first, answer(base + 2, fill), last]
        previous = commit(base, base + 3, uid(base + 3), entries)
        request("store.commit", previous)

    # Balance the totals exactly: text costs both, trailing spaces only the
    # original. Leave the v2 run open to catch leaked state after refusal.
    head = uid(3) if protocol == 2 else None
    selection = encode(dict(type="selection", head=head, revision=999))
    start = entry(190, None, kind=user, text="é")
    fixed = 63 * (PAGE + 3) + size(start) + size(answer(191)) + size(selection)
    text = LIMIT - fixed - size(compact) - 64 * growth
    spaces = LIMIT - fixed - size(original) - text
    assert text > 0 and spaces > 0

    def proposal(extra_text, extra_spaces):
        line = answer(191, text + extra_text)
        return commit(189, 997, head, [start, line + " " * (spaces + extra_spaces)])

    before = request("store.inspect", session)
    over = proposal(0, 1)
    reject(request, dict(over, claim=uid(5000)), "stale_owner")
    reject(request, dict(over, operation_id=previous["operation_id"]), "operation_conflict")
    reject(request, dict(over, base_revision="0"), "revision_conflict")
    reject(request, over, "limit_exceeded")
    expanded = proposal(1, -1)
    reject(request, expanded, "limit_exceeded")
    if head is not None:
        # Match the history codecs when an unknown head of equal width
        # coincides with overflow. Only v1 checks the head before compact size.
        reject(request, dict(over, head=uid(5000)), "limit_exceeded")
        reject(request, dict(expanded, head=uid(5000)),
               "invalid_params" if history == 1 else "limit_exceeded")
    assert request("store.inspect", session) == before
    exact = proposal(0, 0)
    receipt = request("store.commit", exact)
    assert receipt["revision"] == "997"
    assert request("store.commit", exact) == receipt
    page = request("store.read", dict(**session, revision="997", offset=189, limit=2))
    assert page["entries"] == exact["entries"]

    # Replace, never accumulate, selections. One more revision digit alone
    # overflows, even at the virtual root.
    request("store.commit", commit(997, 998, None, []))
    request("store.commit", commit(998, 999, head, []))
    reject(request, commit(999, 1000, head, []), "limit_exceeded")
    request("store.release", dict(**session, claim=claim))
    fresh = request("store.acquire", session)
    assert fresh["summary"] == dict(**session, revision="999", head=head, count=191, availability="in_use")
    if protocol == 2:
        assert fresh["guaranteed_commits"] == 100_000 - 66
    assert request("store.commit", dict(exact, claim=fresh["claim"])) == receipt


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Assertions required")
    for version in (1, 2):
        for format_version in (1, 2):
            exercise(version, format_version)
    sys.stdout.buffer.write(b"ok\n")

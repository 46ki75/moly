"""Linux process-crash and ownership tests for moly-store --jsonl (not power loss)."""

import json
import resource
import select
import signal
import subprocess
import sys
import tempfile
import traceback
from contextlib import contextmanager
from pathlib import Path
from uuid import UUID

SESSION = dict(session_id=str(UUID(int=1)))
HEAD = str(UUID(int=2))
HEADER = json.dumps(dict(type="session", format_version=1, scope="full_tree",
                         created_at_ms=0, **SESSION))
ENTRY = json.dumps(dict(type="entry", id=HEAD, parent_id=None, sequence=1,
                        timestamp_ms=0, data=dict(kind="user", text="fixture")))
CREATE = dict(**SESSION, operation_id=str(UUID(int=3)), header=HEADER)
APPEND = dict(**SESSION, operation_id=str(UUID(int=4)), base_revision="0",
              revision="1", head=HEAD, entries=[ENTRY])
REWIND = dict(**SESSION, operation_id=str(UUID(int=5)), base_revision="1",
              revision="2", head=None, entries=[])
LIST = dict(after=None, limit=1)
READ = dict(**SESSION, revision="1", offset=0, limit=1)
JOURNAL = SESSION["session_id"] + ".jsonl"
TIMEOUT = 10


def creation(session, version):
    header = json.dumps(dict(json.loads(HEADER), format_version=version, **session))
    return dict(CREATE, header=header, **session)


def entry(sequence, identity, parent, kind, **fields):
    return json.dumps(dict(type="entry", id=identity, parent_id=parent, sequence=sequence,
                           timestamp_ms=0, data=dict(kind=kind, **fields)))


V2_SESSION = dict(session_id=str(UUID(int=10)))
V2_CREATE = creation(V2_SESSION, 2)
START = entry(1, HEAD, None, "start", text="fixture")


def deadline(signum, frame):
    raise TimeoutError


class Peer:
    def __init__(self, child):
        self.child = child
        self.id = 0

    def call(self, method, params, error=None, *, lose_reply=False):
        self.id += 1
        envelope = dict(version=1, id=self.id)
        if method != "initialize":
            method = "store." + method
        request = dict(**envelope, type="request", method=method, params=params)
        signal.alarm(TIMEOUT)
        try:
            self.child.stdin.write(json.dumps(request).encode() + b"\n")
            self.child.stdin.flush()
            if lose_reply:
                # Gate on output, not elapsed time. Never consume the write reply.
                gate = select.poll()
                gate.register(self.child.stdout, select.POLLIN)
                assert gate.poll()[0][1] & select.POLLIN
                self.kill()
                return
            line = self.child.stdout.readline(4_194_305)
        finally:
            signal.alarm(0)
        assert line.endswith(b"\n")
        reply = json.loads(line)
        if error:
            detail = dict(code=error, message="Session Store request failed")
            assert reply == dict(**envelope, type="error", error=detail)
            return
        result = reply["result"]
        assert reply == dict(**envelope, type="response", result=result)
        return result

    def kill(self):
        self.child.kill()
        assert self.child.wait(timeout=TIMEOUT) == -signal.SIGKILL

    def write(self, method, params):
        revision = params.get("revision", "0")
        receipt = dict(session_id=params["session_id"], operation_id=params["operation_id"],
                       revision=revision, durable_through=revision)
        assert self.call(method, params) == receipt

    def acquire(self, revision):
        result = self.call("acquire", SESSION)
        assert result["header"] == HEADER and result["summary"] == summary(revision)
        return result["claim"]

    def check_view(self, revision):
        expected = summary(revision)
        assert self.call("list", LIST) == dict(sessions=[expected], next_after=None)
        assert self.call("inspect", SESSION) == dict(summary=expected, header=HEADER)
        page = self.call("read", dict(READ, revision=revision))
        assert page == dict(**SESSION, revision=revision, head=expected["head"], count=1,
                            offset=0, entries=[ENTRY], next_offset=None)


def summary(revision):
    return dict(**SESSION, revision=revision, head=HEAD if revision == "1" else None,
                count=0 if revision == "0" else 1, availability="in_use")


@contextmanager
def process(root, mode, *, umask=-1):
    child = subprocess.Popen([sys.argv[1], mode], env={}, cwd=root, umask=umask,
                             stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                             stderr=subprocess.DEVNULL)
    with child.stdin, child.stdout:
        try:
            yield Peer(child)
            if child.returncode is None:
                child.stdin.close()
                assert child.wait(timeout=TIMEOUT) == 0
        finally:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=TIMEOUT)


@contextmanager
def store(root, namespace="fixture", *, umask=-1, history_version=1, protocol=1):
    with process(root, "--jsonl", umask=umask) as peer:
        versions = dict(protocol_version=protocol, history_version=history_version)
        assert peer.call("initialize", versions) == dict(role="session_store", **versions)
        config = dict(namespace=namespace, options=dict(root=str(root)), credential=None)
        binding = dict(namespace=namespace, durability="process_crash")
        assert peer.call("configure", config) == binding
        yield peer


def contention(root):
    with store(root) as first:
        first.write("create", CREATE)
        claim = first.acquire("0")
        with store(root) as second:
            second.call("acquire", SESSION, "in_use")
            second.call("create", dict(CREATE, operation_id=str(UUID(int=6))), "already_exists")
            # Even a copy of the live token grants no authority on another channel.
            release = dict(**SESSION, claim=claim)
            second.call("release", release, "stale_owner")
            second.call("commit", dict(APPEND, claim=claim), "stale_owner")
            first.write("commit", dict(APPEND, claim=claim))
            first.check_view("1")
            second.check_view("1")
            second.call("acquire", SESSION, "in_use")
            assert first.call("release", release) == dict(**SESSION, released=True)
            assert second.call("inspect", SESSION)["summary"]["availability"] == "available"
            fresh = second.acquire("1")
            assert fresh != claim
            first.call("commit", dict(REWIND, claim=claim), "stale_owner")
            second.write("commit", dict(REWIND, claim=fresh))
            first.call("read", READ, "revision_conflict")
            first.check_view("2")
        # Closing stdin without release must also relinquish ownership.
        assert first.acquire("2") not in (claim, fresh)
        first.call("release", dict(**SESSION, claim=fresh), "stale_owner")


def mixed_versions(root):
    directory = root / "fixture"
    with store(root) as v1, store(root, history_version=2) as v2:
        v1.write("create", CREATE)
        v2.write("create", V2_CREATE)
        first = v1.acquire("0")
        second = v2.call("acquire", V2_SESSION)["claim"]
        v1.write("commit", dict(APPEND, claim=first))
        v2.write("commit", dict(APPEND, claim=second, entries=[START], **V2_SESSION))
        before = {path: path.read_bytes() for path in directory.iterdir()}

        for foreign, version, session, claim in [
            (v2, 2, SESSION, first), (v1, 1, V2_SESSION, second),
        ]:
            collision = creation(session, version)
            foreign.call("create", collision, "unsupported")
            foreign.call("create", dict(collision, operation_id=str(UUID(int=6))), "unsupported")
            foreign.call("list", dict(LIST, limit=2), "unsupported")
            foreign.call("inspect", session, "unsupported")
            foreign.call("read", dict(READ, **session), "unsupported")
            foreign.call("acquire", session, "unsupported")
            foreign.call("commit", dict(REWIND, claim=claim, **session), "stale_owner")
            foreign.call("release", dict(**session, claim=claim), "stale_owner")

        # Failed discovery must preserve both the channel's claim and the OS lock.
        for owner, version, session, claim, foreign in [
            (v1, 1, SESSION, first, v2), (v2, 2, V2_SESSION, second, v1),
        ]:
            with store(root, history_version=version) as contender:
                contender.call("acquire", session, "in_use")
                released = owner.call("release", dict(**session, claim=claim))
                assert released == dict(**session, released=True)
                foreign.call("acquire", session, "unsupported")
                acquired = contender.call("acquire", session)
                assert acquired["header"] == creation(session, version)["header"]
                assert acquired["claim"] != claim
    assert {path: path.read_bytes() for path in directory.iterdir()} == before


def inherited_umask(root):
    # Restrict owner writes, not just group/other. A failed creation must
    # not strand an unusable namespace or sidecar for subsequent launches.
    for namespace in ("existing", "new"):
        directory = root / namespace
        if namespace == "existing":
            directory.mkdir(mode=0o700)
        with store(root, namespace, umask=0o277) as writer:
            writer.write("create", CREATE)
            assert directory.stat().st_mode & 0o7777 == 0o700
            for suffix in (".lock", ".jsonl"):
                path = directory / (SESSION["session_id"] + suffix)
                assert path.stat().st_mode & 0o7777 == 0o600
        with store(root, namespace, umask=0o077) as restarted:
            restarted.write("create", CREATE)
            claim = restarted.acquire("0")
            restarted.write("commit", dict(APPEND, claim=claim))


@contextmanager
def descriptor_limit(peer, free):
    # Change only this idle, disposable child's soft limit. Account for holes.
    pid = peer.child.pid
    opened = {int(item.name) for item in Path(f"/proc/{pid}/fd").iterdir()}
    limit = sorted(set(range(len(opened) + free + 1)) - opened)[free]
    before = resource.prlimit(pid, resource.RLIMIT_NOFILE)
    resource.prlimit(pid, resource.RLIMIT_NOFILE, (limit, before[1]))
    try:
        yield
    finally:
        resource.prlimit(pid, resource.RLIMIT_NOFILE, before)


def descriptor_pressure(root):
    with store(root) as writer, store(root) as contender:
        writer.write("create", CREATE)
        claim = writer.acquire("0")
        # Leave one slot for the directory gate but none to reopen the lifetime lock.
        with descriptor_limit(writer, 1):
            other = str(UUID(int=9))
            writer.call("commit", dict(APPEND, claim=other), "stale_owner")
            writer.call("commit", dict(APPEND, claim=claim), "unavailable")
            contender.call("acquire", SESSION, "in_use")
        writer.write("commit", dict(APPEND, claim=claim))
        contender.check_view("1")


def isolation(root):
    other = root / "other-root"
    other.mkdir(mode=0o700)
    with store(root) as owner:
        owner.write("create", CREATE)
        claim = owner.acquire("0")
        for directory, namespace in [(root, "other"), (other, "fixture")]:
            with store(directory, namespace) as isolated:
                isolated.call("acquire", SESSION, "not_found")
                assert isolated.call("list", LIST) == dict(sessions=[], next_after=None)
                isolated.write("create", CREATE)
                assert isolated.acquire("0") != claim
        owner.write("commit", dict(APPEND, claim=claim))


def recovery(root):
    journal = root / "fixture" / JOURNAL
    with store(root) as creator:
        creator.call("create", CREATE, lose_reply=True)
    with store(root) as writer:
        claim = writer.acquire("0")  # Already published, before any retry.
        writer.write("create", CREATE)
        writer.call("commit", dict(APPEND, claim=claim), lose_reply=True)
    with store(root) as successor:
        successor.call("commit", dict(APPEND, claim=claim), "stale_owner")
        fresh = successor.acquire("1")
        assert fresh != claim
        successor.check_view("1")
        successor.call("commit", dict(APPEND, claim=claim), "stale_owner")
        successor.write("commit", dict(REWIND, claim=fresh))
        successor.kill()  # This time the durable receipt was observed.
    before = journal.read_bytes()
    with store(root) as restarted:
        current = restarted.acquire("2")
        assert current not in (claim, fresh)
        restarted.check_view("2")
        restarted.call("commit", dict(REWIND, claim=fresh), "stale_owner")
        restarted.write("create", CREATE)
        restarted.write("commit", dict(APPEND, claim=current))
        restarted.write("commit", dict(REWIND, claim=current))
        changed = dict(APPEND, claim=current, entries=[ENTRY + " "])
        restarted.call("commit", changed, "operation_conflict")
        restarted.check_view("2")
    assert journal.read_bytes() == before


def v2_recovery(root):
    journal = root / "fixture" / (V2_SESSION["session_id"] + ".jsonl")
    assistant, admit, dispatch, ack, end, branch = (str(UUID(int=n)) for n in range(11, 17))
    call = dict(id="call", name="echo", arguments={})
    pending = [
        START,
        entry(2, assistant, HEAD, "assistant", text=None, tool_calls=[call]),
        entry(3, admit, assistant, "admit", assistant_id=assistant, max_output_bytes=[4]),
        entry(4, dispatch, admit, "dispatch", assistant_id=assistant, call_index=0),
    ]

    def change(base, revision, head, entries):
        return dict(**V2_SESSION, operation_id=str(UUID(int=100 + revision)),
                    base_revision=str(base), revision=str(revision), head=head, entries=entries)

    def acquire(peer, revision, head, entries):
        result = peer.call("acquire", V2_SESSION)
        view = dict(**V2_SESSION, revision=revision, head=head, count=len(entries))
        assert result["header"] == V2_CREATE["header"]
        assert result["summary"] == dict(**view, availability="in_use")
        page = peer.call("read", dict(**V2_SESSION, revision=revision, offset=0, limit=8))
        assert page == dict(**view, offset=0, entries=entries, next_offset=None)
        # Read across the dispatch, selection-only change and recovery commits.
        for offset in range(0, len(entries), 3):
            request = dict(**V2_SESSION, revision=revision, offset=offset, limit=3)
            end = offset + 3
            assert peer.call("read", request) == dict(
                **view, offset=offset, entries=entries[offset:end],
                next_offset=end if end < len(entries) else None)
        return result["claim"]

    intent = change(0, 4, dispatch, pending)
    rewind = change(4, 5, None, [])
    acknowledgment = entry(6, ack, dispatch, "acknowledge", dispatch_id=dispatch)
    interrupted = entry(7, end, dispatch, "end", run_id=HEAD, disposition="interrupted")
    acknowledge = change(5, 6, dispatch, [acknowledgment])
    close = change(6, 7, end, [interrupted])
    start = change(7, 8, branch, [entry(8, branch, None, "start", text="next")])
    with store(root, history_version=2) as writer:
        writer.write("create", V2_CREATE)
        claim = acquire(writer, "0", None, [])
        writer.call("commit", dict(intent, claim=claim), lose_reply=True)

    before = journal.read_bytes()
    with store(root, history_version=2) as successor:
        fresh = acquire(successor, "4", dispatch, pending)
        assert fresh != claim
        successor.call("commit", dict(intent, claim=claim), "stale_owner")
        successor.write("commit", dict(intent, claim=fresh))
        changed = dict(intent, claim=fresh, entries=pending[:-1] + [pending[-1] + " "])
        successor.call("commit", changed, "operation_conflict")
        successor.call("commit", dict(start, base_revision="4", claim=fresh), "invalid_params")
        assert journal.read_bytes() == before

        # Selection is legal, but cannot hide the attempt or close the run.
        successor.write("commit", dict(rewind, claim=fresh))
        successor.call("commit", dict(start, base_revision="5", claim=fresh), "invalid_params")
        successor.call("commit", dict(close, base_revision="5", claim=fresh), "invalid_params")
        # Failure can close the run, but the unanswered attempt still blocks a new one.
        failed = entry(7, end, dispatch, "end", run_id=HEAD, disposition="failed")
        bypass = change(5, 8, branch, [failed] + start["entries"])
        successor.call("commit", dict(bypass, claim=fresh), "invalid_params")
        successor.write("commit", dict(acknowledge, claim=fresh))
        successor.call("commit", dict(start, base_revision="6", claim=fresh), "invalid_params")
        successor.write("commit", dict(close, claim=fresh))
        successor.write("commit", dict(start, claim=fresh))

    before = journal.read_bytes()
    with store(root, history_version=2) as restarted:
        changes = [intent, rewind, acknowledge, close, start]
        entries = [record for change_set in changes for record in change_set["entries"]]
        current = acquire(restarted, "8", branch, entries)
        assert current not in (claim, fresh)
        restarted.write("create", V2_CREATE)
        for params in changes:
            restarted.write("commit", dict(params, claim=current))
        restarted.call("commit", dict(changed, claim=current), "operation_conflict")
    assert journal.read_bytes() == before


def capacity(root):
    # The legacy writer participates in the same quota, retry and lock domain.
    # Losing the reply to a sparse head-only change spends exactly one commit.
    sparse = dict(REWIND, revision="1000000")
    with store(root, protocol=2) as writer, store(root) as legacy:
        writer.write("create", CREATE)
        first = writer.call("acquire", SESSION)
        assert first["guaranteed_commits"] == 100000
        legacy.call("acquire", SESSION, "in_use")
        writer.call("release", dict(**SESSION, claim=first["claim"]))
        owner = legacy.call("acquire", SESSION)
        assert "guaranteed_commits" not in owner
        legacy.write("commit", dict(APPEND, claim=owner["claim"]))
        legacy.kill()
        next_owner = writer.call("acquire", SESSION)
        assert next_owner["guaranteed_commits"] == 99999
        writer.call("commit", dict(sparse, claim=next_owner["claim"]), lose_reply=True)

    with store(root, protocol=2) as recovered:
        state = recovered.call("acquire", SESSION)
        assert state["summary"]["revision"] == "1000000"
        assert state["guaranteed_commits"] == 99998
        fresh = state["claim"]
        recovered.call("commit", dict(sparse, claim=next_owner["claim"]), "stale_owner")
        recovered.write("commit", dict(sparse, claim=fresh))
        recovered.call("commit", dict(sparse, claim=fresh, revision="2"), "operation_conflict")
        recovered.write("commit", dict(APPEND, claim=fresh))
        recovered.call("release", dict(**SESSION, claim=fresh))
        assert recovered.call("acquire", SESSION)["guaranteed_commits"] == 99998


def corruption(root):
    # Splice two otherwise valid histories differing only in the first commit ID.
    for namespace, op in [("fixture", APPEND["operation_id"]), ("other", str(UUID(int=7)))]:
        with store(root, namespace) as writer:
            writer.write("create", CREATE)
            claim = writer.acquire("0")
            writer.write("commit", dict(APPEND, claim=claim, operation_id=op))
            writer.write("commit", dict(REWIND, claim=claim))
    journal = root / "fixture" / JOURNAL
    complete = journal.read_bytes()
    header, append, rewind = complete.splitlines(keepends=True)
    foreign = (root / "other" / JOURNAL).read_bytes().splitlines(keepends=True)[-1]
    assert complete.endswith(b"\n")
    for damage in (header[:len(header) // 2], header + b"{\n" + rewind, header + append + foreign,
                   complete[:-1], complete + b'{"torn":'):
        journal.write_bytes(damage)
        with store(root) as reader:
            reader.call("inspect", SESSION, "corrupt")
            reader.call("read", READ, "corrupt")
            reader.call("acquire", SESSION, "corrupt")
            reader.call("list", LIST, "corrupt")
        assert journal.read_bytes() == damage


if __name__ == "__main__":
    if not __debug__ or len(sys.argv) != 3:
        raise SystemExit("Expected assertions, a Store executable and a test directory")
    signal.signal(signal.SIGALRM, deadline)
    for case in (contention, inherited_umask, descriptor_pressure, isolation, recovery, corruption,
                 mixed_versions, v2_recovery, capacity):
        try:
            with tempfile.TemporaryDirectory(dir=sys.argv[2]) as directory:
                case(Path(directory))
        except Exception as exc:
            # No exception text, peer output, claims or frames in diagnostics.
            lines = [str(n) for f, n in traceback.walk_tb(exc.__traceback__)
                     if f.f_code.co_filename == __file__]
            raise SystemExit(f"{case.__name__} failed at lines {', '.join(lines)}") from None

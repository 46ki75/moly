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
        receipt = dict(**SESSION, operation_id=params["operation_id"],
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
def store(root, namespace="fixture", *, umask=-1):
    child = subprocess.Popen([sys.argv[1], "--jsonl"], env={}, cwd=root, umask=umask,
                             stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                             stderr=subprocess.DEVNULL)
    with child.stdin, child.stdout:
        try:
            peer = Peer(child)
            versions = dict(protocol_version=1, history_version=1)
            assert peer.call("initialize", versions) == dict(role="session_store", **versions)
            config = dict(namespace=namespace, options=dict(root=str(root)), credential=None)
            binding = dict(namespace=namespace, durability="process_crash")
            assert peer.call("configure", config) == binding
            yield peer
            if child.returncode is None:
                child.stdin.close()
                assert child.wait(timeout=TIMEOUT) == 0
        finally:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=TIMEOUT)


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


def descriptor_pressure(root):
    with store(root) as writer, store(root) as contender:
        writer.write("create", CREATE)
        claim = writer.acquire("0")
        pid = writer.child.pid
        # Leave one free slot for the directory gate but none to reopen the
        # lifetime lock. Change only this idle, disposable child's soft limit.
        opened = {int(item.name) for item in Path(f"/proc/{pid}/fd").iterdir()}
        limit = next(n for n in range(len(opened) + 1) if n not in opened) + 1
        before = resource.prlimit(pid, resource.RLIMIT_NOFILE)
        resource.prlimit(pid, resource.RLIMIT_NOFILE, (limit, before[1]))
        try:
            other = str(UUID(int=9))
            writer.call("commit", dict(APPEND, claim=other), "stale_owner")
            writer.call("commit", dict(APPEND, claim=claim), "unavailable")
            contender.call("acquire", SESSION, "in_use")
        finally:
            resource.prlimit(pid, resource.RLIMIT_NOFILE, before)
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
    for case in (contention, inherited_umask, descriptor_pressure, isolation, recovery, corruption):
        try:
            with tempfile.TemporaryDirectory(dir=sys.argv[2]) as directory:
                case(Path(directory))
        except Exception as exc:
            # No exception text, peer output, claims or frames in diagnostics.
            lines = [str(n) for f, n in traceback.walk_tb(exc.__traceback__)
                     if f.f_code.co_filename == __file__]
            raise SystemExit(f"{case.__name__} failed at lines {', '.join(lines)}") from None

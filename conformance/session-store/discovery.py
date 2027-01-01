"""Black-box, independent discovery v1 host for the Linux JSONL Store."""
import json
import runpy
import signal
import sys
import tempfile
import traceback
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID

fs = SimpleNamespace(**runpy.run_path(str(Path(__file__).with_name("filesystem.py"))))
ALL = dict(kind="all")
HERE = dict(kind="workspace", workspace="A")
LIST = dict(scope=ALL, after=None, limit=64)
EMPTY = dict(items=[], unverified_scope=False, next_after=None)
INTACT = dict(kind="intact")


def identity(n):
    return dict(session_id=str(UUID(int=n)))


def binding(root):
    return dict(namespace="fixture", options=dict(root=str(root)))


def offer(peer, version):
    params = dict(discovery_version=1, history_version=version)
    expected = dict(role="session_store", read_only=True, **params)
    assert peer.call("discovery.negotiate", params) == expected


def bind(peer, root):
    expected = dict(namespace="fixture", read_only=True)
    assert peer.call("discovery.bind", binding(root)) == expected


@contextmanager
def reader(root, version):
    with fs.process(root, "--jsonl-discovery") as peer:
        offer(peer, version)
        bind(peer, root)
        yield peer


def fingerprint(root):
    # No atime assertion: reading a journal can update it.
    def state(path):
        m = path.stat()
        return (m.st_dev, m.st_ino, m.st_mode, m.st_mtime_ns, m.st_ctime_ns,
                path.read_bytes() if path.is_file() else None)
    return {p: state(p) for p in [root, *root.rglob("*")]}


def handshake(root):
    initial = fingerprint(root)
    with fs.process(root, "--jsonl-discovery") as peer:
        peer.call("initialize", dict(protocol_version=2, history_version=2), "unknown_method")
        peer.call("discovery.bind", binding(root), "not_initialized")
        peer.call("discovery.negotiate", dict(discovery_version=2, history_version=1),
                  "incompatible_version")
        offer(peer, 2)
        peer.call("discovery.negotiate", {}, "already_initialized")
        peer.call("discovery.list", LIST, "not_configured")
        peer.call("discovery.bind", dict(binding(root), credential=None), "invalid_params")
        for options in [{}, {"root": "."}, {"root": str(root), "other": True}]:
            peer.call("discovery.bind", dict(binding(root), options=options), "invalid_params")
        peer.call("discovery.bind", binding(root), "not_found")
        peer.call("discovery.list", LIST, "not_configured")
        assert fingerprint(root) == initial
        (root / "fixture").mkdir(mode=0o700)
        before = fingerprint(root)
        bind(peer, root)
        peer.call("discovery.bind", dict(binding(root), namespace="other"), "already_configured")
        assert peer.call("discovery.list", LIST) == EMPTY
        for method, params in [
            ("configure", dict(binding(root), namespace="other", credential=None)),
            ("create", fs.V2_CREATE), ("acquire", fs.SESSION), ("commit", fs.APPEND),
            ("release", fs.SESSION), ("list", fs.LIST), ("inspect", fs.SESSION),
            ("read", fs.READ), ("discovery.create", fs.V2_CREATE),
        ]:
            peer.call(method, params, "unknown_method")
        assert peer.call("discovery.list", LIST) == EMPTY
        peer.call("discovery.inspect", fs.SESSION, "not_found")
    assert fingerprint(root) == before


def read(peer, view, entries, *, limit=1):
    for offset in range(0, len(entries) + 1, limit):
        query = dict(view=view, offset=offset, limit=limit)
        end = offset + limit
        expected = dict(view=view, offset=offset, entries=entries[offset:end],
                        next_offset=end if end < len(entries) else None)
        assert peer.call("discovery.read", query) == expected


def pinned(root, version):
    create = fs.creation(fs.SESSION, version)
    first = (fs.ENTRY if version == 1 else fs.START) + " \t"
    second = fs.entry(2, str(UUID(int=6)), fs.HEAD, "user" if version == 1 else "assistant",
                      text="fixture", **({} if version == 1 else {"tool_calls": []}))
    with fs.store(root, history_version=version) as owner:
        owner.write("create", create)
        claim = owner.call("acquire", fs.SESSION)["claim"]
        owner.write("commit", dict(fs.APPEND, claim=claim, head=fs.HEAD, entries=[first, second],
                                   revision="2"))
        v = dict(**fs.SESSION, revision="2", head=fs.HEAD, count=2, integrity=INTACT)
        query = dict(view=v, offset=0, limit=1)
        with reader(root, version) as peer, reader(root, version) as other:
            row = dict(kind="verified", view=v, availability="in_use")
            # While holding the gate, each file needs a temporary inspection
            # descriptor plus the read handle. Fail opening the journal (two
            # free slots), then the sidecar (three). Neither is local damage.
            for slots in (2, 3):
                with fs.descriptor_limit(peer, slots):
                    for scope in (ALL, HERE):
                        peer.call("discovery.list", dict(LIST, scope=scope), "unavailable")
            assert peer.call("discovery.list", LIST) == dict(EMPTY, items=[row])
            assert peer.call("discovery.list", dict(LIST, scope=HERE)) == EMPTY
            peer.call("discovery.read", query, "revision_conflict")
            result = peer.call("discovery.inspect", fs.SESSION)
            assert result == dict(view=v, header=create["header"], availability="in_use")
            other.call("discovery.read", query, "revision_conflict")
            owner.write("commit", dict(fs.REWIND, claim=claim, base_revision="2", revision="3"))
            newer = dict(v, revision="3", head=None)
            assert other.call("discovery.inspect", fs.SESSION)["view"] == newer
            assert peer.call("discovery.list", LIST) == dict(EMPTY, items=[dict(row, view=newer)])
            peer.call("discovery.read", dict(query, view=newer), "revision_conflict")
            read(peer, v, [first, second])
            # No new descriptors: listing and inspection need the namespace.
            # Only the frozen read must still work, even after a failed list.
            with fs.descriptor_limit(peer, 0):
                peer.call("discovery.list", LIST, "unavailable")
                read(peer, v, [first, second])
                peer.call("discovery.inspect", fs.SESSION, "unavailable")
            peer.call("discovery.read", query, "revision_conflict")
            assert peer.call("discovery.inspect", fs.SESSION)["view"] == newer
            peer.call("discovery.read", query, "revision_conflict")
            read(peer, newer, [first, second], limit=2)
            peer.call("discovery.inspect", {}, "invalid_params")
            peer.call("discovery.read", dict(query, view=newer), "revision_conflict")
            assert peer.call("discovery.inspect", fs.SESSION)["view"] == newer
            peer.call("discovery.inspect", identity(9), "not_found")
            peer.call("discovery.read", dict(query, view=newer), "revision_conflict")
            owner.call("release", dict(**fs.SESSION, claim=claim))
            assert peer.call("discovery.inspect", fs.SESSION)["availability"] == "available"
            owner.call("acquire", fs.SESSION)


def full_page(root, version):
    # A full page and its lookahead must not require a descriptor per journal.
    with fs.store(root, history_version=version) as owner:
        for n in range(65, 0, -1):
            owner.write("create", fs.creation(identity(n), version))
    with reader(root, version) as peer, fs.descriptor_limit(peer, 4):
        page = peer.call("discovery.list", LIST)
        views = [dict(**identity(n), head=None, count=0, revision="0", integrity=INTACT)
                 for n in range(1, 65)]
        items = [dict(kind="verified", view=v, availability="available") for v in views]
        assert page == dict(EMPTY, items=items, next_after=identity(64)["session_id"])


def boundaries(root, version):
    # Either record needs a page to itself. Preserve the original whitespace,
    # not the much smaller decoded history object.
    size = 1_048_576
    creation = fs.creation(fs.SESSION, version)
    header = creation["header"].ljust(size, "\t")
    first = (fs.ENTRY if version == 1 else fs.START).ljust(size, "\t")
    last = str(UUID(int=6))
    second = fs.entry(2, last, fs.HEAD, "assistant", text="fixture", tool_calls=[])
    with fs.store(root, history_version=version) as owner:
        owner.write("create", dict(creation, header=header))
        claim = owner.call("acquire", fs.SESSION)["claim"]
        owner.write("commit", dict(fs.APPEND, claim=claim, entries=[first]))
        owner.write("commit", dict(fs.REWIND, claim=claim, entries=[second], head=last))
    with reader(root, version) as peer:
        v = dict(**fs.SESSION, revision="2", head=last, count=2, integrity=INTACT)
        result = peer.call("discovery.inspect", fs.SESSION)
        assert result == dict(view=v, availability="available", header=header)
        for offset, record in enumerate([first, second]):
            query = dict(view=v, offset=offset, limit=64)
            page = dict(view=v, offset=offset, entries=[record],
                        next_offset=1 if offset == 0 else None)
            assert peer.call("discovery.read", query) == page


def damage(root, version):
    namespace = root / "fixture"
    with fs.store(root, history_version=version) as writer:
        for n, hint in [(1, None), (2, "A"), (3, "a"), (4, "A"), (5, "A")]:
            creation = fs.creation(identity(n), version)
            header = dict(json.loads(creation["header"]), workspace=hint)
            writer.write("create", dict(creation, header=json.dumps(header)))
        session = identity(4)
        claim = writer.call("acquire", session)["claim"]
        entry = fs.ENTRY if version == 1 else fs.START
        writer.write("commit", dict(fs.APPEND, claim=claim, entries=[entry], **session))
        writer.write("commit", dict(fs.REWIND, claim=claim, **session))
    bad = namespace / (identity(2)["session_id"] + ".jsonl")
    torn = namespace / (session["session_id"] + ".jsonl")
    bad.write_bytes(bad.read_bytes() + b"{}\n")
    raw = torn.read_bytes()
    assert raw.endswith(b"\n")
    torn.write_bytes(raw[:-1])
    boundary = str(raw[:-1].rindex(b"\n") + 1)
    warning = dict(kind="later_writes_may_be_lost", verified_bytes=boundary)
    v = dict(**session, head=fs.HEAD, count=1, revision="1", integrity=warning)
    before = fingerprint(root)
    with reader(root, version) as peer:
        items = peer.call("discovery.list", LIST)["items"]
        assert len(items) == 5
        assert items[1] == dict(kind="problem", code="corrupt", **identity(2))
        assert items[3] == dict(kind="verified", view=v, availability="available")
        query = dict(LIST, scope=HERE, limit=2)
        cursor = identity(2)["session_id"]
        assert peer.call("discovery.list", query) == dict(EMPTY, unverified_scope=True,
                                                         next_after=cursor)
        scoped = peer.call("discovery.list", dict(query, after=cursor))
        assert scoped == dict(EMPTY, items=[items[3]], next_after=session["session_id"])
        assert peer.call("discovery.inspect", session)["view"] == v
        for changed in [INTACT, dict(warning, verified_bytes=str(int(boundary) + 1))]:
            peer.call("discovery.read", dict(view=dict(v, integrity=changed), offset=0, limit=1),
                      "revision_conflict")
        read(peer, v, [entry])
        peer.call("discovery.inspect", identity(2), "corrupt")
        peer.call("discovery.read", dict(view=v, offset=0, limit=1), "revision_conflict")
    assert fingerprint(root) == before
    with fs.store(root, history_version=version) as legacy:
        legacy.call("inspect", session, "corrupt")
        legacy.call("acquire", session, "corrupt")
        legacy.call("discovery.list", LIST, "unknown_method")
    (namespace / "not-an-id.jsonl").touch()
    with reader(root, version) as peer:
        peer.call("discovery.list", LIST, "corrupt")
        assert peer.call("discovery.inspect", session)["view"] == v


if __name__ == "__main__":
    if not __debug__ or len(sys.argv) != 3:
        raise SystemExit("Expected assertions, a Store executable and a test directory")
    signal.signal(signal.SIGALRM, fs.deadline)
    for case in (handshake, pinned, full_page, damage, boundaries):
        for args in ([()] if case is handshake else [(1,), (2,)]):
            try:
                with tempfile.TemporaryDirectory(dir=sys.argv[2]) as directory:
                    case(Path(directory), *args)
            except Exception as exc:
                lines = [str(n) for f, n in traceback.walk_tb(exc.__traceback__)
                         if f.f_code.co_filename == __file__]
                raise SystemExit(f"{case.__name__} failed at lines {', '.join(lines)}") from None

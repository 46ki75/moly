"""Independent writer and byte oracle for the Linux public SDK discovery tests."""
import json
import runpy
import signal
import sys
from pathlib import Path
from types import SimpleNamespace

catalog = SimpleNamespace(**runpy.run_path(str(Path(__file__).with_name("discovery.py"))))
fs = catalog.fs


def exercise(root, version):
    if any(root.iterdir()):
        raise SystemExit("Expected an empty disposable Store root")
    name = {1: "branched.jsonl", 2: "runs.jsonl"}[version]
    golden = Path(__file__).parent.parent / "history" / name
    header, *entries, selection = golden.read_text(encoding="utf-8").splitlines()
    session = dict(session_id=json.loads(header)["session_id"])
    choice = json.loads(selection)
    entries.sort(key=lambda line: json.loads(line)["sequence"])
    # Preserve noncanonical whitespace. The first entry fills one Store
    # read page by itself and spans multiple Agent Server chunks.
    header += " \t"
    entries[0] += "\t" * (1_048_576 - len(entries[0].encode()))

    namespace = root / "fixture"
    with fs.store(root, history_version=version, protocol=2) as writer:
        for n, space in [(1, "/synthetic/Workspace"), (2, "/synthetic/workspace")]:
            create = fs.creation(catalog.identity(n), version)
            other = dict(json.loads(create["header"]), workspace=space)
            writer.write("create", dict(create, header=json.dumps(other)))
        bad = namespace / (catalog.identity(2)["session_id"] + ".jsonl")
        with bad.open("ab") as stream:
            stream.write(b"{}\n")

        writer.write("create", dict(fs.CREATE, header=header, **session))
        claim = writer.call("acquire", session)["claim"]
        writer.write("commit", dict(fs.APPEND, claim=claim, head=None, entries=entries[:1],
                                    **session))
        before = catalog.fingerprint(root)
        sys.stdout.buffer.write(b"L")
        sys.stdout.buffer.flush()
        assert sys.stdin.buffer.read(1) == b"!"
        assert catalog.fingerprint(root) == before

        writer.write("commit", dict(fs.REWIND, claim=claim, head=choice["head"],
                                    revision=str(choice["revision"]), entries=entries[1:],
                                    **session))
        writer.call("release", dict(claim=claim, **session))

    journal = namespace / (session["session_id"] + ".jsonl")
    boundary = journal.stat().st_size
    with journal.open("ab") as stream:
        stream.write(b"{")
    before = catalog.fingerprint(root)
    sys.stdout.buffer.write(boundary.to_bytes(8, "big"))
    sys.stdout.buffer.flush()
    # Selection is synthesized, not a stored record. Its field order is not
    # significant, unlike the exact bytes of every preceding line.
    snapshot = sys.stdin.buffer.read().decode()
    assert "\r" not in snapshot
    *records, last, end = snapshot.split("\n")
    assert records == [header, *entries]
    assert json.loads(last) == choice and end == ""
    assert catalog.fingerprint(root) == before


if __name__ == "__main__":
    if not __debug__ or len(sys.argv) != 3:
        raise SystemExit("Expected assertions, a Store executable and a history version")
    signal.signal(signal.SIGALRM, fs.deadline)
    exercise(Path.cwd(), int(sys.argv[2]))

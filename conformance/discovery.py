#!/usr/bin/env python3
"""Executable fixture and scoring specification for the paired discovery pilot.

Run `python3 conformance/discovery.py` for offline self-checks. This module does
not run Moly, invoke a model, write a workspace or retain trial data. A runner
must keep the key outside both workspaces and correlate reads before grading.
"""

from dataclasses import dataclass
import secrets
import unittest


TARGETS = ("river", "maple", "ferry", "quartz", "saffron", "iris")
DIRECTORIES = ("delta", "echo", "hollow", "stone", "mesa", "dusk")


@dataclass(frozen=True, repr=False)
class Key:
    source: str
    test: str
    source_marker: str
    test_marker: str
    maximum: str


def make_pair(index):
    """Return the two file maps and private key for a zero-based pair index."""
    if not 0 <= index < len(TARGETS):
        raise ValueError("invalid pair index")
    target = TARGETS[index]
    nested = index >= 2
    names = "oak olive cherry fig larch pine cedar spruce ash walnut fir elm birch alder willow".split()
    if index >= 4:
        names[:3] = [f"{target}_{suffix}" for suffix in ("legacy", "preview", "cache")]
    files = {
        "Cargo.toml": '[package]\nname="store"\nversion="0.1.0"\nedition="2024"\n',
        "src/lib.rs": "",
        "README.md": "A Rust library called store exposes one permits function per public module. Tests are in tests/.\n",
    }
    if nested:
        files["tests/contracts.rs"] = ""
    for position, name in enumerate([*names, target]):
        if nested:
            parent = DIRECTORIES[(position + index) % len(DIRECTORIES)]
            other = DIRECTORIES[(position + index + 2) % len(DIRECTORIES)]
            source = f"src/{parent}/policy_{name}.rs"
            test = f"tests/{other}/check_{name}.rs"
            files["src/lib.rs"] += f'#[path="{source[4:]}"]\n'
            files["tests/contracts.rs"] += f'#[path="{test[6:]}"]\nmod {name};\n'
        else:
            source, test = f"src/{name}.rs", f"tests/{name}.rs"
        files["src/lib.rs"] += f"pub mod {name};\n"
        threshold = secrets.randbelow(5000) + 900
        first, second = secrets.token_hex(8), secrets.token_hex(8)
        files[source] = (
            f"// Implementation witness: {first}\n"
            f"pub fn permits(count: u32) -> bool {{ count < {threshold} }}\n"
        )
        files[test] = (
            f"// Test witness: {second}\n"
            f"#[test]\nfn checks_{name}() {{ assert!(!store::{name}::permits({threshold + 1})); }}\n"
        )
        if name == target:
            key = Key(source, test, first, second, str(threshold - 1))
    indexed = files.copy()
    indexed["README.md"] += "\n" + "".join(f"{name}\n" for name in sorted(files))
    return files, indexed, key


def grade(key, verified_paths, answer):
    """Score independently of arm. Count only byte-verified successful reads."""
    fields = answer.split()
    return {
        "impl": key.source in verified_paths,
        "test": key.test in verified_paths,
        "witnesses": key.source_marker in fields and key.test_marker in fields,
        "correct": key.maximum in fields,
        "strict": fields == [key.source_marker, key.test_marker, key.maximum],
    }


class DiscoveryChecks(unittest.TestCase):
    def test_only_the_readme_changes(self):
        for index in range(len(TARGETS)):
            plain, indexed, key = make_pair(index)
            self.assertEqual(plain.keys(), indexed.keys())
            self.assertEqual([p for p in plain if plain[p] != indexed[p]], ["README.md"])
            self.assertTrue(indexed["README.md"].startswith(plain["README.md"] + "\n"))
            self.assertEqual(indexed["README.md"].splitlines()[2:], sorted(plain))
            for path, marker in ((key.source, key.source_marker), (key.test, key.test_marker)):
                self.assertTrue([p for p, text in indexed.items() if marker in text] == [path])
            self.assertTrue(f"count < {int(key.maximum) + 1} " in plain[key.source])

    def test_answer_and_retrieval_are_independent(self):
        _, _, key = make_pair(0)
        both = {key.source, key.test}
        exact = f"{key.source_marker} {key.test_marker} {key.maximum}"
        self.assertTrue(all(grade(key, both, exact).values()))
        partial = grade(key, {key.source}, key.maximum)
        self.assertTrue(partial["impl"] and partial["correct"])
        self.assertFalse(partial["test"] or partial["witnesses"] or partial["strict"])
        self.assertFalse(grade(key, set(), exact)["impl"])
        self.assertFalse(grade(key, both, exact + " extra")["strict"])
        self.assertFalse(grade(key, both, "")["correct"])


if __name__ == "__main__":
    unittest.main()

#!/usr/bin/env python3
"""Run the shared profile cases against a generated web module in headless Chrome."""

from contextlib import suppress
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
import secrets
import signal
import subprocess
import sys
import tempfile
import threading


class Handler(BaseHTTPRequestHandler):
    timeout = 5

    def log_message(self, *args):
        pass

    def do_GET(self):
        asset = self.server.routes.get(self.path)
        if asset is None:
            self.send_error(404)
            return
        mime, body = asset
        self.send_response(200)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Content-Security-Policy", "default-src 'none'; "
                         "script-src 'self' 'wasm-unsafe-eval'; connect-src 'self'")
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        if (self.headers.get("Origin") != self.server.origin or
                self.path not in (self.server.prefix + "pass", self.server.prefix + "fail")):
            self.send_error(404)
            return
        self.send_response(204)
        self.end_headers()
        self.server.passed = self.path == self.server.prefix + "pass"
        self.server.done.set()


def asset(path, mime="text/javascript"):
    if path.is_symlink() or not path.is_file():
        raise SystemExit(f"Missing or invalid browser asset: {path.name}")
    return mime, path.read_bytes()


def run(module, chrome):
    here = Path(__file__).resolve().parent
    prefix = f"/{secrets.token_hex(16)}/"
    routes = {
        prefix: ("text/html", b'<!doctype html><script type="module" src="browser.js"></script>'),
        prefix + "browser.js": asset(here / "browser.js"),
        prefix + "cases.json": asset(here / "cases.json", "application/json"),
        prefix + "profiles.js": asset(module / "profiles.js"),
        prefix + "moly_client.js": asset(module / "moly_client.js"),
        prefix + "moly_client_bg.wasm": asset(module / "moly_client_bg.wasm", "application/wasm"),
    }
    with (
        ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server,
        tempfile.TemporaryDirectory(dir="/tmp") as home,
    ):
        server.routes = routes
        server.prefix = prefix
        server.origin = f"http://127.0.0.1:{server.server_port}"
        server.done = threading.Event()
        server.passed = False
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            check(chrome.resolve(), home, server)
        finally:
            server.shutdown()
    print("PASS: browser profile conformance")


def check(chrome, home, server):
    # Chrome bypasses proxies for loopback. Sink other requests and disable DNS.
    command = [
        chrome, "--headless", f"--user-data-dir={home}/profile",
        "--no-first-run", "--no-default-browser-check", "--password-store=basic",
        "--disable-background-networking", "--disable-component-update", "--disable-sync",
        "--disable-extensions", "--disable-quic", "--proxy-server=http://127.0.0.1:1",
        "--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE 127.0.0.1", server.origin + server.prefix,
    ]
    process = subprocess.Popen(
        command, cwd=home, start_new_session=True,
        env=dict(HOME=home, TMPDIR=home, PATH="/usr/bin:/bin", LANG="C.UTF-8"),
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        if not server.done.wait(30):
            raise SystemExit("No browser profile result before timeout")
        if not server.passed:
            raise SystemExit("Browser profile conformance failed")
    finally:
        with suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGKILL)
        process.wait(timeout=5)


if __name__ == "__main__":
    if len(sys.argv) != 3:
        raise SystemExit("usage: browser.py <web-module-directory> <chrome-path>")
    run(Path(sys.argv[1]), Path(sys.argv[2]))

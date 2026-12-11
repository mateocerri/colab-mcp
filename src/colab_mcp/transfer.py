# Copyright 2026 Google Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""File transfer helpers: move files between the local machine and a Colab runtime.

Two paths:
- base64 through notebook cells (small files, no network setup needed)
- HTTP staging on localhost, exposed through a tunnel, pulled by the runtime (large files)

Runtime code is executed by calling the Colab frontend's own tool through the proxy.
That tool is discovered at runtime (see find_run_tool) because its name is not
defined in this repo.
"""

import base64
import hashlib
import http.server
import os
import re
import secrets
import shutil
import socketserver
import subprocess
import threading
from dataclasses import dataclass

# Base64 characters sent per cell. Real cell/message size limit is not verified.
B64_CHUNK_CHARS = 60_000
# Above this size, the HTTP staging path is used instead of base64 cells.
BASE64_MAX_BYTES = 1_000_000

RUN_TOOL_ENV = "COLAB_MCP_RUN_TOOL"
OUTPUT_BEGIN = "<<COLAB_MCP_B64_BEGIN>>"
OUTPUT_END = "<<COLAB_MCP_B64_END>>"


def chunk_b64(data: bytes, chunk_chars: int = B64_CHUNK_CHARS) -> list[str]:
    """Base64-encode data and split it into pieces of at most chunk_chars."""
    encoded = base64.b64encode(data).decode("ascii")
    if not encoded:
        return [""]
    return [encoded[i : i + chunk_chars] for i in range(0, len(encoded), chunk_chars)]


def build_upload_cells(remote_path: str, chunks: list[str]) -> list[str]:
    """Return one code cell per chunk. The first cell truncates the file."""
    cells = []
    for i, chunk in enumerate(chunks):
        mode = "wb" if i == 0 else "ab"
        cells.append(
            "import base64, os\n"
            f"_p = {remote_path!r}\n"
            "os.makedirs(os.path.dirname(os.path.abspath(_p)), exist_ok=True)\n"
            f"with open(_p, {mode!r}) as _f:\n"
            f"    _f.write(base64.b64decode({chunk!r}))\n"
            f"print('written', os.path.getsize(_p))\n"
        )
    return cells


def build_download_cell(remote_path: str) -> str:
    """Return code that prints the file as base64 between markers."""
    return (
        "import base64\n"
        f"with open({remote_path!r}, 'rb') as _f:\n"
        "    _data = base64.b64encode(_f.read()).decode('ascii')\n"
        f"print({OUTPUT_BEGIN!r})\n"
        "print(_data)\n"
        f"print({OUTPUT_END!r})\n"
    )


def build_http_pull_cell(url: str, remote_path: str, sha256: str) -> str:
    """Return code that downloads url to remote_path and verifies sha256."""
    return (
        "import hashlib, os, urllib.request\n"
        f"_p = {remote_path!r}\n"
        "os.makedirs(os.path.dirname(os.path.abspath(_p)), exist_ok=True)\n"
        f"urllib.request.urlretrieve({url!r}, _p)\n"
        "_h = hashlib.sha256(open(_p, 'rb').read()).hexdigest()\n"
        f"print('sha256 ok' if _h == {sha256!r} else 'sha256 MISMATCH ' + _h)\n"
    )


def parse_download_output(text: str) -> bytes:
    """Extract and decode the base64 payload printed by build_download_cell."""
    match = re.search(
        re.escape(OUTPUT_BEGIN) + r"\s*(.*?)\s*" + re.escape(OUTPUT_END),
        text,
        re.DOTALL,
    )
    if not match:
        raise ValueError("download markers not found in runtime output")
    return base64.b64decode(match.group(1))


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def find_run_tool(tool_names: list[str]) -> str | None:
    """Pick the frontend tool that runs code in the runtime.

    COLAB_MCP_RUN_TOOL overrides discovery. Otherwise prefer names that mention
    execute/run together with cell/code.
    """
    override = os.environ.get(RUN_TOOL_ENV)
    if override:
        return override if override in tool_names else None
    for name in tool_names:
        lower = name.lower()
        if ("execute" in lower or "run" in lower) and ("cell" in lower or "code" in lower):
            return name
    return None


@dataclass
class StagedFile:
    url_path: str
    local_path: str


class StagingServer:
    """Serves one staged file on 127.0.0.1 under a random token path.

    Optionally opens a quick tunnel with cloudflared so the runtime can reach it.
    """

    def __init__(self, file_path: str):
        self.file_path = os.path.abspath(file_path)
        self.token = secrets.token_urlsafe(16)
        self.name = os.path.basename(self.file_path)
        self.url_path = f"/{self.token}/{self.name}"
        self._httpd: socketserver.TCPServer | None = None
        self._thread: threading.Thread | None = None
        self._tunnel: subprocess.Popen | None = None
        self.public_url: str | None = None

    def start(self) -> int:
        staged = self
        served_path = self.url_path

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):  # noqa: N802
                if self.path != served_path:
                    self.send_error(404)
                    return
                self.send_response(200)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Content-Length", str(os.path.getsize(staged.file_path)))
                self.end_headers()
                with open(staged.file_path, "rb") as f:
                    shutil.copyfileobj(f, self.wfile)

            def log_message(self, *args):  # keep logs quiet
                pass

        self._httpd = socketserver.ThreadingTCPServer(("127.0.0.1", 0), Handler)
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)
        self._thread.start()
        return self._httpd.server_address[1]

    def open_tunnel(self, port: int, timeout: float = 30.0) -> str:
        exe = shutil.which("cloudflared")
        if not exe:
            raise RuntimeError("cloudflared not found on PATH; install it or use base64 mode")
        self._tunnel = subprocess.Popen(
            [exe, "tunnel", "--url", f"http://127.0.0.1:{port}", "--no-autoupdate"],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        import time

        deadline = time.monotonic() + timeout
        assert self._tunnel.stdout is not None
        while time.monotonic() < deadline:
            line = self._tunnel.stdout.readline()
            if not line:
                break
            m = re.search(r"https://[a-z0-9-]+\.trycloudflare\.com", line)
            if m:
                self.public_url = m.group(0) + self.url_path
                return self.public_url
        self.close()
        raise RuntimeError("cloudflared did not report a public URL")

    def close(self) -> None:
        if self._tunnel and self._tunnel.poll() is None:
            self._tunnel.terminate()
        if self._httpd:
            self._httpd.shutdown()
            self._httpd.server_close()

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

import io
import contextlib
import os
import urllib.request

import pytest

from colab_mcp import session, transfer


def _exec_cells(cells):
    for cell in cells:
        exec(cell, {})


def test_chunk_b64_roundtrip_and_split():
    data = os.urandom(1000)
    chunks = transfer.chunk_b64(data, chunk_chars=100)
    assert len(chunks) > 1
    assert all(len(c) <= 100 for c in chunks)
    import base64

    assert base64.b64decode("".join(chunks)) == data


def test_upload_cells_write_file(tmp_path):
    data = os.urandom(5000)
    target = str(tmp_path / "sub" / "out.bin")
    cells = transfer.build_upload_cells(target, transfer.chunk_b64(data, 1000))
    with contextlib.redirect_stdout(io.StringIO()):
        _exec_cells(cells)
    assert open(target, "rb").read() == data


def test_upload_cells_overwrite_existing(tmp_path):
    target = str(tmp_path / "x.bin")
    with open(target, "wb") as f:
        f.write(b"old content that is longer")
    cells = transfer.build_upload_cells(target, transfer.chunk_b64(b"new"))
    with contextlib.redirect_stdout(io.StringIO()):
        _exec_cells(cells)
    assert open(target, "rb").read() == b"new"


def test_download_cell_roundtrip(tmp_path):
    src = tmp_path / "in.bin"
    src.write_bytes(b"\x00\x01hello\xff")
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        exec(transfer.build_download_cell(str(src)), {})
    assert transfer.parse_download_output(out.getvalue()) == b"\x00\x01hello\xff"


def test_parse_download_output_missing_markers():
    with pytest.raises(ValueError):
        transfer.parse_download_output("no markers here")


def test_http_pull_cell_verifies_sha(tmp_path):
    served = tmp_path / "served.bin"
    served.write_bytes(b"payload")
    server = transfer.StagingServer(str(served))
    port = server.start()
    try:
        url = f"http://127.0.0.1:{port}{server.url_path}"
        digest = transfer.sha256_file(str(served))
        dest = str(tmp_path / "dest" / "got.bin")
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            exec(transfer.build_http_pull_cell(url, dest, digest), {})
        assert "sha256 ok" in out.getvalue()
        assert open(dest, "rb").read() == b"payload"

        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            exec(transfer.build_http_pull_cell(url, dest, "0" * 64), {})
        assert "MISMATCH" in out.getvalue()
    finally:
        server.close()


def test_staging_server_rejects_wrong_token(tmp_path):
    f = tmp_path / "a.txt"
    f.write_text("x")
    server = transfer.StagingServer(str(f))
    port = server.start()
    try:
        with pytest.raises(urllib.error.HTTPError) as exc:
            urllib.request.urlopen(f"http://127.0.0.1:{port}/wrong/a.txt")
        assert exc.value.code == 404
    finally:
        server.close()


def test_find_run_tool_discovery_and_override(monkeypatch):
    names = ["list_files", "execute_cell", "save_notebook"]
    monkeypatch.delenv(transfer.RUN_TOOL_ENV, raising=False)
    assert transfer.find_run_tool(names) == "execute_cell"
    assert transfer.find_run_tool(["save_notebook"]) is None
    monkeypatch.setenv(transfer.RUN_TOOL_ENV, "save_notebook")
    assert transfer.find_run_tool(names) == "save_notebook"
    monkeypatch.setenv(transfer.RUN_TOOL_ENV, "missing")
    assert transfer.find_run_tool(names) is None


def test_notebook_url():
    assert session.notebook_url(None) == session.COLAB + session.SCRATCH_PATH
    assert session.notebook_url("abc123") == session.COLAB + "/drive/abc123"
    url = "https://colab.research.google.com/drive/xyz"
    assert session.notebook_url(url) == url

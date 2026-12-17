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

"""Transfers against a fake Colab frontend that mimics the observed tool schemas.

The fake executes cell source with exec() in-process, so files land in tmp_path.
"""

import contextlib
import io
import json
import os
import sys
import traceback
from types import SimpleNamespace

import pytest

from colab_mcp import transfer

SCHEMAS = {
    "add_code_cell": {
        "type": "object",
        "properties": {
            "cellIndex": {"type": "integer"},
            "language": {"type": "string", "enum": ["python", "r", "julia"]},
            "code": {"type": "string"},
        },
        "required": ["cellIndex", "language", "code"],
    },
    "add_text_cell": {
        "type": "object",
        "properties": {"cellIndex": {"type": "integer"}, "content": {"type": "string"}},
    },
    "run_code_cell": {
        "type": "object",
        "properties": {"cellId": {"type": "string"}},
        "required": ["cellId"],
    },
    "update_cell": {
        "type": "object",
        "properties": {"cellId": {"type": "string"}, "content": {"type": "string"}},
    },
    "delete_cell": {
        "type": "object",
        "properties": {"cellId": {"type": "string"}},
    },
    "move_cell": {
        "type": "object",
        "properties": {"cellId": {"type": "string"}, "cellIndex": {"type": "integer"}},
    },
    "get_cells": {
        "type": "object",
        "properties": {
            "cellIndexStart": {"type": "integer"},
            "cellIndexEnd": {"type": "integer"},
            "includeOutputs": {"type": "boolean"},
        },
    },
}


def _text(s):
    return SimpleNamespace(
        content=[SimpleNamespace(type="text", text=s)], structured_content=None
    )


class FakeColab:
    """In-memory notebook. Options change how outputs come back."""

    def __init__(self, user_cells=2, output_style="text", run_returns_output=True):
        self.cells = [
            {"id": f"user{i}", "source": f"# user cell {i}", "outputs": ""}
            for i in range(user_cells)
        ]
        self.next_id = 0
        self.calls = []
        self.output_style = output_style
        self.run_returns_output = run_returns_output
        self.corrupt_reads = False

    def list_tools(self):
        return [SimpleNamespace(name=n, inputSchema=s) for n, s in SCHEMAS.items()]

    def _find(self, cell_id):
        for c in self.cells:
            if c["id"] == cell_id:
                return c
        raise RuntimeError(f'No cell was found with ID "{cell_id}"')

    def _exec(self, source):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            try:
                exec(source, {})
            except Exception:
                print(traceback.format_exc())
        text = out.getvalue()
        if self.corrupt_reads and "b64encode" in source and "seek" in source:
            begin = text.index("BEGIN") + len("BEGIN")
            end = text.index("COLABMCP", begin)
            n = len(transfer._decode_chunk(text[begin:end]))
            wrong = "r:" + transfer.base64.b64encode(b"B" * n).decode()
            text = text[:begin] + wrong + text[end:]
        return text

    def _wrap(self, outputs):
        if self.output_style == "json":
            # Jupyter-like outputs, JSON-encoded, stream text split in fragments.
            lines = outputs.splitlines(keepends=True)
            payload = {
                "outputs": [{"output_type": "stream", "name": "stdout", "text": lines}]
            }
            return _text(json.dumps(payload))
        if self.output_style == "structured":
            return SimpleNamespace(
                content=[], structured_content={"outputs": [outputs]}
            )
        return _text(outputs)

    async def call_tool(self, name, args):
        self.calls.append((name, dict(args)))
        if name == "add_code_cell":
            assert set(args) == {"cellIndex", "language", "code"}
            assert args["language"] == "python"
            cid = f"tmp{self.next_id}"
            self.next_id += 1
            self.cells.insert(
                args["cellIndex"], {"id": cid, "source": args["code"], "outputs": ""}
            )
            return SimpleNamespace(
                content=[
                    SimpleNamespace(type="text", text=json.dumps({"newCellId": cid}))
                ],
                structured_content={"newCellId": cid},
            )
        if name == "update_cell":
            c = self._find(args["cellId"])
            c["source"], c["outputs"] = args["content"], ""
            return _text("ok")
        if name == "run_code_cell":
            c = self._find(args["cellId"])
            c["outputs"] = self._exec(c["source"])
            return self._wrap(c["outputs"]) if self.run_returns_output else _text("")
        if name == "delete_cell":
            self.cells.remove(self._find(args["cellId"]))
            return _text("deleted")
        if name == "get_cells":
            sel = self.cells[args.get("cellIndexStart", 0) : args.get("cellIndexEnd")]
            return _text(
                json.dumps(
                    [
                        {
                            "id": c["id"],
                            "source": c["source"],
                            "outputs": c["outputs"]
                            if args.get("includeOutputs")
                            else None,
                        }
                        for c in sel
                    ]
                )
            )
        raise RuntimeError(f"unknown tool {name}")

    @property
    def temp_cells(self):
        return [c for c in self.cells if c["id"].startswith("tmp")]


async def _runner(fake):
    return await transfer.runner_from_client(
        SimpleNamespace(list_tools=_async(fake.list_tools), call_tool=fake.call_tool)
    )


def _async(fn):
    async def wrapper(*a, **k):
        return fn(*a, **k)

    return wrapper


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    for var in (
        transfer.RUN_TOOL_ENV,
        transfer.UPLOAD_CHUNK_ENV,
        transfer.DOWNLOAD_CHUNK_ENV,
        transfer.UPLOAD_MODE_ENV,
        transfer.TRANSFER_MODE_ENV,
        transfer.CELL_INDEX_ENV,
        transfer.OUTPUT_POLLS_ENV,
    ):
        monkeypatch.delenv(var, raising=False)
    # Never open a real tunnel from tests.
    monkeypatch.setenv(transfer.TRANSFER_MODE_ENV, "base64")
    monkeypatch.setattr(transfer, "OUTPUT_POLL_INTERVAL", 0)


@pytest.mark.asyncio
async def test_discovers_cell_mode_tools():
    r = await _runner(FakeColab())
    assert r.mode == "cell"
    assert r.run_tool.name == "run_code_cell"
    assert r.add_tool.name == "add_code_cell"  # not add_text_cell
    assert r.update_tool.name == "update_cell"
    assert r.delete_tool.name == "delete_cell"
    assert r.get_cells_tool.name == "get_cells"


@pytest.mark.asyncio
@pytest.mark.parametrize("style", ["text", "json", "structured"])
async def test_upload_multi_chunk_and_cleanup(tmp_path, monkeypatch, style):
    monkeypatch.setenv(transfer.UPLOAD_CHUNK_ENV, "1000")
    fake = FakeColab(output_style=style)
    src = tmp_path / "w.pt"
    data = os.urandom(5500)
    src.write_bytes(data)
    dest = tmp_path / "remote" / "w.pt"
    msg = await transfer.upload(await _runner(fake), str(src), str(dest))
    assert dest.read_bytes() == data
    assert "6 chunk(s)" in msg and "sha256 verified" in msg
    assert not (tmp_path / "remote" / "w.pt.colabmcp-part").exists()
    assert fake.temp_cells == []
    assert [c["id"] for c in fake.cells] == ["user0", "user1"]
    names = [n for n, _ in fake.calls]
    # One cell reused through update_cell, then deleted.
    assert names.count("add_code_cell") == 1
    assert names.count("delete_cell") == 1
    assert names.count("run_code_cell") == 7  # 6 chunks + verify


@pytest.mark.asyncio
async def test_upload_empty_file(tmp_path):
    fake = FakeColab()
    src = tmp_path / "e"
    src.write_bytes(b"")
    dest = tmp_path / "out" / "e"
    await transfer.upload(await _runner(fake), str(src), str(dest))
    assert dest.read_bytes() == b""
    assert fake.temp_cells == []


@pytest.mark.asyncio
async def test_upload_replaces_existing_file_only_after_verify(tmp_path, monkeypatch):
    monkeypatch.setenv(transfer.UPLOAD_CHUNK_ENV, "100")
    fake = FakeColab()
    src = tmp_path / "s"
    src.write_bytes(os.urandom(250))
    dest = tmp_path / "d"
    dest.write_bytes(b"old")
    await transfer.upload(await _runner(fake), str(src), str(dest))
    assert dest.read_bytes() == src.read_bytes()


@pytest.mark.asyncio
async def test_download_multi_chunk_verified(tmp_path, monkeypatch):
    monkeypatch.setenv(transfer.DOWNLOAD_CHUNK_ENV, "4096")
    fake = FakeColab(output_style="json")
    remote = tmp_path / "remote.bin"
    data = os.urandom(3 * 4096 + 17)
    remote.write_bytes(data)
    local = tmp_path / "local" / "got.bin"
    msg = await transfer.download(await _runner(fake), str(remote), str(local))
    assert local.read_bytes() == data
    assert "4 chunk(s)" in msg
    assert fake.temp_cells == []
    assert not os.path.exists(str(local) + ".colabmcp-part")


@pytest.mark.asyncio
async def test_download_larger_than_old_1mb_cap(tmp_path):
    fake = FakeColab()
    remote = tmp_path / "big.bin"
    data = os.urandom(1_500_000)
    remote.write_bytes(data)
    local = tmp_path / "big_local.bin"
    await transfer.download(await _runner(fake), str(remote), str(local))
    assert local.read_bytes() == data


@pytest.mark.asyncio
async def test_download_detects_corruption_and_cleans_up(tmp_path, monkeypatch):
    monkeypatch.setenv(transfer.DOWNLOAD_CHUNK_ENV, "3000")
    fake = FakeColab()
    fake.corrupt_reads = True
    remote = tmp_path / "r.bin"
    remote.write_bytes(b"A" * 9000)
    local = tmp_path / "l.bin"
    local.write_bytes(b"keep me")
    with pytest.raises(RuntimeError, match="sha256 mismatch"):
        await transfer.download(await _runner(fake), str(remote), str(local))
    assert local.read_bytes() == b"keep me"  # not overwritten
    assert not os.path.exists(str(local) + ".colabmcp-part")
    assert fake.temp_cells == []


@pytest.mark.asyncio
async def test_cell_deleted_when_runtime_raises(tmp_path):
    fake = FakeColab()
    with pytest.raises(RuntimeError, match="FileNotFoundError"):
        await transfer.download(
            await _runner(fake), str(tmp_path / "missing.bin"), str(tmp_path / "x")
        )
    assert fake.temp_cells == []
    assert ("delete_cell", {"cellId": "tmp0"}) in fake.calls


@pytest.mark.asyncio
async def test_falls_back_to_get_cells_when_run_returns_nothing(tmp_path, monkeypatch):
    monkeypatch.setenv(transfer.DOWNLOAD_CHUNK_ENV, "100")
    fake = FakeColab(run_returns_output=False)
    remote = tmp_path / "r.bin"
    remote.write_bytes(os.urandom(250))
    local = tmp_path / "l.bin"
    await transfer.download(await _runner(fake), str(remote), str(local))
    assert local.read_bytes() == remote.read_bytes()
    get = [a for n, a in fake.calls if n == "get_cells"]
    assert get and get[0] == {
        "cellIndexStart": 0,
        "cellIndexEnd": 1,
        "includeOutputs": True,
    }


@pytest.mark.asyncio
async def test_markers_not_matched_in_cell_source(tmp_path):
    """get_cells returns source too; the literal marker must not be in it."""
    m = transfer.Markers()
    code = transfer.build_read_chunk_cell(str(tmp_path / "f"), 0, 10, m)
    assert m.begin not in code and m.end not in code
    assert (
        transfer.extract_marked(json.dumps([{"source": code, "outputs": ""}]), m)
        is None
    )


@pytest.mark.asyncio
async def test_cell_index_env(tmp_path, monkeypatch):
    monkeypatch.setenv(transfer.CELL_INDEX_ENV, "2")
    fake = FakeColab()
    src = tmp_path / "s"
    src.write_bytes(b"abc")
    await transfer.upload(await _runner(fake), str(src), str(tmp_path / "d"))
    add = next(a for n, a in fake.calls if n == "add_code_cell")
    assert add["cellIndex"] == 2


@pytest.mark.asyncio
async def test_without_update_tool_adds_and_deletes_per_chunk(tmp_path, monkeypatch):
    monkeypatch.setenv(transfer.UPLOAD_CHUNK_ENV, "10")
    fake = FakeColab()
    tools = [t for t in fake.list_tools() if t.name != "update_cell"]
    runner = await transfer.runner_from_client(
        SimpleNamespace(list_tools=_async(lambda: tools), call_tool=fake.call_tool)
    )
    assert runner.update_tool is None
    src = tmp_path / "s"
    src.write_bytes(os.urandom(25))
    await transfer.upload(runner, str(src), str(tmp_path / "d"))
    assert (tmp_path / "d").read_bytes() == src.read_bytes()
    names = [n for n, _ in fake.calls]
    assert names.count("add_code_cell") == names.count("delete_cell") == 4
    assert fake.temp_cells == []


@pytest.mark.asyncio
async def test_direct_mode_run_tool_with_code_arg(tmp_path):
    calls = []

    async def call_tool(name, args):
        calls.append(name)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            exec(args["code"], {})
        return _text(out.getvalue())

    tools = [
        SimpleNamespace(
            name="execute_code",
            inputSchema={"type": "object", "properties": {"code": {"type": "string"}}},
        )
    ]
    runner = await transfer.runner_from_client(
        SimpleNamespace(list_tools=_async(lambda: tools), call_tool=call_tool)
    )
    assert runner.mode == "direct"
    src = tmp_path / "s"
    src.write_bytes(os.urandom(300))
    await transfer.upload(runner, str(src), str(tmp_path / "d"))
    await transfer.download(runner, str(tmp_path / "d"), str(tmp_path / "back"))
    assert (tmp_path / "back").read_bytes() == src.read_bytes()
    assert set(calls) == {"execute_code"}


@pytest.mark.asyncio
async def test_run_tool_override(monkeypatch):
    fake = FakeColab()
    monkeypatch.setenv(transfer.RUN_TOOL_ENV, "nope")
    with pytest.raises(RuntimeError, match="nope"):
        await _runner(fake)
    monkeypatch.setenv(transfer.RUN_TOOL_ENV, "run_code_cell")
    assert (await _runner(fake)).run_tool.name == "run_code_cell"


@pytest.mark.asyncio
async def test_cell_mode_without_add_tool_errors():
    tools = [
        SimpleNamespace(name="run_code_cell", inputSchema=SCHEMAS["run_code_cell"])
    ]
    with pytest.raises(RuntimeError, match="add-cell"):
        await transfer.runner_from_client(
            SimpleNamespace(list_tools=_async(lambda: tools), call_tool=None)
        )


@pytest.mark.asyncio
async def test_no_run_tool_errors():
    tools = [SimpleNamespace(name="get_cells", inputSchema=SCHEMAS["get_cells"])]
    with pytest.raises(RuntimeError, match="No run-code tool"):
        await transfer.runner_from_client(
            SimpleNamespace(list_tools=_async(lambda: tools), call_tool=None)
        )


def test_choose_mode(monkeypatch):
    monkeypatch.delenv(transfer.TRANSFER_MODE_ENV)
    monkeypatch.setattr(transfer, "find_tailscale", lambda: None)
    assert transfer.choose_mode(10_000_000) == "base64"
    monkeypatch.setattr(transfer, "find_tailscale", lambda: "tailscale")
    assert transfer.choose_mode(10_000_000) == "tunnel"
    assert transfer.choose_mode(10) == "base64"
    monkeypatch.setenv(transfer.UPLOAD_MODE_ENV, "base64")
    assert transfer.choose_mode(10_000_000) == "base64"
    monkeypatch.setenv(transfer.UPLOAD_MODE_ENV, "bogus")
    with pytest.raises(ValueError):
        transfer.choose_mode(1)


def test_chunk_env_validation(monkeypatch):
    monkeypatch.setenv(transfer.UPLOAD_CHUNK_ENV, "0")
    with pytest.raises(ValueError):
        transfer.upload_chunk_bytes()
    monkeypatch.setenv(transfer.UPLOAD_CHUNK_ENV, "abc")
    with pytest.raises(ValueError):
        transfer.upload_chunk_bytes()
    monkeypatch.setenv(transfer.DOWNLOAD_CHUNK_ENV, "4096")
    assert transfer.download_chunk_bytes() == 4096


def test_extract_cell_id_variants():
    assert transfer.extract_cell_id(_text('{"newCellId": "abc-1"}')) == "abc-1"
    assert (
        transfer.extract_cell_id(
            SimpleNamespace(
                content=[], structured_content={"result": {"cell_id": "x2"}}
            )
        )
        == "x2"
    )
    assert transfer.extract_cell_id(_text("Created cell. cellId: q9")) == "q9"
    assert transfer.extract_cell_id(_text("nothing")) is None


def _local_tunnel(monkeypatch):
    """Replace Funnel with the bare localhost server."""
    monkeypatch.setenv(transfer.TRANSFER_MODE_ENV, "tunnel")
    monkeypatch.setattr(
        transfer.StagingServer,
        "open_tunnel",
        lambda self, port: f"http://127.0.0.1:{port}{self.url_path}",
    )


@pytest.mark.asyncio
async def test_tunnel_both_directions(tmp_path, monkeypatch):
    _local_tunnel(monkeypatch)
    monkeypatch.setattr(transfer, "TUNNEL_PART_BYTES", 1000)
    fake = FakeColab()
    src = tmp_path / "s"
    src.write_bytes(os.urandom(2500))
    remote, back = tmp_path / "remote" / "d", tmp_path / "back"
    assert "via tunnel" in await transfer.upload(
        await _runner(fake), str(src), str(remote)
    )
    assert "via tunnel" in await transfer.download(
        await _runner(fake), str(remote), str(back)
    )
    assert back.read_bytes() == src.read_bytes()
    assert fake.temp_cells == []


@pytest.mark.asyncio
async def test_auto_falls_back_to_base64_when_tunnel_fails(tmp_path, monkeypatch):
    monkeypatch.setenv(transfer.TRANSFER_MODE_ENV, "auto")
    monkeypatch.setattr(transfer, "find_tailscale", lambda: "tailscale")
    monkeypatch.setattr(transfer, "BASE64_MAX_BYTES", 10)

    def boom(self, port):
        raise RuntimeError("no tunnel")

    monkeypatch.setattr(transfer.StagingServer, "open_tunnel", boom)
    src = tmp_path / "s"
    src.write_bytes(os.urandom(100))
    remote, back = tmp_path / "d", tmp_path / "back"
    fake = FakeColab()
    up = await transfer.upload(await _runner(fake), str(src), str(remote))
    down = await transfer.download(await _runner(fake), str(remote), str(back))
    assert "no tunnel" in up and "no tunnel" in down
    assert back.read_bytes() == src.read_bytes()


@pytest.mark.asyncio
async def test_oversized_chunk_is_retried_smaller(tmp_path, monkeypatch):
    monkeypatch.setattr(transfer, "MIN_CHUNK_BYTES", 100)

    class Limited(FakeColab):
        async def call_tool(self, name, args):
            if len(args.get("code", args.get("content", ""))) > 1500:
                raise RuntimeError("cell too large")
            return await super().call_tool(name, args)

        def _exec(self, source):
            out = super()._exec(source)
            return "Error: output too large" if len(out) > 1500 else out

    fake = Limited()
    src = tmp_path / "s"
    src.write_bytes(os.urandom(5000))
    remote, back = tmp_path / "d", tmp_path / "back"
    await transfer.upload(await _runner(fake), str(src), str(remote))
    await transfer.download(await _runner(fake), str(remote), str(back))
    assert back.read_bytes() == src.read_bytes()
    assert fake.temp_cells == []


@pytest.mark.asyncio
async def test_compressible_data_sends_less(tmp_path):
    fake = FakeColab()
    src = tmp_path / "s"
    src.write_bytes(b"abcd" * 100_000)
    remote, back = tmp_path / "d", tmp_path / "back"
    await transfer.upload(await _runner(fake), str(src), str(remote))
    await transfer.download(await _runner(fake), str(remote), str(back))
    assert back.read_bytes() == src.read_bytes()
    sent = [a.get("code", a.get("content", "")) for _, a in fake.calls]
    assert max(map(len, sent)) < 20_000


def test_receiving_server_rejects_bad_requests(tmp_path):
    import urllib.error
    import urllib.request

    server = transfer.StagingServer(str(tmp_path / "p"), receive_size=4)
    base = f"http://127.0.0.1:{server.start()}"
    try:
        for url, data, method in [
            (base + "/wrong?offset=0", b"ab", "PUT"),
            (base + server.url_path + "?offset=3", b"ab", "PUT"),
            (base + server.url_path, None, "GET"),
        ]:
            with pytest.raises(urllib.error.HTTPError):
                urllib.request.urlopen(
                    urllib.request.Request(url, data=data, method=method)
                )
        assert (tmp_path / "p").read_bytes() == b""
    finally:
        server.close()


@pytest.mark.asyncio
async def test_tunnel_handles_awkward_file_names(tmp_path, monkeypatch):
    _local_tunnel(monkeypatch)
    src = tmp_path / "a\u00f1o #1.bin"
    src.write_bytes(os.urandom(100))
    remote, back = tmp_path / "r m.bin", tmp_path / "b\u00e4ck #2.bin"
    fake = FakeColab()
    up = await transfer.upload(await _runner(fake), str(src), str(remote))
    down = await transfer.download(await _runner(fake), str(remote), str(back))
    assert "via tunnel" in up and "via tunnel" in down
    assert back.read_bytes() == src.read_bytes()


@pytest.mark.asyncio
async def test_long_cell_is_polled_past_the_poll_count(tmp_path):
    class Slow(FakeColab):
        reads = 0

        async def call_tool(self, name, args):
            res = await super().call_tool(name, args)
            if name == "get_cells":
                self.reads += 1
                if self.reads < 20:
                    return _text("[]")
            return res

    runner = await _runner(Slow(run_returns_output=False))
    m = transfer.Markers()
    async with runner.session() as run:
        assert await run(m.print_stmt("1"), m, wait=30) == "1"


def _fake_tailscale(monkeypatch, funnel_output, state="Running"):
    """Make tailscale a Python one-liner that prints funnel_output."""
    real_popen = transfer.subprocess.Popen
    commands = []

    def popen(cmd, **kwargs):
        commands.append(cmd)
        code = f"import time; print({funnel_output!r}, flush=True); time.sleep(30)"
        return real_popen([sys.executable, "-c", code], **kwargs)

    status = json.dumps({"BackendState": state, "Self": {"DNSName": "pc.x.ts.net."}})
    monkeypatch.setattr(transfer, "find_tailscale", lambda: "tailscale")
    monkeypatch.setattr(
        transfer.subprocess,
        "run",
        lambda *a, **k: SimpleNamespace(stdout=status),
    )
    monkeypatch.setattr(transfer.subprocess, "Popen", popen)
    return commands


def test_funnel_url_and_cleanup(tmp_path, monkeypatch):
    commands = _fake_tailscale(
        monkeypatch, "Available on the internet:\nPress Ctrl+C to exit."
    )
    server = transfer.StagingServer(str(tmp_path / "f"))
    url = server.open_tunnel(1234)
    assert url == f"https://pc.x.ts.net:8443{server.url_path}"
    assert commands == [
        ["tailscale", "funnel", "--https=8443", "http://127.0.0.1:1234"]
    ]
    server.close()
    assert server._tunnel.poll() is not None


@pytest.mark.parametrize(
    "output,state,message",
    [
        ("To enable, visit: https://login.tailscale.com/f/funnel", "Running", "enable"),
        ("", "NeedsLogin", "tailscale up"),
    ],
)
def test_funnel_setup_errors(tmp_path, monkeypatch, output, state, message):
    _fake_tailscale(monkeypatch, output, state)
    server = transfer.StagingServer(str(tmp_path / "f"))
    with pytest.raises(RuntimeError, match=message):
        server.open_tunnel(1234)

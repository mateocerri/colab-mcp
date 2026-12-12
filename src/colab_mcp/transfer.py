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
- base64 through notebook cells, in chunks (any size, no network setup needed)
- HTTP staging on localhost, exposed through a tunnel, pulled by the runtime
  (optional, needs cloudflared)

Runtime code is executed by calling the Colab frontend's own tools through the proxy.
Those tools are discovered at runtime (see CellRunner.from_tools) because their names
are not defined in this repo. The frontend observed so far exposes
add_code_cell(cellIndex, language, code) -> {"newCellId": ...},
run_code_cell(cellId), update_cell(cellId, content), delete_cell(cellId) and
get_cells(cellIndexStart, cellIndexEnd, includeOutputs).
"""

import asyncio
import base64
import contextlib
import hashlib
import json
import logging
import os
import re
import secrets
import shutil
import subprocess
import threading
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

# Kept for compatibility: files above this size may use the tunnel in "auto" mode.
BASE64_MAX_BYTES = 1_000_000
# Base64 characters per chunk for chunk_b64 (legacy helper).
B64_CHUNK_CHARS = 60_000

# Raw bytes moved per notebook cell. The cell/output/websocket size limits of the
# Colab frontend are not documented; 192 KiB raw is ~256K base64 characters, well
# below the 1 MiB default websocket frame limit even if the output is echoed twice.
DEFAULT_CHUNK_BYTES = 192 * 1024
UPLOAD_CHUNK_ENV = "COLAB_MCP_UPLOAD_CHUNK_BYTES"
DOWNLOAD_CHUNK_ENV = "COLAB_MCP_DOWNLOAD_CHUNK_BYTES"
# auto (default): tunnel if cloudflared is on PATH and the file is > BASE64_MAX_BYTES,
# base64 otherwise. base64: always cells. tunnel: always cloudflared.
UPLOAD_MODE_ENV = "COLAB_MCP_UPLOAD_MODE"
# Where temporary transfer cells are inserted. 0 is always a valid index.
CELL_INDEX_ENV = "COLAB_MCP_CELL_INDEX"
# How many times to re-read a cell's outputs via get_cells when run_code_cell
# returned no marked output (e.g. it returned before the cell finished).
OUTPUT_POLLS_ENV = "COLAB_MCP_OUTPUT_POLLS"
OUTPUT_POLL_INTERVAL = 1.0

RUN_TOOL_ENV = "COLAB_MCP_RUN_TOOL"
OUTPUT_BEGIN = "<<COLAB_MCP_B64_BEGIN>>"
OUTPUT_END = "<<COLAB_MCP_B64_END>>"

logger = logging.getLogger(__name__)


def _env_int(name: str, default: int, minimum: int = 1) -> int:
    raw = os.environ.get(name)
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError:
        raise ValueError(f"{name} must be an integer, got {raw!r}")
    if value < minimum:
        raise ValueError(f"{name} must be >= {minimum}, got {value}")
    return value


def upload_chunk_bytes() -> int:
    return _env_int(UPLOAD_CHUNK_ENV, DEFAULT_CHUNK_BYTES)


def download_chunk_bytes() -> int:
    return _env_int(DOWNLOAD_CHUNK_ENV, DEFAULT_CHUNK_BYTES)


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


def build_http_pull_cell(
    url: str, remote_path: str, sha256: str, markers: "Markers | None" = None
) -> str:
    """Return code that downloads url to remote_path and verifies sha256."""
    code = (
        "import hashlib, os, urllib.request\n"
        f"_p = {remote_path!r}\n"
        "os.makedirs(os.path.dirname(os.path.abspath(_p)), exist_ok=True)\n"
        f"urllib.request.urlretrieve({url!r}, _p)\n"
        "_h = hashlib.sha256(open(_p, 'rb').read()).hexdigest()\n"
        f"print('sha256 ok' if _h == {sha256!r} else 'sha256 MISMATCH ' + _h)\n"
    )
    if markers is not None:
        code += markers.print_stmt("_h")
    return code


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
        if ("execute" in lower or "run" in lower) and (
            "cell" in lower or "code" in lower
        ):
            return name
    return None


# --- marked output -----------------------------------------------------------


@dataclass(frozen=True)
class Markers:
    """Per-call output markers.

    Payloads printed between markers must use only characters that survive JSON
    or HTML escaping unchanged (base64, digits, hex, ':').

    The cell source builds each marker by concatenation, so the literal marker never
    appears in the source. That matters when outputs are read back through
    get_cells, which may also return the source.
    """

    nonce: str = field(default_factory=lambda: secrets.token_hex(6))

    @property
    def begin(self) -> str:
        return f"COLABMCP{self.nonce}BEGIN"

    @property
    def end(self) -> str:
        return f"COLABMCP{self.nonce}END"

    def print_stmt(self, expr: str) -> str:
        n = self.nonce
        return (
            f"print('COLABMCP' + {n!r} + 'BEGIN' + str({expr}) + "
            f"'COLABMCP' + {n!r} + 'END', flush=True)\n"
        )


def _walk_strings(obj: Any, out: list[str]) -> None:
    if isinstance(obj, str):
        out.append(obj)
        stripped = obj.strip()
        if stripped[:1] in "[{" and len(stripped) > 1:
            with contextlib.suppress(ValueError):
                _walk_strings(json.loads(stripped), out)
    elif isinstance(obj, dict):
        for v in obj.values():
            _walk_strings(v, out)
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            _walk_strings(v, out)


def extract_marked(text: str, markers: Markers) -> str | None:
    """Return the payload between markers, or None.

    Looks in the raw text first, then in every string found by decoding JSON in
    the text (outputs may come back as JSON with escaped content, or as a list of
    stream fragments, which are also tried concatenated).
    """
    pattern = re.compile(
        re.escape(markers.begin) + r"(.*?)" + re.escape(markers.end), re.DOTALL
    )
    m = pattern.search(text)
    if m:
        return m.group(1)
    strings: list[str] = []
    _walk_strings(text, strings)
    for s in strings:
        m = pattern.search(s)
        if m:
            return m.group(1)
    m = pattern.search("".join(strings))
    if m:
        return m.group(1)
    return None


def result_text(result: Any) -> str:
    """Flatten an MCP tool result (fastmcp CallToolResult or mcp CallToolResult)."""
    if result is None:
        return ""
    if isinstance(result, str):
        return result
    parts = [
        getattr(c, "text", "") or "" for c in (getattr(result, "content", None) or [])
    ]
    structured = getattr(result, "structured_content", None)
    if structured is None:
        structured = getattr(result, "structuredContent", None)
    if structured is not None:
        with contextlib.suppress(TypeError, ValueError):
            parts.append(json.dumps(structured))
    return "\n".join(p for p in parts if p)


def _find_key(obj: Any, pattern: re.Pattern) -> Any:
    if isinstance(obj, dict):
        for k, v in obj.items():
            if pattern.search(str(k).replace("_", "")) and isinstance(v, (str, int)):
                return v
        for v in obj.values():
            found = _find_key(v, pattern)
            if found is not None:
                return found
    elif isinstance(obj, list):
        for v in obj:
            found = _find_key(v, pattern)
            if found is not None:
                return found
    return None


_CELL_ID_KEY = re.compile(r"cellid$|^id$", re.IGNORECASE)


def extract_cell_id(result: Any) -> str | None:
    """Find the id of a newly created cell in an add-cell result."""
    candidates: list[Any] = []
    structured = getattr(result, "structured_content", None)
    if structured is None:
        structured = getattr(result, "structuredContent", None)
    if structured is not None:
        candidates.append(structured)
    for c in getattr(result, "content", None) or []:
        text = getattr(c, "text", None)
        if not text:
            continue
        with contextlib.suppress(ValueError):
            candidates.append(json.loads(text))
    for cand in candidates:
        found = _find_key(cand, _CELL_ID_KEY)
        if found is not None:
            return str(found)
    text = result_text(result)
    m = re.search(r"cell_?id\"?\s*[:=]\s*\"?([\w\-]+)", text, re.IGNORECASE)
    if m:
        return m.group(1)
    return None


# --- tool discovery ----------------------------------------------------------


@dataclass
class ToolInfo:
    name: str
    schema: dict

    @property
    def props(self) -> dict:
        return (self.schema or {}).get("properties", {}) or {}

    @property
    def required(self) -> list[str]:
        return list((self.schema or {}).get("required", []) or [])

    def prop(self, pattern: str, types: tuple[str, ...] | None = None) -> str | None:
        rx = re.compile(pattern, re.IGNORECASE)
        for k, v in self.props.items():
            if not rx.search(k.replace("_", "")):
                continue
            if types and (v or {}).get("type") not in types:
                continue
            return k
        return None


_ID = r"cellid$|^id$"
_CODE = r"^(code|source|content|text|cellcontent|newcontent)$"
_INT = ("integer", "number")


def _code_prop(tool: ToolInfo) -> str | None:
    return tool.prop(_CODE, ("string",))


def _id_prop(tool: ToolInfo) -> str | None:
    return tool.prop(_ID, ("string",)) or tool.prop(_ID)


def _match(
    names: list[str], verbs: tuple[str, ...], nouns: tuple[str, ...]
) -> list[str]:
    out = []
    for n in names:
        low = n.lower()
        if any(v in low for v in verbs) and any(o in low for o in nouns):
            out.append(n)
    return out


class CellRunner:
    """Runs Python source in the Colab runtime through the frontend's tools.

    Two modes, chosen from the tools' input schemas:
    - direct: the run tool accepts the source itself (a "code"-like string argument)
    - cell: the run tool takes a cell id. A temporary code cell is added, run,
      reused for the next chunk (update tool) and deleted at the end, also on failure.
    """

    def __init__(
        self,
        call_tool: Callable[[str, dict], Awaitable[Any]],
        run: ToolInfo,
        add: ToolInfo | None = None,
        update: ToolInfo | None = None,
        delete: ToolInfo | None = None,
        get_cells: ToolInfo | None = None,
    ):
        self._call = call_tool
        self.run_tool = run
        self.add_tool = add
        self.update_tool = update
        self.delete_tool = delete
        self.get_cells_tool = get_cells
        self.mode = "cell" if _id_prop(run) and not _code_prop(run) else "direct"
        if self.mode == "direct" and not _code_prop(run):
            # Unknown shape: fall back to the first string argument.
            if not any((v or {}).get("type") == "string" for v in run.props.values()):
                raise RuntimeError(
                    f"run tool {run.name!r} takes neither a cell id nor source code: "
                    f"{json.dumps(run.schema)[:300]}"
                )
        if self.mode == "cell" and add is None:
            raise RuntimeError(
                f"run tool {run.name!r} needs a cell id, but no add-cell tool was found"
            )
        self.cell_index = _env_int(CELL_INDEX_ENV, 0, minimum=0)
        self.output_polls = _env_int(OUTPUT_POLLS_ENV, 5, minimum=0)

    @classmethod
    def from_tools(
        cls, tools: list[ToolInfo], call_tool: Callable[[str, dict], Awaitable[Any]]
    ) -> "CellRunner":
        by_name = {t.name: t for t in tools}
        names = list(by_name)
        override = os.environ.get(RUN_TOOL_ENV)
        if override:
            if override not in by_name:
                raise RuntimeError(
                    f"{RUN_TOOL_ENV}={override!r} is not a frontend tool. "
                    "Available: " + ", ".join(names)
                )
            run_name = override
        else:
            run_candidates = _match(names, ("run", "execute", "exec"), ("cell", "code"))
            # Prefer tools that act on a cell id (they execute existing cells) or code.
            run_candidates.sort(
                key=lambda n: (
                    _id_prop(by_name[n]) is None and _code_prop(by_name[n]) is None
                )
            )
            if not run_candidates:
                raise RuntimeError(
                    "No run-code tool found in the Colab frontend. Set "
                    f"{RUN_TOOL_ENV} to its name. Available: " + ", ".join(names)
                )
            run_name = run_candidates[0]

        def pick(verbs, nouns, need_code=False, need_id=False, prefer="code"):
            cands = [n for n in _match(names, verbs, nouns) if n != run_name]
            cands = [
                n
                for n in cands
                if (not need_code or _code_prop(by_name[n]))
                and (not need_id or _id_prop(by_name[n]))
            ]
            cands.sort(key=lambda n: prefer not in n.lower())
            return by_name[cands[0]] if cands else None

        return cls(
            call_tool,
            run=by_name[run_name],
            add=pick(("add", "create", "insert"), ("cell",), need_code=True),
            update=pick(
                ("update", "edit", "set", "modify"),
                ("cell",),
                need_code=True,
                need_id=True,
            ),
            delete=pick(("delete", "remove"), ("cell",), need_id=True),
            get_cells=pick(("get", "list", "read"), ("cells",), prefer="get"),
        )

    # -- cell helpers --

    def _add_args(self, code: str) -> dict:
        t = self.add_tool
        assert t is not None
        args: dict[str, Any] = {_code_prop(t): code}
        idx = t.prop(r"index|position", _INT) or t.prop(r"index|position")
        if idx:
            args[idx] = self.cell_index
        lang = t.prop(r"lang")
        if lang:
            enum = (t.props[lang] or {}).get("enum") or []
            args[lang] = "python" if not enum or "python" in enum else enum[0]
        kind = t.prop(r"^(celltype|type)$", ("string",))
        if kind and kind in t.required:
            args[kind] = "code"
        return args

    async def _add_cell(self, code: str) -> str:
        res = await self._call(self.add_tool.name, self._add_args(code))
        cell_id = extract_cell_id(res)
        if not cell_id:
            raise RuntimeError(
                f"{self.add_tool.name} did not return a cell id: {result_text(res)[:300]}"
            )
        return cell_id

    async def _delete_cell(self, cell_id: str) -> None:
        if self.delete_tool is None:
            logger.warning(
                "no delete-cell tool; temporary cell %s left in notebook", cell_id
            )
            return
        try:
            await self._call(
                self.delete_tool.name, {_id_prop(self.delete_tool): cell_id}
            )
        except Exception as exc:  # cleanup must not hide the real error
            logger.warning("could not delete temporary cell %s: %s", cell_id, exc)

    async def _run_cell(self, cell_id: str) -> str:
        res = await self._call(self.run_tool.name, {_id_prop(self.run_tool): cell_id})
        return result_text(res)

    async def _read_outputs(self) -> str:
        t = self.get_cells_tool
        if t is None:
            return ""
        args: dict[str, Any] = {}
        start = t.prop(r"start", _INT)
        end = t.prop(r"end", _INT)
        if start:
            args[start] = self.cell_index
        if end:
            args[end] = self.cell_index + 1
        out = t.prop(r"output")
        if out:
            args[out] = True
        return result_text(await self._call(t.name, args))

    @contextlib.asynccontextmanager
    async def session(self):
        """Yield an async run(code, markers) -> payload function.

        In cell mode one temporary cell is created lazily, reused while the update
        tool is available, and deleted when the block exits (also on errors).
        """
        state: dict[str, str | None] = {"cell": None}

        async def run(code: str, markers: Markers) -> str:
            if self.mode == "direct":
                t = self.run_tool
                arg = _code_prop(t) or next(
                    k for k, v in t.props.items() if (v or {}).get("type") == "string"
                )
                text = result_text(await self._call(t.name, {arg: code}))
                payload = extract_marked(text, markers)
                if payload is None:
                    raise RuntimeError(_no_result(text))
                return payload

            if state["cell"] is not None and self.update_tool is not None:
                u = self.update_tool
                await self._call(
                    u.name, {_id_prop(u): state["cell"], _code_prop(u): code}
                )
            else:
                if state["cell"] is not None:
                    old, state["cell"] = state["cell"], None
                    await self._delete_cell(old)
                state["cell"] = await self._add_cell(code)
            run_text = await self._run_cell(state["cell"])
            payload = extract_marked(run_text, markers)
            # A traceback in the run output means the cell failed: do not poll.
            failed = "Traceback" in run_text or "Error" in run_text
            polls, text = 0, run_text
            while (
                payload is None
                and not failed
                and self.get_cells_tool is not None
                and polls < self.output_polls
            ):
                if polls:
                    await asyncio.sleep(OUTPUT_POLL_INTERVAL)
                polls += 1
                text = await self._read_outputs()
                payload = extract_marked(text, markers)
            if payload is None:
                raise RuntimeError(_no_result(run_text.strip() or text))
            return payload

        try:
            yield run
        finally:
            if state["cell"] is not None:
                await self._delete_cell(state["cell"])


def _no_result(text: str) -> str:
    # Tracebacks end with the exception line, so keep the tail.
    text = text.strip()
    shown = text if len(text) <= 800 else "..." + text[-800:]
    return f"runtime output has no result: {shown}"


async def runner_from_client(client: Any) -> CellRunner:
    """Build a CellRunner from a fastmcp Client connected to the Colab frontend."""
    tools = await client.list_tools()
    infos = [ToolInfo(t.name, getattr(t, "inputSchema", None) or {}) for t in tools]
    return CellRunner.from_tools(infos, client.call_tool)


# --- transfers ---------------------------------------------------------------


def build_upload_chunk_cell(
    part_path: str, b64: str, first: bool, markers: Markers
) -> str:
    mode = "wb" if first else "ab"
    return (
        "import base64 as _b, os as _o\n"
        f"_p = {part_path!r}\n"
        "_o.makedirs(_o.path.dirname(_o.path.abspath(_p)), exist_ok=True)\n"
        f"with open(_p, {mode!r}) as _f:\n"
        f"    _f.write(_b.b64decode({b64!r}))\n"
        + markers.print_stmt("_o.path.getsize(_p)")
    )


def build_upload_finish_cell(
    part_path: str, remote_path: str, sha256: str, markers: Markers
) -> str:
    return (
        "import hashlib as _hl, os as _o\n"
        f"_p, _d = {part_path!r}, {remote_path!r}\n"
        "_h = _hl.sha256()\n"
        "with open(_p, 'rb') as _f:\n"
        "    for _blk in iter(lambda: _f.read(1 << 20), b''):\n"
        "        _h.update(_blk)\n"
        "_h = _h.hexdigest()\n"
        f"if _h == {sha256!r}:\n"
        "    _o.replace(_p, _d)\n"
        "else:\n"
        "    _o.remove(_p)\n" + markers.print_stmt("_h")
    )


def build_stat_cell(remote_path: str, markers: Markers) -> str:
    return (
        "import hashlib as _hl, os as _o\n"
        f"_p = {remote_path!r}\n"
        "_h = _hl.sha256()\n"
        "with open(_p, 'rb') as _f:\n"
        "    for _blk in iter(lambda: _f.read(1 << 20), b''):\n"
        "        _h.update(_blk)\n"
        # size:sha256 has no characters that JSON or HTML would escape.
        "_r = '%d:%s' % (_o.path.getsize(_p), _h.hexdigest())\n"
        + markers.print_stmt("_r")
    )


def build_read_chunk_cell(
    remote_path: str, offset: int, length: int, markers: Markers
) -> str:
    return (
        "import base64 as _b\n"
        f"with open({remote_path!r}, 'rb') as _f:\n"
        f"    _f.seek({offset})\n"
        f"    _r = _b.b64encode(_f.read({length})).decode('ascii')\n"
        + markers.print_stmt("_r")
    )


def _clean_b64(payload: str) -> bytes:
    return base64.b64decode(re.sub(r"\s+", "", payload), validate=True)


async def upload_base64(
    runner: CellRunner,
    local_path: str,
    remote_path: str,
    chunk_bytes: int | None = None,
) -> str:
    """Upload in chunks through notebook cells, then verify sha256 in the runtime."""
    chunk_bytes = chunk_bytes or upload_chunk_bytes()
    size = os.path.getsize(local_path)
    digest = sha256_file(local_path)
    part = remote_path + ".colabmcp-part"
    sent = 0
    async with runner.session() as run:
        with open(local_path, "rb") as f:
            first = True
            while first or sent < size:
                block = f.read(chunk_bytes)
                b64 = base64.b64encode(block).decode("ascii")
                m = Markers()
                written = await run(build_upload_chunk_cell(part, b64, first, m), m)
                sent += len(block)
                if int(written.strip()) != sent:
                    raise RuntimeError(
                        f"runtime has {written.strip()} bytes after chunk, expected {sent}"
                    )
                first = False
        m = Markers()
        remote_hash = (
            await run(build_upload_finish_cell(part, remote_path, digest, m), m)
        ).strip()
    if remote_hash != digest:
        raise RuntimeError(
            f"sha256 mismatch after upload: local {digest}, runtime {remote_hash}"
        )
    chunks = max(1, -(-size // chunk_bytes))
    return f"uploaded {size} bytes via base64 in {chunks} chunk(s) to {remote_path} (sha256 verified)"


async def upload_tunnel(runner: CellRunner, local_path: str, remote_path: str) -> str:
    size = os.path.getsize(local_path)
    server = StagingServer(local_path)
    port = server.start()
    try:
        url = server.open_tunnel(port)
        digest = sha256_file(local_path)
        m = Markers()
        async with runner.session() as run:
            remote_hash = (
                await run(build_http_pull_cell(url, remote_path, digest, m), m)
            ).strip()
        if remote_hash != digest:
            raise RuntimeError(
                f"runtime pull failed: sha256 {remote_hash}, expected {digest}"
            )
        return f"uploaded {size} bytes via tunnel to {remote_path} (sha256 verified)"
    finally:
        server.close()


def choose_upload_mode(size: int) -> str:
    mode = (os.environ.get(UPLOAD_MODE_ENV) or "auto").lower()
    if mode not in ("auto", "base64", "tunnel"):
        raise ValueError(
            f"{UPLOAD_MODE_ENV} must be auto, base64 or tunnel, got {mode!r}"
        )
    if mode == "auto":
        return (
            "tunnel"
            if size > BASE64_MAX_BYTES and shutil.which("cloudflared")
            else "base64"
        )
    return mode


async def upload(runner: CellRunner, local_path: str, remote_path: str) -> str:
    local_path = os.path.abspath(local_path)
    if choose_upload_mode(os.path.getsize(local_path)) == "tunnel":
        return await upload_tunnel(runner, local_path, remote_path)
    return await upload_base64(runner, local_path, remote_path)


async def download(
    runner: CellRunner,
    remote_path: str,
    local_path: str,
    chunk_bytes: int | None = None,
) -> str:
    """Download in chunks through cell outputs, verify sha256, then move into place."""
    chunk_bytes = chunk_bytes or download_chunk_bytes()
    local_path = os.path.abspath(local_path)
    os.makedirs(os.path.dirname(local_path), exist_ok=True)
    part = local_path + ".colabmcp-part"
    h = hashlib.sha256()
    try:
        async with runner.session() as run:
            m = Markers()
            size_s, expected = (
                (await run(build_stat_cell(remote_path, m), m)).strip().split(":")
            )
            size = int(size_s)
            got = 0
            with open(part, "wb") as f:
                while got < size:
                    m = Markers()
                    n = min(chunk_bytes, size - got)
                    data = _clean_b64(
                        await run(build_read_chunk_cell(remote_path, got, n, m), m)
                    )
                    if len(data) != n:
                        raise RuntimeError(
                            f"chunk at {got}: got {len(data)} bytes, expected {n}"
                        )
                    f.write(data)
                    h.update(data)
                    got += n
        if h.hexdigest() != expected:
            raise RuntimeError(
                f"sha256 mismatch after download: runtime {expected}, local {h.hexdigest()}"
            )
        os.replace(part, local_path)
    finally:
        with contextlib.suppress(FileNotFoundError):
            os.remove(part)
    chunks = max(1, -(-size // chunk_bytes))
    return f"downloaded {size} bytes in {chunks} chunk(s) to {local_path} (sha256 verified)"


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
        self._httpd = None
        self._thread: threading.Thread | None = None
        self._tunnel: subprocess.Popen | None = None
        self.public_url: str | None = None

    def start(self) -> int:
        # Imported here: only needed for the optional tunnel path.
        import http.server
        import socketserver

        staged = self
        served_path = self.url_path

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):  # noqa: N802
                if self.path != served_path:
                    self.send_error(404)
                    return
                self.send_response(200)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header(
                    "Content-Length", str(os.path.getsize(staged.file_path))
                )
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
            raise RuntimeError(
                "cloudflared not found on PATH; install it or use base64 mode"
            )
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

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

Two paths, for both directions:
- HTTP server on localhost published with Tailscale Funnel: the runtime pulls
  (upload) or pushes (download) the file. Fast; needs a signed-in Tailscale.
- base64 through notebook cells, in compressed chunks (no network setup needed)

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
import time
import zlib
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

# Kept for compatibility: files above this size may use the tunnel in "auto" mode.
BASE64_MAX_BYTES = 1_000_000
# Base64 characters per chunk for chunk_b64 (legacy helper).
B64_CHUNK_CHARS = 60_000

# Raw bytes moved per notebook cell. Every cell costs several round trips to the
# browser, so bigger is faster. The frontend's size limits are not documented: a
# chunk that fails is retried at half the size, down to MIN_CHUNK_BYTES.
DEFAULT_CHUNK_BYTES = 1024 * 1024
MIN_CHUNK_BYTES = 64 * 1024
# Downloads are pushed in parts, which bounds the memory used in the runtime.
TUNNEL_PART_BYTES = 50 * 1024 * 1024
# Funnel only listens on 443, 8443 or 10000. 8443 is the less likely to be in use.
FUNNEL_PORT_ENV = "COLAB_MCP_FUNNEL_PORT"
DEFAULT_FUNNEL_PORT = 8443
UPLOAD_CHUNK_ENV = "COLAB_MCP_UPLOAD_CHUNK_BYTES"
DOWNLOAD_CHUNK_ENV = "COLAB_MCP_DOWNLOAD_CHUNK_BYTES"
# Applies to uploads and downloads. auto (default): Funnel if Tailscale is installed
# and the file is > BASE64_MAX_BYTES, falling back to base64 if it fails.
# base64: always cells. funnel: always Funnel, no fallback.
UPLOAD_MODE_ENV = "COLAB_MCP_UPLOAD_MODE"
TRANSFER_MODE_ENV = "COLAB_MCP_TRANSFER_MODE"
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


# A new quick tunnel hostname can take a few seconds to resolve.
_RETRY_DEF = (
    "def _retry(_fn, _n=12):\n"
    "    for _i in range(_n):\n"
    "        try:\n"
    "            return _fn()\n"
    "        except OSError:\n"
    "            if _i == _n - 1:\n"
    "                raise\n"
    "            _t.sleep(min(2 ** _i, 5))\n"
)


def build_http_pull_cell(
    url: str, remote_path: str, sha256: str, markers: "Markers | None" = None
) -> str:
    """Return code that downloads url and moves it to remote_path if sha256 matches."""
    code = (
        "import hashlib, os, time as _t, urllib.request\n"
        + _RETRY_DEF
        + f"_p = {remote_path!r}\n"
        "_tmp = _p + '.colabmcp-part'\n"
        "os.makedirs(os.path.dirname(os.path.abspath(_p)), exist_ok=True)\n"
        f"_retry(lambda: urllib.request.urlretrieve({url!r}, _tmp))\n"
        "_h = hashlib.sha256()\n"
        "with open(_tmp, 'rb') as _f:\n"
        "    for _blk in iter(lambda: _f.read(1 << 20), b''):\n"
        "        _h.update(_blk)\n"
        "_h = _h.hexdigest()\n"
        f"if _h == {sha256!r}:\n"
        "    os.replace(_tmp, _p)\n"
        "else:\n"
        "    os.remove(_tmp)\n"
        f"print('sha256 ok' if _h == {sha256!r} else 'sha256 MISMATCH ' + _h)\n"
    )
    if markers is not None:
        code += markers.print_stmt("_h")
    return code


def build_http_push_cell(
    url: str, remote_path: str, size: int, markers: "Markers"
) -> str:
    """Return code that PUTs remote_path to url in parts of TUNNEL_PART_BYTES."""
    return (
        "import time as _t, urllib.request as _u\n"
        + _RETRY_DEF
        + f"with open({remote_path!r}, 'rb') as _f:\n"
        f"    for _off in range(0, {size}, {TUNNEL_PART_BYTES}):\n"
        f"        _f.seek(_off)\n"
        f"        _d = _f.read({TUNNEL_PART_BYTES})\n"
        f"        _q = _u.Request({url!r} + '?offset=%d' % _off, data=_d, method='PUT',\n"
        "                        headers={'Content-Type': 'application/octet-stream'})\n"
        "        _retry(lambda: _u.urlopen(_q, timeout=600).read())\n"
        + markers.print_stmt(str(size))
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

        async def run(code: str, markers: Markers, wait: float = 0) -> str:
            # wait: seconds to keep polling a cell that is still running.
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
            deadline = time.monotonic() + wait
            while (
                payload is None
                and not failed
                and self.get_cells_tool is not None
                and (polls < self.output_polls or time.monotonic() < deadline)
            ):
                if polls:
                    await asyncio.sleep(OUTPUT_POLL_INTERVAL)
                polls += 1
                text = await self._read_outputs()
                payload = extract_marked(text, markers)
                # Cell sources never contain this word, so it is a real failure.
                failed = "Traceback" in text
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


def _tunnel_wait(size: int) -> float:
    """How long a tunnel cell may run: a minute plus the time at 200 KB/s."""
    return 60 + size / 200_000


def find_tailscale() -> str | None:
    found = shutil.which("tailscale")
    if found:
        return found
    # The server's PATH may predate the installation.
    for path in (
        r"C:\Program Files\Tailscale\tailscale.exe",
        "/Applications/Tailscale.app/Contents/MacOS/Tailscale",
    ):
        if os.path.isfile(path):
            return path
    return None


def _tailscale_host(exe: str) -> str:
    """Return this machine's public ts.net name."""
    res = subprocess.run(
        [exe, "status", "--json"],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        encoding="utf-8",
        errors="replace",
        timeout=15,
    )
    try:
        status = json.loads(res.stdout)
    except ValueError:
        status = {}
    host = (status.get("Self") or {}).get("DNSName", "").rstrip(".")
    if status.get("BackendState") != "Running" or not host:
        raise RuntimeError("Tailscale is not connected: run `tailscale up` once")
    return host


def _pack(data: bytes) -> tuple[bool, bytes]:
    """Deflate data when that saves at least 10%."""
    packed = zlib.compress(data, 1)
    if len(packed) < len(data) * 0.9:
        return True, packed
    return False, data


def build_upload_chunk_cell(
    part_path: str, block: bytes, offset: int, markers: Markers
) -> str:
    """Write block at offset. Truncates there first, so a retry is safe."""
    compressed, data = _pack(block)
    b64 = base64.b64encode(data).decode("ascii")
    expr = f"_b.b64decode({b64!r})"
    if compressed:
        expr = f"_z.decompress({expr})"
    mode = "r+b" if offset else "wb"
    return (
        "import base64 as _b, os as _o, zlib as _z\n"
        f"_p = {part_path!r}\n"
        "_o.makedirs(_o.path.dirname(_o.path.abspath(_p)), exist_ok=True)\n"
        f"with open(_p, {mode!r}) as _f:\n"
        f"    _f.seek({offset})\n"
        "    _f.truncate()\n"
        f"    _f.write({expr})\n" + markers.print_stmt("_o.path.getsize(_p)")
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
    """Print "z:<b64 of deflated slice>" or "r:<b64 of raw slice>"."""
    return (
        "import base64 as _b, zlib as _z\n"
        f"with open({remote_path!r}, 'rb') as _f:\n"
        f"    _f.seek({offset})\n"
        f"    _d = _f.read({length})\n"
        "_c = _z.compress(_d, 1)\n"
        "_t = 'z:' if len(_c) < len(_d) * 0.9 else 'r:'\n"
        "_r = _t + _b.b64encode(_c if _t == 'z:' else _d).decode('ascii')\n"
        + markers.print_stmt("_r")
    )


def _decode_chunk(payload: str) -> bytes:
    kind, _, body = re.sub(r"\s+", "", payload).partition(":")
    data = base64.b64decode(body, validate=True)
    return zlib.decompress(data) if kind == "z" else data


async def upload_base64(
    runner: CellRunner,
    local_path: str,
    remote_path: str,
    chunk_bytes: int | None = None,
) -> str:
    """Upload in chunks through notebook cells, then verify sha256 in the runtime."""
    chunk_bytes = chunk_bytes or upload_chunk_bytes()
    size = os.path.getsize(local_path)
    digest = await asyncio.to_thread(sha256_file, local_path)
    part = remote_path + ".colabmcp-part"
    sent = chunks = 0
    async with runner.session() as run:
        with open(local_path, "rb") as f:
            while not chunks or sent < size:
                f.seek(sent)
                block = f.read(chunk_bytes)
                if not block and sent < size:
                    raise RuntimeError(f"{local_path} shrank during the upload")
                m = Markers()
                try:
                    written = await run(
                        build_upload_chunk_cell(part, block, sent, m), m
                    )
                    if int(written.strip()) != sent + len(block):
                        raise RuntimeError(
                            f"runtime has {written.strip()} bytes after chunk, "
                            f"expected {sent + len(block)}"
                        )
                except Exception as exc:
                    if len(block) <= MIN_CHUNK_BYTES:
                        raise
                    chunk_bytes = max(MIN_CHUNK_BYTES, len(block) // 2)
                    logger.warning("chunk failed, retrying smaller: %s", exc)
                    continue
                sent += len(block)
                chunks += 1
        m = Markers()
        remote_hash = (
            await run(build_upload_finish_cell(part, remote_path, digest, m), m)
        ).strip()
    if remote_hash != digest:
        raise RuntimeError(
            f"sha256 mismatch after upload: local {digest}, runtime {remote_hash}"
        )
    return f"uploaded {size} bytes via base64 in {chunks} chunk(s) to {remote_path} (sha256 verified)"


@contextlib.asynccontextmanager
async def _tunnel(server: "StagingServer"):
    """Start the server and a tunnel to it without blocking the event loop."""
    try:
        port = server.start()
        yield await asyncio.to_thread(server.open_tunnel, port)
    finally:
        await asyncio.to_thread(server.close)


async def upload_tunnel(runner: CellRunner, local_path: str, remote_path: str) -> str:
    size = os.path.getsize(local_path)
    digest = await asyncio.to_thread(sha256_file, local_path)
    async with _tunnel(StagingServer(local_path)) as url:
        m = Markers()
        async with runner.session() as run:
            remote_hash = (
                await run(
                    build_http_pull_cell(url, remote_path, digest, m),
                    m,
                    wait=_tunnel_wait(size),
                )
            ).strip()
    if remote_hash != digest:
        raise RuntimeError(
            f"runtime pull failed: sha256 {remote_hash}, expected {digest}"
        )
    return f"uploaded {size} bytes via tunnel to {remote_path} (sha256 verified)"


def transfer_mode() -> str:
    name = TRANSFER_MODE_ENV
    if not os.environ.get(name) and os.environ.get(UPLOAD_MODE_ENV):
        name = UPLOAD_MODE_ENV  # older name, kept working
    mode = (os.environ.get(name) or "auto").lower()
    if mode == "funnel":
        mode = "tunnel"
    if mode not in ("auto", "base64", "tunnel"):
        raise ValueError(f"{name} must be auto, base64 or funnel, got {mode!r}")
    return mode


def choose_mode(size: int) -> str:
    mode = transfer_mode()
    if mode == "auto":
        return "tunnel" if size > BASE64_MAX_BYTES and find_tailscale() else "base64"
    return mode


def _fallback_note(size: int, reason: str | None) -> str:
    if reason:
        return f". Tunnel failed, used base64: {reason}"
    if size > BASE64_MAX_BYTES and transfer_mode() == "auto" and not find_tailscale():
        return ". Install Tailscale on this machine for much faster transfers"
    return ""


async def upload(runner: CellRunner, local_path: str, remote_path: str) -> str:
    local_path = os.path.abspath(local_path)
    size = os.path.getsize(local_path)
    reason = None
    if choose_mode(size) == "tunnel":
        try:
            return await upload_tunnel(runner, local_path, remote_path)
        except Exception as exc:
            if transfer_mode() == "tunnel":
                raise
            reason = str(exc)[-300:]
            logger.warning("tunnel upload failed: %s", reason)
    result = await upload_base64(runner, local_path, remote_path)
    return result + _fallback_note(size, reason)


async def download(
    runner: CellRunner,
    remote_path: str,
    local_path: str,
    chunk_bytes: int | None = None,
) -> str:
    """Download through the tunnel or cell outputs, verify sha256, move into place."""
    chunk_bytes = chunk_bytes or download_chunk_bytes()
    local_path = os.path.abspath(local_path)
    os.makedirs(os.path.dirname(local_path), exist_ok=True)
    part = local_path + ".colabmcp-part"
    reason = None
    try:
        async with runner.session() as run:
            m = Markers()
            size_s, expected = (
                (await run(build_stat_cell(remote_path, m), m)).strip().split(":")
            )
            size = int(size_s)
            if size and choose_mode(size) == "tunnel":
                try:
                    async with _tunnel(StagingServer(part, receive_size=size)) as url:
                        m = Markers()
                        await run(
                            build_http_push_cell(url, remote_path, size, m),
                            m,
                            wait=_tunnel_wait(size),
                        )
                    if await asyncio.to_thread(sha256_file, part) != expected:
                        raise RuntimeError("sha256 mismatch after tunnel download")
                    os.replace(part, local_path)
                    return f"downloaded {size} bytes via tunnel to {local_path} (sha256 verified)"
                except Exception as exc:
                    if transfer_mode() == "tunnel":
                        raise
                    reason = str(exc)[-300:]
                    logger.warning("tunnel download failed: %s", reason)
            h = hashlib.sha256()
            got = chunks = 0
            with open(part, "wb") as f:
                while got < size:
                    m = Markers()
                    n = min(chunk_bytes, size - got)
                    try:
                        data = _decode_chunk(
                            await run(build_read_chunk_cell(remote_path, got, n, m), m)
                        )
                        if len(data) != n:
                            raise RuntimeError(
                                f"chunk at {got}: got {len(data)} bytes, expected {n}"
                            )
                    except Exception as exc:
                        if n <= MIN_CHUNK_BYTES:
                            raise
                        chunk_bytes = max(MIN_CHUNK_BYTES, n // 2)
                        logger.warning("chunk failed, retrying smaller: %s", exc)
                        continue
                    f.write(data)
                    h.update(data)
                    got += n
                    chunks += 1
        if h.hexdigest() != expected:
            raise RuntimeError(
                f"sha256 mismatch after download: runtime {expected}, local {h.hexdigest()}"
            )
        os.replace(part, local_path)
    finally:
        with contextlib.suppress(OSError):
            os.remove(part)
    return (
        f"downloaded {size} bytes in {chunks} chunk(s) to {local_path} (sha256 verified)"
        + _fallback_note(size, reason)
    )


@dataclass
class StagedFile:
    url_path: str
    local_path: str


class StagingServer:
    """Serves (or receives) one file on 127.0.0.1 under a random token path.

    With receive_size set, the file is written from PUT requests (?offset=N)
    that stay within that size, and is not readable. Otherwise it is served to GET.

    Optionally publishes it with Tailscale Funnel so the runtime can reach it.
    """

    def __init__(self, file_path: str, receive_size: int | None = None):
        self.receive_size = receive_size
        self.file_path = os.path.abspath(file_path)
        self.token = secrets.token_urlsafe(16)
        # A fixed name: the real one may not be valid in a URL.
        self.url_path = f"/{self.token}/file"
        self._httpd = None
        self._thread: threading.Thread | None = None
        self._tunnel: subprocess.Popen | None = None
        self.public_url: str | None = None
        self._closed = False

    def start(self) -> int:
        # Imported here: only needed for the optional tunnel path.
        import http.server
        import socketserver

        staged = self
        served_path = self.url_path

        receiving = self.receive_size is not None
        if receiving:
            open(self.file_path, "wb").close()

        class Handler(http.server.BaseHTTPRequestHandler):
            timeout = 60  # an idle connection must not block close()

            def do_PUT(self):  # noqa: N802
                path, _, query = self.path.partition("?offset=")
                length = self.headers.get("Content-Length", "")
                if (
                    not receiving
                    or path != served_path
                    or not (query.isdigit() and length.isdigit())
                    or int(query) + int(length) > staged.receive_size
                ):
                    self.send_error(404)
                    return
                left = int(length)
                with open(staged.file_path, "r+b") as f:
                    f.seek(int(query))
                    while left:
                        block = self.rfile.read(min(left, 1 << 20))
                        if not block:
                            self.send_error(400)
                            return
                        f.write(block)
                        left -= len(block)
                self.send_response(200)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def do_GET(self):  # noqa: N802
                if receiving or self.path != served_path:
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
        """Publish the local server with Tailscale Funnel and return the file URL.

        Funnel runs in the foreground, so its configuration goes away with the
        process.
        """
        exe = find_tailscale()
        if not exe:
            raise RuntimeError("tailscale not found; install it or use base64 mode")
        host = _tailscale_host(exe)
        https_port = _env_int(FUNNEL_PORT_ENV, DEFAULT_FUNNEL_PORT)
        self._tunnel = subprocess.Popen(
            [exe, "funnel", f"--https={https_port}", f"http://127.0.0.1:{port}"],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            encoding="utf-8",
            errors="replace",
        )
        if self._closed:  # close() ran while tailscale was starting
            self._stop_tunnel()
        done = threading.Event()
        stdout = self._tunnel.stdout
        assert stdout is not None
        seen: list[str] = []

        # Reads in a thread so the timeout holds even if tailscale goes silent,
        # and keeps draining so the process never blocks on a full pipe.
        def drain():
            for line in stdout:
                if done.is_set():
                    continue
                seen.append(line.strip())
                if "Press Ctrl+C" in line:
                    self.public_url = f"https://{host}:{https_port}{self.url_path}"
                    done.set()
                # Funnel not enabled: it prints a link and waits for approval.
                elif "login.tailscale.com" in line:
                    done.set()
            done.set()

        threading.Thread(target=drain, daemon=True).start()
        done.wait(timeout)
        if self.public_url:
            return self.public_url
        self.close()
        output = " ".join(x for x in seen if x)[-250:]
        raise RuntimeError(f"tailscale funnel did not start: {output}")

    def _stop_tunnel(self) -> None:
        if self._tunnel and self._tunnel.poll() is None:
            self._tunnel.terminate()
            try:
                self._tunnel.wait(5)
            except subprocess.TimeoutExpired:
                self._tunnel.kill()

    def close(self) -> None:
        self._closed = True
        self._stop_tunnel()
        if self._httpd:
            self._httpd.shutdown()
            self._httpd.server_close()

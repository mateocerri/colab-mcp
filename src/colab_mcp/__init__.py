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

import argparse
import asyncio
import datetime
import logging
import tempfile
import sys

from fastmcp import FastMCP
from fastmcp.utilities import logging as fastmcp_logger

import os

from colab_mcp import transfer
from colab_mcp.session import ColabSessionProxy


mcp = FastMCP(name="ColabMCP")

# Set by main_async when the proxy is enabled.
_session: ColabSessionProxy | None = None


async def _run_in_runtime(code: str) -> str:
    """Run code in the connected Colab runtime via the frontend's run tool."""
    if _session is None or _session.proxy_client is None:
        raise RuntimeError("Colab proxy is not enabled")
    if not _session.proxy_client.is_connected():
        raise RuntimeError(
            "Colab UI is not connected. Reconnect from the Colab command palette "
            "(see docs/RECONNECT.md) before transferring files."
        )
    client = _session.proxy_client.proxy_mcp_client
    tools = await client.list_tools()
    name = transfer.find_run_tool([t.name for t in tools])
    if name is None:
        raise RuntimeError(
            "No run-code tool found in the Colab frontend. Set COLAB_MCP_RUN_TOOL "
            "to its name. Available: " + ", ".join(t.name for t in tools)
        )
    tool = next(t for t in tools if t.name == name)
    props = (tool.inputSchema or {}).get("properties", {})
    arg = next((k for k, v in props.items() if v.get("type") == "string"), "code")
    result = await client.call_tool(name, {arg: code})
    return "\n".join(
        getattr(c, "text", "") for c in (getattr(result, "content", None) or [])
    )


@mcp.tool
async def upload_file(local_path: str, remote_path: str) -> str:
    """Copy a local file into the connected Colab runtime at remote_path.

    Small files (<= 1 MB) go through base64 notebook cells. Larger files are
    served from a temporary localhost HTTP server behind a cloudflared tunnel,
    and the runtime downloads them. The staged file is only reachable while
    the call runs.
    """
    local_path = os.path.abspath(local_path)
    size = os.path.getsize(local_path)
    if size <= transfer.BASE64_MAX_BYTES:
        with open(local_path, "rb") as f:
            chunks = transfer.chunk_b64(f.read())
        for cell in transfer.build_upload_cells(remote_path, chunks):
            await _run_in_runtime(cell)
        return f"uploaded {size} bytes via base64 to {remote_path}"

    server = transfer.StagingServer(local_path)
    port = server.start()
    try:
        url = server.open_tunnel(port)
        digest = transfer.sha256_file(local_path)
        out = await _run_in_runtime(transfer.build_http_pull_cell(url, remote_path, digest))
        if "MISMATCH" in out or "sha256 ok" not in out:
            raise RuntimeError(f"runtime pull failed: {out.strip()}")
        return f"uploaded {size} bytes via tunnel to {remote_path} (sha256 verified)"
    finally:
        server.close()


@mcp.tool
async def download_file(remote_path: str, local_path: str) -> str:
    """Copy a file from the connected Colab runtime to local_path.

    Uses base64 output, so the file must be at most 1 MB.
    """
    out = await _run_in_runtime(transfer.build_download_cell(remote_path))
    data = transfer.parse_download_output(out)
    if len(data) > transfer.BASE64_MAX_BYTES:
        raise RuntimeError("file exceeds the 1 MB download limit")
    local_path = os.path.abspath(local_path)
    os.makedirs(os.path.dirname(local_path), exist_ok=True)
    with open(local_path, "wb") as f:
        f.write(data)
    return f"downloaded {len(data)} bytes to {local_path}"


def init_logger(logdir):
    log_filename = datetime.datetime.now().strftime(
        f"{logdir}/colab-mcp.%Y-%m-%d_%H-%M-%S.log"
    )
    logging.basicConfig(
        format="%(asctime)s %(levelname)s:%(message)s",
        datefmt="%m/%d/%Y %I:%M:%S %p",
        filename=log_filename,
        level=logging.INFO,  # Set the minimum logging level to capture
    )
    fastmcp_logger.get_logger("colab-mcp").info("logging to %s" % log_filename)


def parse_args(v):
    parser = argparse.ArgumentParser(
        description="ColabMCP is an MCP server that lets you interact with Colab."
    )
    parser.add_argument(
        "-l",
        "--log",
        help="if set, use this directory as a location for logfiles (if unset, will log to %s/colab-mcp-logs/)"
        % tempfile.gettempdir(),
        action="store",
        default=tempfile.mkdtemp(prefix="colab-mcp-logs-"),
    )
    parser.add_argument(
        "-p",
        "--enable-proxy",
        help="if set, enable the runtime proxy (enabled by default).",
        action="store_true",
        default=True,
    )
    parser.add_argument(
        "-n",
        "--notebook",
        help="Colab notebook to open instead of a new scratch notebook: a full colab.research.google.com URL or a Drive file ID.",
        action="store",
        default=None,
    )
    return parser.parse_args(v)


async def main_async():
    args = parse_args(sys.argv[1:])
    init_logger(args.log)

    global _session
    if args.enable_proxy:
        logging.info("enabling session proxy tools")
        session_mcp = ColabSessionProxy(notebook=args.notebook)
        _session = session_mcp
        await session_mcp.start_proxy_server()
        mcp.mount(session_mcp.proxy_server)
        for middleware in session_mcp.middleware:
            mcp.add_middleware(middleware)

    try:
        await mcp.run_async()

    finally:
        if args.enable_proxy:
            await session_mcp.cleanup()


def main() -> None:
    asyncio.run(main_async())

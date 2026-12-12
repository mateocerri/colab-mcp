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

from colab_mcp import transfer
from colab_mcp.session import ColabSessionProxy


mcp = FastMCP(name="ColabMCP")

# Set by main_async when the proxy is enabled.
_session: ColabSessionProxy | None = None
# Serializes transfers: they share the temporary cell index.
_transfer_lock: asyncio.Lock | None = None


async def _runner() -> transfer.CellRunner:
    """Build a runner over the connected Colab frontend's tools."""
    if _session is None or _session.proxy_client is None:
        raise RuntimeError("Colab proxy is not enabled")
    if not _session.proxy_client.is_connected():
        raise RuntimeError(
            "Colab UI is not connected. Reconnect from the Colab command palette "
            "(see docs/RECONNECT.md) before transferring files."
        )
    return await transfer.runner_from_client(_session.proxy_client.proxy_mcp_client)


def _lock() -> asyncio.Lock:
    global _transfer_lock
    if _transfer_lock is None:
        _transfer_lock = asyncio.Lock()
    return _transfer_lock


@mcp.tool
async def upload_file(local_path: str, remote_path: str) -> str:
    """Copy a local file into the connected Colab runtime at remote_path.

    Default: base64 through a temporary notebook cell, in chunks (any size), with a
    sha256 check in the runtime. The cell is deleted afterwards. If cloudflared is
    on PATH, files over 1 MB are instead served from a temporary localhost HTTP
    server behind a quick tunnel and pulled by the runtime
    (COLAB_MCP_UPLOAD_MODE=auto|base64|tunnel).
    """
    async with _lock():
        return await transfer.upload(await _runner(), local_path, remote_path)


@mcp.tool
async def download_file(remote_path: str, local_path: str) -> str:
    """Copy a file from the connected Colab runtime to local_path.

    Reads the file in base64 chunks through a temporary notebook cell (deleted
    afterwards) and verifies its sha256 before writing local_path.
    """
    async with _lock():
        return await transfer.download(await _runner(), remote_path, local_path)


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
        # The banner renders with rich and may query PyPI for updates before the
        # stdio loop starts; it is not visible to MCP clients anyway.
        await mcp.run_async(show_banner=False)

    finally:
        if args.enable_proxy:
            await session_mcp.cleanup()


def main() -> None:
    asyncio.run(main_async())

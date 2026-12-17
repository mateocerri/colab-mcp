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

import asyncio
from collections.abc import AsyncIterator
import contextlib
from contextlib import AsyncExitStack
import os
from typing import Literal
from fastmcp import FastMCP, Client
from fastmcp.client.transports import ClientTransport
from fastmcp.dependencies import CurrentContext
from fastmcp.server.context import Context
from fastmcp.server.middleware import Middleware, MiddlewareContext
from fastmcp.server.middleware.tool_injection import ToolInjectionMiddleware
from fastmcp.server.proxy import FastMCPProxy
from fastmcp.tools.tool import Tool, ToolResult
from mcp.client.session import ClientSession
from mcp.types import TextContent

from colab_mcp.websocket_server import ColabWebSocketServer, COLAB, SCRATCH_PATH

UI_CONNECTION_TIMEOUT = 60.0  # secs

FE_CONNECTED_KEY = "fe_connected"
PROXY_TOKEN_KEY = "proxy_token"
PROXY_PORT_KEY = "proxy_port"
NOTEBOOK_KEY = "notebook"
EVER_CONNECTED_KEY = "ever_connected"
INJECTED_TOOL_NAME = "open_colab_browser_connection"
# Colab picks the runtime type from the opened notebook's metadata, and these are
# Colab's own sample notebooks for each accelerator. COLAB_MCP_NOTEBOOK_<TYPE>
# replaces one with your own notebook (URL or Drive file ID), e.g. to get a
# specific GPU model.
RUNTIME_NOTEBOOKS = {
    "cpu": SCRATCH_PATH,
    "gpu": "/notebooks/gpu.ipynb",
    "tpu": "/notebooks/tpu.ipynb",
}


class ColabTransport(ClientTransport):
    def __init__(self, wss: ColabWebSocketServer):
        self.wss = wss

    @contextlib.asynccontextmanager
    async def connect_session(self, **session_kwargs) -> AsyncIterator[ClientSession]:
        async with ClientSession(
            self.wss.read_stream, self.wss.write_stream, **session_kwargs
        ) as session:
            yield session

    def __repr__(self) -> str:
        return "<ColabSessionProxyTransport>"


class ColabProxyClient:
    def __init__(self, wss: ColabWebSocketServer):
        self.wss = wss
        self.stubbed_mcp_client = Client(FastMCP())
        self.proxy_mcp_client: Client | None = None
        self._exit_stack = AsyncExitStack()
        self._start_task = None

    def is_connected(self):
        return self.wss.connection_live.is_set() and self.proxy_mcp_client is not None

    async def await_proxy_connection(self):
        with contextlib.suppress(asyncio.TimeoutError):
            # wait for the connection to be live and for the proxy client to fully initialize
            connection_tasks = asyncio.gather(
                self.wss.connection_live.wait(), self._start_task
            )
            await asyncio.wait_for(
                connection_tasks,
                timeout=UI_CONNECTION_TIMEOUT,
            )

    def client_factory(self):
        if self.is_connected():
            return self.proxy_mcp_client
        # return a client mapped to a stubbed mcp server if there is no session proxy
        return self.stubbed_mcp_client

    async def _start_proxy_client(self):
        # blocks until a websocket connection is made successfully
        self.proxy_mcp_client = await self._exit_stack.enter_async_context(
            Client(ColabTransport(self.wss))
        )

    async def __aenter__(self):
        self._start_task = asyncio.create_task(self._start_proxy_client())
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self._start_task:
            self._start_task.cancel()
        await self._exit_stack.aclose()


class ColabProxyMiddleware(Middleware):
    def __init__(self, proxy_client: ColabProxyClient, notebook: str | None = None):
        self.proxy_client = proxy_client
        self.notebook = notebook
        self.last_message_connected = self.proxy_client.is_connected()
        self.ever_connected = self.last_message_connected

    async def on_message(self, context: MiddlewareContext, call_next):
        """
        Check for a change to Colab session connectivity on any communication with this MCP server and
        notify the client when the connectivity status has changed.
        """
        context.fastmcp_context.set_state(
            FE_CONNECTED_KEY, self.proxy_client.is_connected()
        )
        context.fastmcp_context.set_state(PROXY_TOKEN_KEY, self.proxy_client.wss.token)
        context.fastmcp_context.set_state(PROXY_PORT_KEY, self.proxy_client.wss.port)
        context.fastmcp_context.set_state(NOTEBOOK_KEY, self.notebook)
        self.ever_connected = self.ever_connected or self.proxy_client.is_connected()
        context.fastmcp_context.set_state(EVER_CONNECTED_KEY, self.ever_connected)

        result = await call_next(context)

        connected = self.proxy_client.is_connected()
        connection_state_changed = connected != self.last_message_connected
        self.last_message_connected = connected
        self.ever_connected = self.ever_connected or connected
        if connection_state_changed:
            await context.fastmcp_context.send_tool_list_changed()

        return result

    async def on_call_tool(self, context, call_next):
        result = await call_next(context)
        if context.message.name != INJECTED_TOOL_NAME:
            return result
        if self.proxy_client.is_connected():
            return result
        # A text result explains why nothing was opened: do not wait, do not hide it.
        content = result.structured_content
        if isinstance(content, dict) and isinstance(content.get("result"), str):
            return result
        # if the tool call was for open_colab_browser_connection and there is no existing connection, try to await full connection
        await context.fastmcp_context.report_progress(
            progress=1, total=3, message="The user is not connected to the Colab UI"
        )
        await context.fastmcp_context.report_progress(
            progress=2,
            total=3,
            message="Waiting for user to connect in Colab - will wait for 60s",
        )
        await self.proxy_client.await_proxy_connection()
        if self.proxy_client.is_connected():
            await context.fastmcp_context.report_progress(
                progress=3, total=3, message="The Colab UI is successfully connected!"
            )
            return ToolResult(
                content=[TextContent(type="text", text="true")],
                structured_content={"result": True},
            )
        else:
            await context.fastmcp_context.report_progress(
                progress=3,
                total=3,
                message="Timeout while waiting for the user to connect.",
            )
            return ToolResult(
                content=[TextContent(type="text", text="false")],
                structured_content={"result": False},
            )


RECONNECT_MESSAGE = (
    "The Colab UI was connected earlier in this session and is not connected now. "
    "Do not open a new notebook. Ask the user to reconnect from the Colab command palette "
    "(the colab-mcp reconnect entry) in the notebook tab that is already open, then continue. "
    "Only if the user explicitly asks for a new notebook, call this tool again with force_new=true."
)


async def check_session_proxy_tool_fn(
    force_new: bool = False,
    ctx: Context = CurrentContext(),
    runtime: Literal["cpu", "gpu", "tpu"] | None = None,
) -> bool | str:
    fe_connected = ctx.get_state(FE_CONNECTED_KEY)
    token = ctx.get_state(PROXY_TOKEN_KEY)
    port = ctx.get_state(PROXY_PORT_KEY)
    notebook = ctx.get_state(NOTEBOOK_KEY)
    if fe_connected:
        if runtime:
            return (
                "Already connected, so the runtime type was not changed. Ask the user to "
                "change it in Colab (Runtime > Change runtime type) and reconnect."
            )
        return True
    if ctx.get_state(EVER_CONNECTED_KEY) and not force_new:
        return RECONNECT_MESSAGE
    import webbrowser  # only needed when opening a new connection

    url = runtime_url(runtime) if runtime else notebook_url(notebook)
    webbrowser.open_new(f"{url}#mcpProxyToken={token}&mcpProxyPort={port}")
    return False


check_session_proxy_tool = Tool.from_function(
    fn=check_session_proxy_tool_fn,
    name=INJECTED_TOOL_NAME,
    description=(
        "Opens a NEW connection to a Google Colab browser session and unlocks notebook editing tools. "
        "Call ONLY when no Colab notebook tool is available or a Colab call reports the UI is disconnected. "
        "Do NOT call it to check status or before every action: if the Colab UI is already connected it does nothing. "
        "To reconnect after a disconnect with the Colab tab still open, the user reconnects from the Colab command palette "
        "instead of calling this tool: after a disconnect this tool refuses and returns instructions unless force_new=true, "
        "which you may set only when the user explicitly asks for a new notebook. "
        "runtime (cpu, gpu or tpu) picks the runtime type by opening a notebook that requests it, "
        "instead of the default notebook; Colab grants it only if quota allows, so check with code. "
        "It has no effect on a notebook that is already connected. "
        "Returns a boolean representing whether the connection attempt succeeded, or text explaining why nothing was done."
    ),
)


def notebook_url(notebook: str | None) -> str:
    """Return the Colab URL to open.

    None -> new scratch notebook. A full URL is used as-is. A bare Drive file ID
    becomes https://colab.research.google.com/drive/<id>.
    """
    if not notebook:
        return f"{COLAB}{SCRATCH_PATH}"
    if notebook.startswith("http://") or notebook.startswith("https://"):
        return notebook
    return f"{COLAB}/drive/{notebook}"


def runtime_url(runtime: str) -> str:
    """Return the Colab URL that requests the given runtime type."""
    override = os.environ.get(f"COLAB_MCP_NOTEBOOK_{runtime.upper()}")
    return notebook_url(override or f"{COLAB}{RUNTIME_NOTEBOOKS[runtime]}")


class ColabSessionProxy:
    def __init__(self, notebook: str | None = None):
        self._exit_stack = AsyncExitStack()
        self.proxy_server: FastMCPProxy | None = None
        # list order matters, see: https://gofastmcp.com/servers/middleware#multiple-middleware
        self.middleware: list[Middleware] = []
        self.wss: ColabWebSocketServer | None = None
        self.proxy_client: ColabProxyClient | None = None
        self.notebook = notebook

    async def start_proxy_server(self):
        self.wss = await self._exit_stack.enter_async_context(ColabWebSocketServer())
        proxy_client = await self._exit_stack.enter_async_context(
            ColabProxyClient(self.wss)
        )
        self.proxy_server = FastMCPProxy(
            client_factory=proxy_client.client_factory,
            instructions="Connects to a user's Google Colab session in a browser and allows for interactions with their Google Colab notebook. If the connection drops, ask the user to reconnect from the Colab command palette; open a new notebook (open_colab_browser_connection with force_new=true) only if the user insists.",
        )
        # ColabProxyMiddleware must be first because it sets the fe_connected state
        self.proxy_client = proxy_client
        self.middleware.append(ColabProxyMiddleware(proxy_client, self.notebook))
        self.middleware.append(
            ToolInjectionMiddleware(tools=[check_session_proxy_tool])
        )

    async def cleanup(self):
        await self._exit_stack.aclose()

# Agent notes: transfer fixes (A) and colab-mcp-lite (B)

Date: 2026-12-11. This file is not committed.

## A. Python fork, branch `transfer-fixes`, commit 4439f6b

### Root cause
`_run_in_runtime` called `run_code_cell` with the source as its only string argument.
`run_code_cell(cellId)` runs an existing cell, so the page answered
`No cell was found with ID "<code>"`.

### Fix (src/colab_mcp/transfer.py, `CellRunner`)
- Discovers the tools by name and input schema (`ToolInfo.prop`):
  - run tool: name has run/execute/exec and cell/code. If its schema has a cell id
    (`cellId`, `cell_id`, `id`) and no code argument, it uses **cell mode**. If it
    takes `code`/`source`/`content`, it uses **direct mode** (the old shape, still supported).
  - add (`add_code_cell`, preferred over `add_text_cell`), update, delete, get_cells:
    found the same way. Arguments are built from the schema: index -> `COLAB_MCP_CELL_INDEX`
    (default 0), language -> "python" (from the enum), code -> the source.
  - `COLAB_MCP_RUN_TOOL` still overrides the run tool.
- Cell mode: one temporary cell per transfer. `add_code_cell` creates it, `update_cell`
  reuses it for each chunk, and `run_code_cell` runs it. `delete_cell` runs in a `finally`
  block, so it also runs on failure. Without `update_cell` it adds and deletes one cell per chunk.
- Output parsing: each call uses a random marker nonce. The source builds the markers by
  concatenation, so they never appear literally in the source, which `get_cells` may return.
  The parser searches the raw text, then every string found in JSON (including nested JSON
  strings and concatenated stream fragments). Payloads use only base64, digits, hex and ':',
  so JSON escaping cannot change them. A test caught exactly this bug with a JSON payload.
- If `run_code_cell` returns no marked output, the runner reads `get_cells(start=idx,
  end=idx+1, includeOutputs=True)` up to `COLAB_MCP_OUTPUT_POLLS` times (default 5), 1 s apart.
  It skips this when the output already contains a traceback. Errors show the tail of the output.
- Upload: base64 chunks go to `<remote>.colabmcp-part`, and the runtime checks each
  cumulative size. A final cell checks the sha256 and only then runs `os.replace` into
  `<remote>`; on a mismatch it deletes the part file. No size cap and no cloudflared needed.
  `COLAB_MCP_UPLOAD_MODE=auto|base64|tunnel`: auto uses the tunnel only if cloudflared
  is on PATH and the file is over 1 MB.
- Download: a stat cell returns `size:sha256`, then slices of `COLAB_MCP_DOWNLOAD_CHUNK_BYTES`
  (default 192 KiB) go to `<local>.colabmcp-part`. The local sha256 is checked and the file
  is then renamed. On failure the existing local file is untouched and the part file is removed.
- An asyncio lock in `__init__.py` serializes transfers, because they share the cell index.
- websocket_server.py: `max_size` 16 MiB (the library default is 1 MiB per incoming message).
- docs/TRANSFER.md lists the env vars.

### Tests
- tests/transfer_runner_test.py: 21 tests against a `FakeColab` with the observed schemas.
  They cover 3 output shapes (text, JSON with stream fragments, structuredContent),
  multi-chunk upload and download, a file over 1.5 MB, corruption detection, cleanup on
  error, the get_cells fallback, the no-update-tool path, direct mode, the env overrides
  and cell-id extraction.
- Full suite: **56 passed** (was 35). `ruff check` is clean. tests/websocket_server_test.py
  was already unformatted before this change and was left as is.
- Also passes the end-to-end test from colab-mcp-lite (real websocket and fake page):
  `python ../colab-mcp-lite/tests/e2e_fake_colab.py python ../colab-mcp-lite/tests/run_python_server.py`
  -> 19/19 ok.

### Boot time
Time from spawn to the `initialize` response, `.venv/Scripts/colab-mcp.exe`, warm cache,
idle CPU, 3 runs each:
- before: 4.85-4.96 s
- after: 4.32-4.45 s (`show_banner=False` skips the rich banner and the PyPI version check,
  which can block for up to the HTTP timeout once every 12 h).
- `python -X importtime -c "import colab_mcp"` = 4.53 s. `fastmcp` alone is 4.09 s (94%):
  docket 1.24 s, mcp 1.03 s, fastmcp.settings 0.63 s, beartype 0.47 s. The server needs
  FastMCP at boot, and fastmcp imports docket at module level (`fastmcp/server/server.py:34`),
  so in-repo lazy imports cannot cut this without patching site-packages.
  `webbrowser` and `http.server`/`socketserver` were made lazy (a few ms).
- The 19 s and 40-57 s seen before come from `uv run` re-syncing and from a busy CPU or
  antivirus scanning many .pyc files. Launch the exe directly, or use `uv run --no-sync`.
  The real fix is B.

## B. colab-mcp-lite (Rust), C:\Users\cerri\Documents\Github\colab-mcp-lite, commit ba1e288

- Why Rust: cargo 1.100 is installed and Go is not. It gives a static exe with no runtime.
- The protocol is fully defined by websocket_server.py and session.py. Nothing in it is opaque:
  - each websocket text frame is one MCP JSON-RPC message; the local side is the MCP client,
    the page is the server
  - Origin allowlist, token in path or Bearer header, subprotocol `mcp`, single connection (1013)
  - browser URL `<notebook>#mcpProxyToken=..&mcpProxyPort=..`, and a 60 s wait
- Exe: 746 KB, imports only OS DLLs (static CRT). `initialize` answers in 0.02-0.03 s.
- Tests: 6 Rust unit tests. `tests/e2e_fake_colab.py` gets 19/19 ok: handshake checks,
  list_changed on connect and disconnect, passthrough, 1.5 MB upload and download with
  sha256, error path, no leftover cells, exit on stdin EOF.
- Not ported: the cloudflared tunnel, cancellation forwarding, progress forwarding for
  passthrough tools, and log files.
- The `.mcp.json` snippet is in its README. No .mcp.json was edited.

## Needs a live Colab test (user)
1. The exact shape of the `run_code_cell` result. Does it include the outputs, and as text
   or JSON? The code handles text, JSON and structuredContent, and falls back to get_cells.
2. Whether `run_code_cell` waits for the cell to finish. If not, the get_cells polling covers it.
3. Real limits on cell size and message size in the page. If a transfer fails with a size
   or websocket error, lower `COLAB_MCP_UPLOAD_CHUNK_BYTES` and `COLAB_MCP_DOWNLOAD_CHUNK_BYTES`.
4. Temporary cells are inserted at index 0, then deleted. Check that they disappear in the UI.
5. colab-mcp-lite against the real page: which host the page dials (localhost on IPv4 or IPv6;
   both are bound), the `initialize` protocol version the page accepts (2025-11-25 is sent,
   as in Python), and whether the page sends server-to-client requests other than ping
   (they are answered with -32601).

Suggested smoke test: upload a 6-11 MB .pt file, download it back, compare the sha256,
then run get_cells and confirm no cells were left behind.

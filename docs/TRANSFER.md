# File transfer (upload_file / download_file)

Both tools run Python in the Colab runtime through the frontend's own tools:
`add_code_cell` creates one temporary cell, `update_cell` reuses it for each chunk,
`run_code_cell` runs it, and `delete_cell` removes it at the end, also on failure.
Tools are found by name and input schema, so a run tool that takes the source
directly (a `code` argument) also works.

- Upload: base64 chunks appended to `<remote>.colabmcp-part`; the runtime checks the
  sha256 and only then renames it to `<remote>`.
- Download: the runtime reports size and sha256, then prints base64 slices; the
  local file is written to `<local>.colabmcp-part` and renamed after the sha256 check.
  No size cap.

| Variable | Default | Meaning |
|---|---|---|
| `COLAB_MCP_UPLOAD_CHUNK_BYTES` | 196608 | raw bytes per upload cell |
| `COLAB_MCP_DOWNLOAD_CHUNK_BYTES` | 196608 | raw bytes per download cell |
| `COLAB_MCP_UPLOAD_MODE` | auto | `auto` (tunnel if cloudflared is on PATH and file > 1 MB), `base64`, `tunnel` |
| `COLAB_MCP_CELL_INDEX` | 0 | where the temporary cell is inserted |
| `COLAB_MCP_OUTPUT_POLLS` | 5 | re-reads of the cell output via `get_cells` if `run_code_cell` returned none |
| `COLAB_MCP_RUN_TOOL` | discovered | force the frontend run tool |

If a transfer fails with a websocket or size error, lower the chunk sizes.

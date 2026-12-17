# File transfer (upload_file / download_file)

Files over 1 MB move through [Tailscale Funnel](https://tailscale.com/docs/features/tailscale-funnel)
when Tailscale is installed on the machine running this server: the runtime pulls the
file (upload) or pushes it in 50 MiB parts (download) from a temporary localhost HTTP
server, published over HTTPS under a random token path for the length of the transfer.
Set `COLAB_MCP_TRANSFER_MODE=base64` to keep files inside the browser connection.

One-time setup:

1. Install Tailscale and sign in (`tailscale up`).
2. Run `tailscale funnel --https=8443 3000`, open the link it prints to enable Funnel,
   then stop it with Ctrl+C.
3. Wait up to 10 minutes the first time for the public DNS record.

Funnel has bandwidth limits that Tailscale does not publish.

Otherwise, or if Funnel fails, data goes through notebook cells, deflated when
that helps. A chunk that fails is retried at half the size, down to 64 KiB.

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
| `COLAB_MCP_TRANSFER_MODE` | auto | `auto`, `base64`, `funnel` (no fallback). `COLAB_MCP_UPLOAD_MODE` still works |
| `COLAB_MCP_FUNNEL_PORT` | 8443 | public port: 443, 8443 or 10000 |
| `COLAB_MCP_UPLOAD_CHUNK_BYTES` | 1048576 | raw bytes per upload cell |
| `COLAB_MCP_DOWNLOAD_CHUNK_BYTES` | 1048576 | raw bytes per download cell |
| `COLAB_MCP_CELL_INDEX` | 0 | where the temporary cell is inserted |
| `COLAB_MCP_OUTPUT_POLLS` | 5 | re-reads of the cell output via `get_cells` if `run_code_cell` returned none |
| `COLAB_MCP_RUN_TOOL` | discovered | force the frontend run tool |


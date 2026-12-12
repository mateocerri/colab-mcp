# Colab-mcp

An MCP server for bridging your local agent to a Colab session in the browser.

# About this fork

This is an unofficial fork of [googlecolab/colab-mcp](https://github.com/googlecolab/colab-mcp).
It is not affiliated with or endorsed by Google. The only difference from upstream is that agents can
move files between the local machine and the Colab runtime:

- `upload_file(local_path, remote_path)` and `download_file(remote_path, local_path)`. Any file size:
  data goes through chunked base64 notebook cells, and the sha256 is checked before the final file is
  written. No extra software is needed; an optional `cloudflared` tunnel is still available for
  uploads (`COLAB_MCP_UPLOAD_MODE`). Transfers use one temporary cell and delete it afterwards,
  also on failure. Details and settings: [docs/TRANSFER.md](docs/TRANSFER.md).
- `--notebook` / `-n`: open an existing notebook (full URL or Drive file ID) instead of a new scratch one.
- The websocket message limit is raised to 16 MiB so large cell outputs fit.

Upstream does not expose a file transfer tool, so a dataset or a trained weights file has to go through
the browser's file panel by hand. Upstream's policy is not to accept external contributions
(see "Contributing" below), so these changes live here.

# Supported Clients
This MCP server requires client support for `notifications/tools/list_changed` and for the client to be running locally on your device. 

Popular clients that fit these criteria include:
- Gemini CLI
- Claude Code
- Windsurf


# Setup

- Install `uv` (`pip install uv`)
- Configure for usage (eg for mcp.json style services):

```
...
  "mcpServers": {
    "colab-mcp": {
      "command": "uvx",
      "args": ["git+https://github.com/googlecolab/colab-mcp"],
      "timeout": 30000
    }
  }
...
```

(If you have a non-standard default package index (**Googlers**), you may also need to add `--index https://pypi.org/simple`)

# Issues & Discussions

We are using GitHub [discussions](https://github.com/googlecolab/colab-mcp/discussions) as the
place for issue discussion and feature requests. As discussions mature into action items, we
will add those items as issues. This helps us ensure that issues in the issue tracker are
well-understood, deduplicated, and actionable. For these reasons, **please do <u>NOT</u> open
issues directly.** 

# Contributing 
We unfortunately don't have the bandwidth to support review of external contributions, and we 
don't want user PRs to languish, so we aren't accepting any external contributions right now.

If you have a great idea or pain point, we would love to hear about it on our 
[discussions](https://github.com/googlecolab/colab-mcp/discussions) page - the preferred place 
for issue discussion and feature requests.

# Internal - For Colab Developers

### Prerequisites

- `uv` is required (`pip install uv`)
- Configure git hooks to run repo presubmits

```shell
git config core.hooksPath .githooks
```

### Gemini CLI setup

```
...
  "mcpServers": {
    "colab-mcp": {
      "command": "uv",
      "args": ["run", "colab-mcp"],
      "cwd": "/path/to/github/colab-mcp",
      "timeout": 30000
    }
  }
...
```

# Reconnecting

See [docs/RECONNECT.md](docs/RECONNECT.md). Do not call `open_colab_browser_connection` repeatedly; reconnect from the Colab command palette when the tab is still open.

# Reconnecting to Colab

`open_colab_browser_connection` starts a **new** browser connection. Agents should not call it repeatedly.

## When to use it

Only when:
- no Colab notebook tool is available, or
- a Colab tool call reports the UI is disconnected, and no Colab tab is open.

## When NOT to use it

- To check status. Calling it while connected does nothing and returns `true`.
- Before every action.
- After a disconnect while the Colab tab is still open.

## Reconnect with the Colab tab open

Use the Colab command palette and run the reconnect entry for colab-mcp (name to confirm in the current Colab UI). This reuses the existing MCP session. Opening a new scratch notebook is not needed.

## Agent guidance

If a Colab tool fails with a disconnect error:
1. Tell the user to reconnect from the Colab command palette.
2. Only if no Colab tab exists, call `open_colab_browser_connection` once.
3. Do not retry the tool in a loop.

#!/usr/bin/env bash
# PostToolUse(Write|Edit|MultiEdit|NotebookEdit): fallback synchronization of the codegraph index.
#
# The main mechanism is the file watcher of the codegraph daemon (started by the MCP server
# `codegraph serve --mcp` from .mcp.json): the index is updated ~1–2 s after a write.
# While the daemon is alive, the hook does NOTHING: a parallel `codegraph sync` takes the file lock,
# and after 5 failed attempts the watcher switches to the "auto-sync DISABLED" mode
# (codegraph 1.6.7, dist/sync/watcher.js, MAX_LOCK_RETRIES), so the hook would break the main path.
#
# The hook works when there is no daemon: the MCP server is not connected or not approved, the
# session has no MCP and so on. Then it runs `codegraph sync` (~0.5 s if nothing has changed; that is
# mostly the start of Node). The hook is asynchronous (async in settings.json) and does not block Claude.
#
# Always exits with code 0: a failed synchronization must not surface as a hook error.
set -u

project="${CLAUDE_PROJECT_DIR:-$PWD}"
cg_dir="$project/.codegraph"

[ -d "$cg_dir" ] || exit 0 # the project is not indexed: indexing is the user's decision
command -v codegraph >/dev/null 2>&1 || exit 0
command -v jq >/dev/null 2>&1 || exit 0

# Path of the changed file: Write/Edit/MultiEdit use file_path, NotebookEdit uses notebook_path.
file=$(jq -r '.tool_input.file_path // .tool_input.notebook_path // empty' 2>/dev/null) || exit 0
[ -n "$file" ] || exit 0
case "$file" in /*) ;; *) file="$project/$file" ;; esac

# Only files of the project: Claude's memory, scratchpad, target/, .git/ are skipped.
case "$file" in
"$project"/target/* | "$project"/.git/* | "$project"/.codegraph/*) exit 0 ;;
"$project"/*) ;;
*) exit 0 ;;
esac

# Only the codegraph MCP server (modes daemon/direct/fallback) or `codegraph index` holds writer.pid.
# If the process is alive, the watcher synchronizes by itself.
if [ -f "$cg_dir/writer.pid" ]; then
	pid=$(jq -r '.pid // empty' "$cg_dir/writer.pid" 2>/dev/null)
	if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
		exit 0
	fi
fi

# Several quick edits in a row are queued, so that the last synchronization sees the final state of
# the files.
exec 9>"$cg_dir/hook-sync.lock" || exit 0
flock -w 60 9 || exit 0
codegraph sync -q "$project" >/dev/null 2>&1 || true
exit 0

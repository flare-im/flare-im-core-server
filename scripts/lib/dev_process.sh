#!/usr/bin/env bash
# Environment assignments are consumed by bash's builtin export, never placed in
# the long-lived wrapper's argv. Do not enable xtrace when handling credentials.
# Optional DETACHED_ARGS (array) are passed to the binary, e.g. (--config "$CONFIG_DIR").
start_detached_process() {
    local label="$1" log_file="$2" binary="$3"
    shift 3
    (
        export "$@"
        cd "$PROJECT_ROOT" || exit 1
        ulimit -n 60000 2>/dev/null || true
        exec nohup "$LOG_PYTHON" "$ROTATING_SERVICE" --log "$log_file" -- "$binary" ${DETACHED_ARGS[@]+"${DETACHED_ARGS[@]}"}
    ) </dev/null >/dev/null 2>&1 &
    DETACHED_PID=$!
}

# A stack owns only what it started: binaries from its target dir run with its own --config
# ($2 is an ERE for the binary name). Stacks sharing target/ (worktrees, ~/.flare-livesmoke)
# pass a different --config, so they never match.
stack_process_pattern() {
    printf '^%s/(debug|release)/%s (.* )?--config %s( |$)' "$(ere_escape "$1")" "$2" "$(ere_escape "$3")"
}

ere_escape() { printf '%s' "$1" | sed 's/[][\.*^$+?(){}|]/\\&/g'; }

# TERM, then KILL, this stack's leftovers of one binary; returns 1 when none ran.
stop_stack_processes() {
    local pattern
    pattern=$(stack_process_pattern "$@")
    pgrep -f "$pattern" >/dev/null 2>&1 || return 1
    pkill -f "$pattern" 2>/dev/null || true
    sleep 1
    pkill -9 -f "$pattern" 2>/dev/null || true
}

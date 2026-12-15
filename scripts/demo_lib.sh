# Shared helpers for the per-project demo.sh scripts (sourced, not run directly).
# Each step echoes its command, hides Spark/JVM noise and prints the log only if the step fails.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

DEMO_LOG="$(mktemp)"
trap 'rm -f "$DEMO_LOG"' EXIT
# Windows taskkill chatter printed when PySpark stops the JVM.
DEMO_NOISE='^(SUCCESS: The process|ERROR: The process|Reason: The operation)'

title() {
    printf '\n==================== %s ====================\n' "$*"
}

run() {
    printf '\n$ %s\n' "$*"
    if ! "$@" 2>"$DEMO_LOG" | tr -d '\r' | { grep -v -E "$DEMO_NOISE" || true; }; then
        cat "$DEMO_LOG" >&2
        return 1
    fi
}

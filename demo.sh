#!/usr/bin/env bash
# Scripted walkthrough for the demo recording (~90 seconds).
#
#   ./demo.sh
#
# Start your screen recorder, run this, stop the recorder. It resets the queue
# first, so it is safe to re-run until you get a take you like.
#
# Works on Linux/macOS and in Git Bash on Windows. The only platform-specific
# part is the hard kill: Git Bash's `kill` cannot signal a native Windows PID,
# so taskkill is used there instead.

set -u
cd "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

Q=./queuectl
BOLD=$'\033[1m'; CYAN=$'\033[1;36m'; GREEN=$'\033[1;32m'; OFF=$'\033[0m'

step() { printf '\n%s>>> %s%s\n' "$CYAN" "$*" "$OFF"; sleep 1; }
run()  { printf '%s$ %s%s\n' "$GREEN" "$*" "$OFF"; eval "$@"; sleep 1; }

# `kill -9` on a PID that Windows owns fails from Git Bash with "No such
# process", because MSYS PIDs and Windows PIDs are different namespaces.
hard_kill() {
    case "$(uname -s)" in
        MINGW*|MSYS*|CYGWIN*) taskkill //F //PID "$1" >/dev/null 2>&1 ;;
        *)                    kill -9 "$1" ;;
    esac
}

worker_pid() {
    $Q status --json | python3 -c \
        'import json,sys; w=json.load(sys.stdin)["workers"]; print(w[0]["pid"] if w else "")'
}

start_workers() { $Q worker start --count "$1" >/dev/null 2>&1 & sleep 3; }
stop_workers()  { $Q worker stop --timeout 60 >/dev/null 2>&1; }

trap stop_workers EXIT

printf '%s=== queuectl demo ===%s\n' "$BOLD" "$OFF"
stop_workers
rm -rf .queuectl

step "1. Configuration is persisted"
run "$Q config set max-retries 3"
run "$Q config set backoff-base 2"
# A short lease keeps crash recovery watchable on camera. The shipped default
# is 30s, giving a 31s worst case -- well inside the required 60s.
$Q config set lease-ttl 5 >/dev/null
$Q config set heartbeat-interval 1 >/dev/null
run "$Q config list"

step "2. Enqueue a job that succeeds and one that always fails"
run "$Q enqueue '{\"id\":\"hello\",\"command\":\"echo Hello World\"}'"
run "$Q enqueue '{\"id\":\"doomed\",\"command\":\"exit 7\"}'"
run "$Q list"

step "3. Start 3 worker processes (foreground in a real terminal)"
printf '%s$ %s worker start --count 3%s\n' "$GREEN" "$Q" "$OFF"
start_workers 3
run "$Q status"

step "4. hello completed; doomed retries with backoff (2s, then 4s)"
sleep 8
run "$Q list"

step "5. After 3 attempts doomed lands in the dead letter queue"
sleep 2
run "$Q dlq list"

step "6. dlq retry gives it a fresh budget -- attempts back to 0"
# Stop the workers first, or they claim the job before we can show it pending.
stop_workers
run "$Q dlq retry doomed"
run "$Q list --state pending --json"

step "7. Crash recovery: hard-kill a worker mid-job"
run "$Q enqueue '{\"id\":\"slow\",\"command\":\"sleep 10\"}'"
start_workers 1
run "$Q list --state processing"

PID=$(worker_pid)
step "   killing worker $PID -- SIGKILL, so no cleanup handler runs"
run "hard_kill $PID"
sleep 2

step "   the job is stranded in processing; nothing cleaned it up"
run "$Q list --state processing"

step "   restart a worker -- the expired lease is reclaimed automatically"
start_workers 1
sleep 6
# reclaims goes to 1 and worker_id is a different PID: proof the claim was
# taken away from the dead worker. attempts stays 0, because the command never
# returned a verdict, so the crash is not charged against the retry budget.
run "$Q list --state processing --json"

step "   ...and the job finishes on its second run"
sleep 12
run "$Q list"

step "8. Graceful shutdown, requested from another terminal"
run "$Q worker stop"

printf '\n%s=== demo complete ===%s\n' "$BOLD" "$OFF"

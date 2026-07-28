"""Command line interface.

Contract that the automated test suite depends on:

* ``worker start`` runs in the foreground and shuts down gracefully on
  SIGTERM/SIGINT.
* ``list --state <state> --json`` writes a JSON array to stdout and nothing
  else.  Every diagnostic in this program therefore goes to stderr.
* ``worker stop`` works from a different terminal.
"""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any, Dict, List, Optional

from queuectl import __version__, config, store, worker
from queuectl.db import connect, home
from queuectl.errors import QueueError
from queuectl.models import ALL_STATES


def _emit_json(payload: Any) -> None:
    json.dump(payload, sys.stdout, indent=2)
    sys.stdout.write("\n")


def _print_job_table(jobs: List[Dict[str, Any]]) -> None:
    if not jobs:
        print("no jobs")
        return
    header = f"{'ID':<24} {'STATE':<11} {'ATT':>3} {'CMD':<40}"
    print(header)
    print("-" * len(header))
    for job in jobs:
        command = job["command"]
        if len(command) > 40:
            command = command[:37] + "..."
        attempts = f"{job['attempts']}/{job['max_retries']}"
        print(f"{job['id']:<24} {job['state']:<11} {attempts:>3} {command:<40}")


# --------------------------------------------------------------------------
# command implementations
# --------------------------------------------------------------------------


def cmd_enqueue(args: argparse.Namespace) -> int:
    if args.command is not None:
        if args.spec is not None:
            raise QueueError(
                "give either a JSON spec or --command, not both"
            )
        # Flag form: no JSON, so no shell-quoting differences between bash,
        # cmd.exe and PowerShell.
        spec = {"command": args.command}
        if args.id is not None:
            spec["id"] = args.id
        if args.max_retries is not None:
            spec["max_retries"] = args.max_retries
        if args.priority is not None:
            spec["priority"] = args.priority
    else:
        if args.spec is None:
            raise QueueError(
                "provide a JSON job spec, '-' to read stdin, or use --command"
            )
        raw = sys.stdin.read() if args.spec == "-" else args.spec
        # PowerShell's pipeline prefixes redirected text with a UTF-8 BOM,
        # which json.loads rejects. Harmless to strip unconditionally.
        raw = raw.lstrip("\ufeff").strip()
        # A POSIX shell strips the single quotes in
        #     enqueue '{"id":"job1"}'
        # before we ever see the argument, but cmd.exe passes them through
        # literally. Accepting them makes the documented command work verbatim
        # on both; JSON can never legitimately start with a quote character.
        if len(raw) >= 2 and raw[0] == "'" and raw[-1] == "'":
            raw = raw[1:-1]
        try:
            spec = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise QueueError(f"invalid JSON job spec: {exc}")

    conn = connect()
    try:
        job = store.enqueue(conn, spec)
    finally:
        conn.close()

    if args.json:
        _emit_json(job)
    else:
        print(job["id"])
    return 0


def cmd_list(args: argparse.Namespace) -> int:
    if args.state and args.state not in ALL_STATES:
        raise QueueError(
            f"unknown state {args.state!r} (valid: {', '.join(ALL_STATES)})"
        )
    conn = connect()
    try:
        jobs = store.list_jobs(conn, args.state)
    finally:
        conn.close()

    if args.json:
        _emit_json(jobs)
    else:
        _print_job_table(jobs)
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    conn = connect()
    try:
        # A maintenance sweep so that `status` reports the truth even when no
        # worker is currently running to perform the sweep itself.
        store.prune_stale_workers(conn)
        reclaimed = store.reap_expired_leases(conn)

        counts = store.state_counts(conn)
        workers = store.live_workers(conn)
        settings = config.all_(conn)
    finally:
        conn.close()

    by_state = {state: counts.get(state, 0) for state in ALL_STATES}

    if args.json:
        _emit_json(
            {
                "queue_home": str(home()),
                "jobs": by_state,
                "total": sum(by_state.values()),
                "workers": [
                    {
                        "id": w["id"],
                        "pid": w["pid"],
                        "current_job": w["current_job"],
                        "stop_requested": bool(w["stop_requested"]),
                    }
                    for w in workers
                ],
                "reclaimed_now": reclaimed,
                "config": settings,
            }
        )
        return 0

    print(f"queue: {home()}")
    print()
    print("jobs")
    for state in ALL_STATES:
        print(f"  {state:<11} {by_state[state]}")
    print(f"  {'total':<11} {sum(by_state.values())}")
    print()
    print(f"workers ({len(workers)} active)")
    if not workers:
        print("  none")
    for w in workers:
        job = w["current_job"] or "-"
        flag = " [stopping]" if w["stop_requested"] else ""
        print(f"  {w['id']:<28} pid={w['pid']:<8} job={job}{flag}")
    if reclaimed:
        print()
        print(f"recovered {len(reclaimed)} job(s) from crashed workers")
    return 0


def cmd_worker_start(args: argparse.Namespace) -> int:
    return worker.start_workers(args.count)


def cmd_worker_stop(args: argparse.Namespace) -> int:
    return worker.stop_workers(args.timeout)


def cmd_worker_run_child(_args: argparse.Namespace) -> int:
    return worker.run_child()


def cmd_dlq_list(args: argparse.Namespace) -> int:
    conn = connect()
    try:
        jobs = store.list_jobs(conn, "dead")
    finally:
        conn.close()

    if args.json:
        _emit_json(jobs)
        return 0

    if not jobs:
        print("dead letter queue is empty")
        return 0
    print(f"dead letter queue ({len(jobs)} job(s))")
    print()
    for job in jobs:
        print(f"  {job['id']}")
        print(f"    command : {job['command']}")
        print(f"    attempts: {job['attempts']}/{job['max_retries']}")
        if job["reclaims"]:
            print(f"    reclaims: {job['reclaims']}")
        print(f"    exit    : {job['last_exit_code']}")
        if job["last_error"]:
            first_line = job["last_error"].splitlines()[0]
            print(f"    error   : {first_line}")
        print()
    return 0


def cmd_dlq_retry(args: argparse.Namespace) -> int:
    conn = connect()
    try:
        job = store.retry_dead_job(conn, args.job_id)
    finally:
        conn.close()

    if args.json:
        _emit_json(job)
    else:
        print(f"{job['id']} re-enqueued (attempts reset to 0)")
    return 0


def cmd_config_set(args: argparse.Namespace) -> int:
    conn = connect()
    try:
        value = config.set_(conn, args.key, args.value)
    finally:
        conn.close()
    print(f"{args.key} = {value}")
    return 0


def cmd_config_get(args: argparse.Namespace) -> int:
    conn = connect()
    try:
        value = config.get(conn, args.key)
    finally:
        conn.close()
    print(value)
    return 0


def cmd_config_list(args: argparse.Namespace) -> int:
    conn = connect()
    try:
        settings = config.all_(conn)
    finally:
        conn.close()

    if args.json:
        _emit_json(settings)
    else:
        for key, value in settings.items():
            print(f"{key.replace('_', '-'):<20} {value}")
    return 0


# --------------------------------------------------------------------------
# parser
# --------------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="queuectl",
        description="A crash-safe background job queue.",
    )
    parser.add_argument("--version", action="version", version=__version__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    enqueue = subparsers.add_parser(
        "enqueue",
        help="add a job from a JSON spec or from --command flags",
        description=(
            "Add a job. The JSON form matches the assignment's interface; the "
            "--command form avoids shell quoting differences entirely and is "
            "the easier option on Windows."
        ),
    )
    enqueue.add_argument(
        "spec",
        nargs="?",
        help='e.g. \'{"id":"job1","command":"sleep 2"}\', or \'-\' to read stdin',
    )
    enqueue.add_argument("--command", help="the shell command to run")
    enqueue.add_argument("--id", help="job id (default: generated)")
    enqueue.add_argument(
        "--max-retries", type=int, dest="max_retries",
        help="override the configured retry budget for this job",
    )
    enqueue.add_argument("--priority", type=int, help="higher runs first")
    enqueue.add_argument("--json", action="store_true", help="print the job as JSON")
    enqueue.set_defaults(func=cmd_enqueue)

    listing = subparsers.add_parser("list", help="list jobs, optionally by state")
    listing.add_argument("--state", help=f"one of: {', '.join(ALL_STATES)}")
    listing.add_argument("--json", action="store_true", help="print a JSON array")
    listing.set_defaults(func=cmd_list)

    status = subparsers.add_parser("status", help="job state summary and live workers")
    status.add_argument("--json", action="store_true")
    status.set_defaults(func=cmd_status)

    worker_parser = subparsers.add_parser("worker", help="manage worker processes")
    worker_sub = worker_parser.add_subparsers(dest="worker_command", required=True)

    start = worker_sub.add_parser(
        "start", help="run workers in the foreground until stopped"
    )
    start.add_argument("--count", type=int, default=1, help="worker processes (default 1)")
    start.set_defaults(func=cmd_worker_start)

    stop = worker_sub.add_parser(
        "stop", help="gracefully stop all running workers (from any terminal)"
    )
    stop.add_argument(
        "--timeout",
        type=float,
        default=60.0,
        help="seconds to wait for in-flight jobs (default 60)",
    )
    stop.set_defaults(func=cmd_worker_stop)

    # Internal: how the supervisor launches each worker process.
    run_child = worker_sub.add_parser("run-child", help=argparse.SUPPRESS)
    run_child.set_defaults(func=cmd_worker_run_child)

    dlq = subparsers.add_parser("dlq", help="inspect or retry permanently failed jobs")
    dlq_sub = dlq.add_subparsers(dest="dlq_command", required=True)

    dlq_list = dlq_sub.add_parser("list", help="show dead jobs")
    dlq_list.add_argument("--json", action="store_true")
    dlq_list.set_defaults(func=cmd_dlq_list)

    dlq_retry = dlq_sub.add_parser("retry", help="re-enqueue a dead job")
    dlq_retry.add_argument("job_id")
    dlq_retry.add_argument("--json", action="store_true")
    dlq_retry.set_defaults(func=cmd_dlq_retry)

    conf = subparsers.add_parser("config", help="read or write persisted settings")
    conf_sub = conf.add_subparsers(dest="config_command", required=True)

    conf_set = conf_sub.add_parser("set", help="e.g. config set max-retries 3")
    conf_set.add_argument("key")
    conf_set.add_argument("value")
    conf_set.set_defaults(func=cmd_config_set)

    conf_get = conf_sub.add_parser("get", help="print one setting")
    conf_get.add_argument("key")
    conf_get.set_defaults(func=cmd_config_get)

    conf_list = conf_sub.add_parser("list", help="print all settings")
    conf_list.add_argument("--json", action="store_true")
    conf_list.set_defaults(func=cmd_config_list)

    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except QueueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
    except BrokenPipeError:
        return 0


if __name__ == "__main__":
    sys.exit(main())

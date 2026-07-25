#!/usr/bin/env python3
"""End-to-end checks for the five scenarios the graded test script exercises.

This drives the real CLI as a subprocess -- no internal imports -- so it tests
the same interface contract a reviewer's script would.

    python3 tests/test_scenarios.py            # fast: short lease for scenario 4
    python3 tests/test_scenarios.py --defaults # scenario 4 with default config,
                                               # proving recovery is under 60s
    python3 tests/test_scenarios.py -k crash   # run scenarios matching a name

Each scenario runs against its own throwaway QUEUECTL_HOME.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
SRC = REPO_ROOT / "src"
IS_POSIX = os.name == "posix"

# Recovery must be observed within this budget when running with defaults.
CRASH_RECOVERY_BUDGET = 60.0


class Failure(AssertionError):
    pass


# --------------------------------------------------------------------------
# harness
# --------------------------------------------------------------------------


class Queue:
    """Wraps one isolated queue directory and the CLI calls against it."""

    def __init__(self, home: Path) -> None:
        self.home = home
        self.env = dict(os.environ)
        self.env["QUEUECTL_HOME"] = str(home)
        self.env["PYTHONPATH"] = str(SRC) + os.pathsep + self.env.get("PYTHONPATH", "")
        self.env["PYTHONUNBUFFERED"] = "1"
        self.supervisors: list[subprocess.Popen] = []

    def run(self, *args: str, check: bool = True) -> subprocess.CompletedProcess:
        proc = subprocess.run(
            [sys.executable, "-m", "queuectl", *args],
            env=self.env,
            capture_output=True,
            text=True,
        )
        if check and proc.returncode != 0:
            raise Failure(
                f"`queuectl {' '.join(args)}` exited {proc.returncode}\n"
                f"stdout: {proc.stdout}\nstderr: {proc.stderr}"
            )
        return proc

    def json(self, *args: str):
        """Run a command and parse its stdout, asserting stdout is pure JSON."""
        proc = self.run(*args)
        try:
            return json.loads(proc.stdout)
        except json.JSONDecodeError as exc:
            raise Failure(
                f"`queuectl {' '.join(args)}` did not print clean JSON to "
                f"stdout ({exc})\nstdout was: {proc.stdout!r}"
            )

    def enqueue(self, job_id: str, command: str, **extra) -> None:
        spec = {"id": job_id, "command": command}
        spec.update(extra)
        self.run("enqueue", json.dumps(spec))

    def jobs(self, state: str | None = None):
        args = ["list", "--json"]
        if state:
            args = ["list", "--state", state, "--json"]
        return self.json(*args)

    def job(self, job_id: str):
        for job in self.jobs():
            if job["id"] == job_id:
                return job
        raise Failure(f"job {job_id} not found")

    def worker_pids(self) -> list[int]:
        return [w["pid"] for w in self.json("status", "--json")["workers"]]

    # -- worker lifecycle --------------------------------------------------

    def start_workers(self, count: int = 1) -> subprocess.Popen:
        # A killed worker's registry row lingers until it goes stale, so wait
        # for `count` *new* PIDs rather than a total, or we would race ahead
        # of the workers we just asked for.
        before = set(self.worker_pids())
        proc = subprocess.Popen(
            [sys.executable, "-m", "queuectl", "worker", "start", "--count", str(count)],
            env=self.env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self.supervisors.append(proc)
        wait_until(
            lambda: len(set(self.worker_pids()) - before) >= count,
            timeout=30,
            what=f"{count} new worker(s) to register",
        )
        return proc

    def stop_workers(self) -> None:
        self.run("worker", "stop", "--timeout", "60")
        for proc in self.supervisors:
            try:
                proc.wait(timeout=60)
            except subprocess.TimeoutExpired:
                proc.kill()
        self.supervisors.clear()

    def kill_workers(self) -> list[int]:
        """Hard-kill every worker process without letting it clean up.

        On POSIX this is SIGKILL. On Windows os.kill maps to TerminateProcess,
        which likewise gives the process no chance to run a handler.
        """
        pids = self.worker_pids()
        sig = signal.SIGKILL if IS_POSIX else signal.SIGTERM
        for pid in pids:
            try:
                os.kill(pid, sig)
            except (ProcessLookupError, OSError):
                pass
        for proc in self.supervisors:
            try:
                proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                proc.kill()
        self.supervisors.clear()
        return pids

    def cleanup(self) -> None:
        for proc in self.supervisors:
            if proc.poll() is None:
                proc.kill()
        for pid in self._surviving_pids():
            try:
                os.kill(pid, signal.SIGKILL if IS_POSIX else signal.SIGTERM)
            except (ProcessLookupError, OSError):
                pass

    def _surviving_pids(self) -> list[int]:
        try:
            return self.worker_pids()
        except Exception:
            return []


def wait_until(predicate, timeout: float, what: str, interval: float = 0.25) -> float:
    """Block until predicate() is truthy; return how long that took."""
    start = time.time()
    deadline = start + timeout
    while time.time() < deadline:
        if predicate():
            return time.time() - start
        time.sleep(interval)
    raise Failure(f"timed out after {timeout}s waiting for {what}")


def expect(condition: bool, message: str) -> None:
    if not condition:
        raise Failure(message)


# --------------------------------------------------------------------------
# scenarios
# --------------------------------------------------------------------------


def scenario_basic(q: Queue, opts) -> None:
    """1. A basic job completes."""
    q.enqueue("basic-1", "echo hello")
    q.start_workers(1)
    wait_until(
        lambda: q.job("basic-1")["state"] == "completed",
        timeout=30,
        what="basic-1 to complete",
    )
    q.stop_workers()

    job = q.job("basic-1")
    expect(job["attempts"] == 1, f"expected 1 attempt, got {job['attempts']}")
    expect(job["last_exit_code"] == 0, "expected exit code 0")


def scenario_retry_backoff_dlq(q: Queue, opts) -> None:
    """2. A failing job retries with backoff and lands in the DLQ."""
    q.run("config", "set", "max-retries", "3")
    q.run("config", "set", "backoff-base", "2")

    q.enqueue("doomed-1", "exit 7")
    started = time.time()
    q.start_workers(1)

    wait_until(
        lambda: q.job("doomed-1")["state"] == "dead",
        timeout=60,
        what="doomed-1 to reach the DLQ",
    )
    elapsed = time.time() - started
    q.stop_workers()

    job = q.job("doomed-1")
    expect(job["attempts"] == 3, f"expected 3 attempts, got {job['attempts']}")
    expect(job["last_exit_code"] == 7, f"expected exit 7, got {job['last_exit_code']}")

    # Backoff must actually have been waited out: 2^1 + 2^2 = 6s of delay.
    expect(
        elapsed >= 6.0,
        f"reached DLQ in {elapsed:.1f}s -- backoff was not honoured (expected >= 6s)",
    )

    dead = q.json("dlq", "list", "--json")
    expect(len(dead) == 1 and dead[0]["id"] == "doomed-1", "dlq list should show doomed-1")

    # dlq retry resets attempts and makes the job runnable again.
    q.run("dlq", "retry", "doomed-1")
    job = q.job("doomed-1")
    expect(job["state"] == "pending", f"after retry expected pending, got {job['state']}")
    expect(job["attempts"] == 0, f"after retry expected 0 attempts, got {job['attempts']}")


def scenario_exactly_once(q: Queue, opts) -> None:
    """3. Many jobs across multiple workers -- every job runs exactly once."""
    count = opts.jobs
    outdir = q.home / "runs"
    outdir.mkdir(parents=True, exist_ok=True)

    for i in range(count):
        job_id = f"once-{i:03d}"
        marker = outdir / f"{job_id}.txt"
        # Each job appends to its *own* file, so a second execution shows up as
        # a second line with no cross-job write races to confuse the count.
        q.enqueue(job_id, f'echo ran >> "{marker}"')

    q.start_workers(opts.workers)
    wait_until(
        lambda: len(q.jobs("completed")) == count,
        timeout=max(120, count * 2),
        what=f"all {count} jobs to complete",
    )
    q.stop_workers()

    for i in range(count):
        job_id = f"once-{i:03d}"
        marker = outdir / f"{job_id}.txt"
        expect(marker.exists(), f"{job_id} never ran")
        lines = [ln for ln in marker.read_text().splitlines() if ln.strip()]
        expect(
            len(lines) == 1,
            f"{job_id} ran {len(lines)} times -- duplicate execution",
        )
        expect(
            q.job(job_id)["attempts"] == 1,
            f"{job_id} recorded {q.job(job_id)['attempts']} attempts",
        )

    expect(len(q.jobs("processing")) == 0, "jobs left in processing")


def scenario_crash_recovery(q: Queue, opts) -> None:
    """4. Workers SIGKILLed mid-job; after restart everything still completes."""
    lease_ttl = 30.0 if opts.defaults else 5.0
    if not opts.defaults:
        q.run("config", "set", "lease-ttl", str(lease_ttl))
        q.run("config", "set", "heartbeat-interval", "1")

    # A job long enough that we can reliably kill its worker mid-flight.
    sleeper = f'"{sys.executable}" -c "import time; time.sleep(8)"'
    q.enqueue("crash-1", sleeper)
    for i in range(4):
        q.enqueue(f"crash-fast-{i}", "echo ok")

    q.start_workers(2)
    wait_until(
        lambda: q.job("crash-1")["state"] == "processing",
        timeout=30,
        what="crash-1 to be picked up",
    )

    killed_at = time.time()
    q.kill_workers()

    # Immediately after the kill the job is still marked processing: nothing
    # ran to clean it up. That is exactly the state recovery must resolve.
    expect(
        q.job("crash-1")["state"] == "processing",
        "expected crash-1 to be stranded in processing right after the kill",
    )

    q.start_workers(2)

    # The 60s rule is about *recovery* -- the stranded claim being released --
    # not about the re-run finishing. Watch the reclaim counter rather than the
    # state: a free worker re-claims the job almost immediately, so `state`
    # flips processing -> pending -> processing and polling can miss the gap.
    wait_until(
        lambda: q.job("crash-1")["reclaims"] >= 1,
        timeout=CRASH_RECOVERY_BUDGET + 30,
        what="crash-1's abandoned claim to be reclaimed",
    )
    elapsed_since_kill = time.time() - killed_at

    wait_until(
        lambda: q.job("crash-1")["state"] == "completed",
        timeout=60,
        what="crash-1 to complete on its second run",
    )
    wait_until(
        lambda: len(q.jobs("completed")) == 5,
        timeout=60,
        what="all crash-scenario jobs to complete",
    )
    q.stop_workers()

    expect(len(q.jobs("processing")) == 0, "a job is stuck in processing")
    expect(
        q.job("crash-1")["reclaims"] >= 1,
        "the recovered job should record a reclaim",
    )
    # The job's command never returned a verdict, so the crash must not have
    # been charged against the retry budget.
    expect(
        q.job("crash-1")["attempts"] == 1,
        f"a crash should not count as an attempt "
        f"(attempts={q.job('crash-1')['attempts']})",
    )

    budget = CRASH_RECOVERY_BUDGET
    expect(
        elapsed_since_kill < budget,
        f"recovery took {elapsed_since_kill:.1f}s, over the {budget:.0f}s budget",
    )
    print(
        f"    reclaimed {elapsed_since_kill:.1f}s after the kill "
        f"(lease_ttl={lease_ttl:.0f}s, budget={budget:.0f}s) ... ",
        end="",
    )


def scenario_restart_persistence(q: Queue, opts) -> None:
    """5. Jobs survive a full restart."""
    for i in range(5):
        q.enqueue(f"persist-{i}", "echo ok")
    q.run("config", "set", "max-retries", "7")

    # No worker has ever run: state exists purely on disk.
    expect(len(q.jobs("pending")) == 5, "expected 5 pending jobs before restart")

    # Simulate a full restart: nothing is running, every command below is a
    # brand new process opening the same database.
    expect(
        json.loads(q.run("config", "list", "--json").stdout)["max_retries"] == 7,
        "config did not persist",
    )

    q.start_workers(2)
    wait_until(
        lambda: len(q.jobs("completed")) == 5,
        timeout=60,
        what="all persisted jobs to complete",
    )
    q.stop_workers()

    # And they are still there, completed, after everything has exited.
    completed = q.jobs("completed")
    expect(len(completed) == 5, f"expected 5 completed, got {len(completed)}")


SCENARIOS = [
    ("basic", scenario_basic),
    ("retry-backoff-dlq", scenario_retry_backoff_dlq),
    ("exactly-once", scenario_exactly_once),
    ("crash-recovery", scenario_crash_recovery),
    ("restart-persistence", scenario_restart_persistence),
]


# --------------------------------------------------------------------------


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--defaults",
        action="store_true",
        help="run the crash scenario with the shipped default lease (slower)",
    )
    parser.add_argument("-k", dest="filter", help="only run scenarios matching this")
    parser.add_argument(
        "--jobs", type=int, default=40, help="jobs for the exactly-once scenario"
    )
    parser.add_argument(
        "--workers", type=int, default=4, help="workers for the exactly-once scenario"
    )
    parser.add_argument(
        "--keep", action="store_true", help="keep the temporary queue directories"
    )
    opts = parser.parse_args()

    selected = [
        (name, fn)
        for name, fn in SCENARIOS
        if not opts.filter or opts.filter in name
    ]
    if not selected:
        print(f"no scenario matches {opts.filter!r}", file=sys.stderr)
        return 2

    failures = []
    for index, (name, fn) in enumerate(selected, start=1):
        print(f"[{index}/{len(selected)}] {name} ... ", end="", flush=True)
        tmp = Path(tempfile.mkdtemp(prefix=f"queuectl-{name}-"))
        queue = Queue(tmp / "queue")
        started = time.time()
        try:
            fn(queue, opts)
        except Failure as exc:
            print(f"FAIL ({time.time() - started:.1f}s)")
            print(f"    {exc}")
            failures.append(name)
        except Exception as exc:  # unexpected -- show the traceback
            print(f"ERROR ({time.time() - started:.1f}s)")
            import traceback

            traceback.print_exc()
            failures.append(name)
        else:
            print(f"ok ({time.time() - started:.1f}s)")
        finally:
            queue.cleanup()
            if not opts.keep:
                shutil.rmtree(tmp, ignore_errors=True)

    print()
    if failures:
        print(f"{len(failures)} of {len(selected)} scenarios failed: "
              f"{', '.join(failures)}")
        return 1
    print(f"all {len(selected)} scenarios passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""Worker processes and the supervisor that runs them in the foreground.

Process model
-------------
``queuectl worker start --count N`` is a *supervisor*: it stays in the
foreground and spawns N child processes, each of which is a real OS process
running :class:`Worker`.  Workers started from a second terminal are simply
more processes contending for the same SQLite file, so the safety argument is
identical whether the workers came from one invocation or five.

Shutdown
--------
SIGTERM/SIGINT set a flag that is only inspected *between* jobs, which is what
makes shutdown graceful: the in-flight command always runs to completion.  The
job's own process is started in a new session/process group so that a Ctrl+C
aimed at the worker's terminal is not delivered to the job itself.
"""

from __future__ import annotations

import os
import signal
import socket
import subprocess
import sqlite3
import sys
import threading
import time
from typing import List, Optional

from queuectl import config, store
from queuectl.db import connect, home

IS_POSIX = os.name == "posix"

#: Cap on how much command output we retain per attempt.
OUTPUT_TAIL_CHARS = 2000


def log(message: str) -> None:
    """Worker chatter goes to stderr; stdout is reserved for the CLI contract."""
    print(f"[queuectl] {message}", file=sys.stderr, flush=True)


def _worker_id(pid: Optional[int] = None) -> str:
    return f"{socket.gethostname()}:{pid if pid is not None else os.getpid()}"


def _tail(text: str) -> str:
    text = (text or "").strip()
    if len(text) <= OUTPUT_TAIL_CHARS:
        return text
    return "..." + text[-OUTPUT_TAIL_CHARS:]


class Worker:
    """A single job-consuming process."""

    def __init__(self) -> None:
        self.conn = connect()
        self.id = _worker_id()
        self.lease_ttl = config.get(self.conn, "lease_ttl")
        self.poll_interval = config.get(self.conn, "poll_interval")
        self.heartbeat_interval = config.get(self.conn, "heartbeat_interval")

        self._shutdown = threading.Event()
        self._heartbeat_stop = threading.Event()
        self._job_lock = threading.Lock()
        self._current_job: Optional[str] = None
        # If the supervisor dies, POSIX re-parents us to init and getppid()
        # changes. That is our cue to wind down rather than linger forever.
        self._initial_ppid = os.getppid() if IS_POSIX else None

    # -- signal handling ---------------------------------------------------

    def _install_signal_handlers(self) -> None:
        def handler(signum, _frame):
            if not self._shutdown.is_set():
                log(f"worker {self.id}: signal {signum}, finishing current job")
            self._shutdown.set()

        signal.signal(signal.SIGTERM, handler)
        signal.signal(signal.SIGINT, handler)

    # -- heartbeat ---------------------------------------------------------

    def _heartbeat_loop(self) -> None:
        """Renew our lease and liveness marker on a background thread.

        Runs on its own connection because a sqlite3 connection must not be
        shared between threads.  Deliberately keyed off `_heartbeat_stop`
        rather than `_shutdown`, so the lease keeps being renewed while a
        graceful shutdown waits for the in-flight job to finish.
        """
        conn = connect()
        try:
            while not self._heartbeat_stop.is_set():
                with self._job_lock:
                    job_id = self._current_job
                try:
                    store.heartbeat_worker(conn, self.id, job_id)
                    if job_id is not None:
                        store.renew_lease(conn, job_id, self.id, self.lease_ttl)
                except sqlite3.Error as exc:
                    # A transient lock timeout must not take the worker down;
                    # the lease has enough slack to survive a missed beat.
                    log(f"worker {self.id}: heartbeat failed: {exc}")
                self._heartbeat_stop.wait(self.heartbeat_interval)
        finally:
            conn.close()

    # -- job execution -----------------------------------------------------

    def _execute(self, job: dict) -> None:
        job_id, command = job["id"], job["command"]
        log(f"worker {self.id}: running {job_id}: {command}")

        with self._job_lock:
            self._current_job = job_id

        try:
            # start_new_session detaches the job from the worker's terminal,
            # so Ctrl+C during a graceful shutdown does not kill the very job
            # we promised to finish.
            popen_kwargs = {}
            if IS_POSIX:
                popen_kwargs["start_new_session"] = True
            else:
                popen_kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP

            proc = subprocess.Popen(
                command,
                shell=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                **popen_kwargs,
            )
            stdout, stderr = proc.communicate()
            exit_code = proc.returncode
            output = _tail(stderr or stdout)
        except OSError as exc:
            # The shell could not even be spawned. Treat as a failed attempt.
            exit_code, output = 127, f"failed to spawn command: {exc}"

        if exit_code == 0:
            store.complete_job(self.conn, job_id, exit_code)
            log(f"worker {self.id}: {job_id} completed")
        else:
            backoff_base = config.get(self.conn, "backoff_base")
            state = store.fail_job(
                self.conn, job_id, exit_code, output, backoff_base
            )
            log(
                f"worker {self.id}: {job_id} failed (exit {exit_code}) -> {state}"
            )

        with self._job_lock:
            self._current_job = None

    # -- main loop ---------------------------------------------------------

    def _should_stop(self) -> bool:
        if self._shutdown.is_set():
            return True
        if self._initial_ppid is not None and os.getppid() != self._initial_ppid:
            log(f"worker {self.id}: supervisor exited, stopping")
            return True
        if store.stop_requested(self.conn, self.id):
            log(f"worker {self.id}: stop requested, stopping")
            return True
        return False

    def run(self) -> int:
        self._install_signal_handlers()
        store.register_worker(self.conn, self.id, os.getpid(), socket.gethostname())
        log(f"worker {self.id}: started")

        heartbeat = threading.Thread(
            target=self._heartbeat_loop, name="heartbeat", daemon=True
        )
        heartbeat.start()

        try:
            while not self._should_stop():
                # Sweep claims whose owner died. Doing this at the top of every
                # tick means recovery needs no operator action -- any surviving
                # or restarted worker performs it.
                store.reap_expired_leases(self.conn)

                job = store.claim_job(self.conn, self.id, self.lease_ttl)
                if job is None:
                    # Interruptible sleep: a signal wakes us immediately.
                    self._shutdown.wait(self.poll_interval)
                    continue

                self._execute(job)
        finally:
            self._heartbeat_stop.set()
            heartbeat.join(timeout=5)
            store.unregister_worker(self.conn, self.id)
            self.conn.close()
            log(f"worker {self.id}: stopped")
        return 0


# --------------------------------------------------------------------------
# supervisor: `queuectl worker start --count N`
# --------------------------------------------------------------------------


def start_workers(count: int) -> int:
    if count < 1:
        raise ValueError("--count must be >= 1")

    conn = connect()
    # Startup sweep: if the previous run was killed, its jobs are recovered
    # here instead of waiting for the first poll tick.
    store.prune_stale_workers(conn)
    reclaimed = store.reap_expired_leases(conn)
    if reclaimed:
        log(f"recovered {len(reclaimed)} job(s) from a previous crash")

    env = dict(os.environ)
    # Pin the child to this queue directory even if it was resolved relatively.
    env["QUEUECTL_HOME"] = str(home())

    children: List[subprocess.Popen] = []
    for _ in range(count):
        children.append(
            subprocess.Popen(
                [sys.executable, "-m", "queuectl", "worker", "run-child"],
                env=env,
            )
        )
    log(f"started {count} worker process(es); Ctrl+C or `queuectl worker stop` to stop")

    stopping = threading.Event()

    def request_children_stop(signum=None, _frame=None) -> None:
        if stopping.is_set():
            return
        stopping.set()
        if signum is not None:
            log(f"supervisor: signal {signum}, stopping workers gracefully")
        ids = [_worker_id(child.pid) for child in children]
        try:
            store.request_stop(conn, ids)
        except sqlite3.Error as exc:
            log(f"supervisor: could not flag workers: {exc}")
        if IS_POSIX:
            for child in children:
                if child.poll() is None:
                    try:
                        os.kill(child.pid, signal.SIGTERM)
                    except ProcessLookupError:
                        pass

    signal.signal(signal.SIGTERM, request_children_stop)
    signal.signal(signal.SIGINT, request_children_stop)

    try:
        while any(child.poll() is None for child in children):
            time.sleep(0.2)
    finally:
        # Whatever ended the loop, make sure nothing is left running.
        request_children_stop()
        for child in children:
            try:
                child.wait(timeout=30)
            except subprocess.TimeoutExpired:
                log(f"supervisor: worker pid {child.pid} did not exit, killing")
                child.kill()
        conn.close()

    log("all workers stopped")
    return 0


def run_child() -> int:
    """Entry point for a supervised worker process."""
    return Worker().run()


# --------------------------------------------------------------------------
# `queuectl worker stop` -- invoked from a different terminal
# --------------------------------------------------------------------------


def stop_workers(timeout: float = 60.0) -> int:
    """Ask every live worker to finish its current job and exit."""
    conn = connect()
    try:
        store.prune_stale_workers(conn)
        workers = store.live_workers(conn)
        if not workers:
            print("no running workers")
            return 0

        store.request_stop(conn, [w["id"] for w in workers])

        # The DB flag alone would only take effect on the worker's next poll.
        # A direct signal makes shutdown immediate; the flag is the fallback
        # for a worker that is mid-job (and for platforms without POSIX
        # signals). Only workers with a fresh heartbeat are signalled, so a
        # recycled PID can never be hit.
        if IS_POSIX:
            for worker in workers:
                try:
                    os.kill(worker["pid"], signal.SIGTERM)
                except ProcessLookupError:
                    pass
                except PermissionError:
                    print(
                        f"cannot signal pid {worker['pid']}: permission denied",
                        file=sys.stderr,
                    )

        print(f"stop requested for {len(workers)} worker(s)")

        deadline = time.time() + timeout
        while time.time() < deadline:
            if not store.live_workers(conn):
                print("all workers stopped")
                return 0
            time.sleep(0.2)

        remaining = len(store.live_workers(conn))
        print(
            f"timed out after {timeout:.0f}s with {remaining} worker(s) "
            "still finishing their current job",
            file=sys.stderr,
        )
        return 1
    finally:
        conn.close()

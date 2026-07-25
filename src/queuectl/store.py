"""Queue operations: every state transition a job can undergo lives here.

The invariants this module is responsible for:

1. A job is claimed by at most one worker (see :func:`claim_job`).
2. A job can never sit in ``processing`` forever (see :func:`reap_expired_leases`).
3. Attempt accounting only counts attempts where the command actually ran to
   a verdict; a worker crash is charged to ``reclaims`` instead.
"""

from __future__ import annotations

import sqlite3
import uuid
from typing import Any, Dict, List, Optional

from queuectl import config
from queuectl.clock import now
from queuectl.db import write_tx
from queuectl.errors import DuplicateJob, InvalidJob, JobNotFound
from queuectl.models import (
    CLAIMABLE_STATES,
    COMPLETED,
    DEAD,
    FAILED,
    PENDING,
    PROCESSING,
    job_to_dict,
)

#: Upper bound on a single backoff delay, so a job with a large `attempts`
#: cannot schedule itself years into the future.
MAX_BACKOFF_SECONDS = 3600.0

#: Longest a worker row may go without a heartbeat before we treat the process
#: as gone. Four missed beats at the default heartbeat_interval of 5s -- long
#: enough to tolerate a loaded machine, short enough that `status` stops
#: reporting a killed worker quickly.
WORKER_STALE_AFTER = 20.0


# --------------------------------------------------------------------------
# enqueue / read
# --------------------------------------------------------------------------


def enqueue(conn: sqlite3.Connection, spec: Dict[str, Any]) -> Dict[str, Any]:
    """Insert a new pending job from a parsed job-spec dict."""
    if not isinstance(spec, dict):
        raise InvalidJob("job spec must be a JSON object")

    command = spec.get("command")
    if not isinstance(command, str) or not command.strip():
        raise InvalidJob("job spec requires a non-empty string 'command'")

    job_id = spec.get("id") or uuid.uuid4().hex[:12]
    if not isinstance(job_id, str) or not job_id.strip():
        raise InvalidJob("'id' must be a non-empty string when provided")

    # max_retries is snapshotted onto the row rather than read from config at
    # failure time, so that changing the config later cannot retroactively
    # dead-letter (or resurrect) jobs that are already in flight.
    max_retries = spec.get("max_retries", config.get(conn, "max_retries"))
    try:
        max_retries = int(max_retries)
    except (TypeError, ValueError):
        raise InvalidJob("'max_retries' must be an integer")
    if max_retries < 0:
        raise InvalidJob("'max_retries' must be >= 0")

    try:
        priority = int(spec.get("priority", 0))
    except (TypeError, ValueError):
        raise InvalidJob("'priority' must be an integer")

    timestamp = now()
    try:
        with write_tx(conn):
            conn.execute(
                "INSERT INTO jobs (id, command, state, attempts, max_retries, "
                "priority, created_at, updated_at, available_at) "
                "VALUES (?, ?, ?, 0, ?, ?, ?, ?, ?)",
                (
                    job_id,
                    command,
                    PENDING,
                    max_retries,
                    priority,
                    timestamp,
                    timestamp,
                    timestamp,
                ),
            )
    except sqlite3.IntegrityError:
        raise DuplicateJob(f"job {job_id!r} already exists")

    return get_job(conn, job_id)


def get_job(conn: sqlite3.Connection, job_id: str) -> Dict[str, Any]:
    row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
    if row is None:
        raise JobNotFound(f"no such job: {job_id}")
    return job_to_dict(row)


def list_jobs(
    conn: sqlite3.Connection, state: Optional[str] = None
) -> List[Dict[str, Any]]:
    if state:
        rows = conn.execute(
            "SELECT * FROM jobs WHERE state = ? "
            "ORDER BY priority DESC, created_at ASC, id ASC",
            (state,),
        ).fetchall()
    else:
        rows = conn.execute(
            "SELECT * FROM jobs ORDER BY priority DESC, created_at ASC, id ASC"
        ).fetchall()
    return [job_to_dict(row) for row in rows]


def state_counts(conn: sqlite3.Connection) -> Dict[str, int]:
    rows = conn.execute(
        "SELECT state, COUNT(*) AS n FROM jobs GROUP BY state"
    ).fetchall()
    return {row["state"]: row["n"] for row in rows}


# --------------------------------------------------------------------------
# claiming -- the concurrency-critical path
# --------------------------------------------------------------------------


def claim_job(
    conn: sqlite3.Connection, worker_id: str, lease_ttl: float
) -> Optional[Dict[str, Any]]:
    """Atomically move one claimable job to ``processing`` for this worker.

    Atomicity across separate OS processes comes from ``BEGIN IMMEDIATE``
    inside :func:`queuectl.db.write_tx`: it acquires SQLite's write lock on
    the database *file* before the SELECT runs, so a second worker process
    cannot read the same row and UPDATE it in between our SELECT and our
    UPDATE -- it blocks at its own BEGIN IMMEDIATE until we COMMIT, then
    re-runs its SELECT and sees the row already in ``processing``.
    """
    timestamp = now()
    placeholders = ", ".join("?" for _ in CLAIMABLE_STATES)

    with write_tx(conn):
        row = conn.execute(
            f"SELECT id FROM jobs WHERE state IN ({placeholders}) "
            "AND available_at <= ? "
            "ORDER BY priority DESC, created_at ASC, id ASC LIMIT 1",
            (*CLAIMABLE_STATES, timestamp),
        ).fetchone()
        if row is None:
            return None
        conn.execute(
            "UPDATE jobs SET state = ?, worker_id = ?, lease_expires_at = ?, "
            "updated_at = ? WHERE id = ?",
            (PROCESSING, worker_id, timestamp + lease_ttl, timestamp, row["id"]),
        )
        claimed_id = row["id"]

    return get_job(conn, claimed_id)


def renew_lease(
    conn: sqlite3.Connection, job_id: str, worker_id: str, lease_ttl: float
) -> bool:
    """Extend our claim on an in-flight job. Called from the heartbeat thread.

    Without this, any job that runs longer than the lease would be reclaimed
    and executed a second time -- i.e. duplicate execution.  The worker_id and
    state guards make the renewal a no-op if we already lost the claim.
    """
    timestamp = now()
    with write_tx(conn):
        cursor = conn.execute(
            "UPDATE jobs SET lease_expires_at = ? "
            "WHERE id = ? AND worker_id = ? AND state = ?",
            (timestamp + lease_ttl, job_id, worker_id, PROCESSING),
        )
        return cursor.rowcount > 0


# --------------------------------------------------------------------------
# terminal transitions
# --------------------------------------------------------------------------


def complete_job(conn: sqlite3.Connection, job_id: str, exit_code: int) -> None:
    """Mark a successful attempt. last_error is cleared: it describes the most
    recent *failure*, and there no longer is a relevant one."""
    timestamp = now()
    with write_tx(conn):
        conn.execute(
            "UPDATE jobs SET state = ?, attempts = attempts + 1, "
            "updated_at = ?, worker_id = NULL, lease_expires_at = NULL, "
            "last_exit_code = ?, last_error = NULL WHERE id = ?",
            (COMPLETED, timestamp, exit_code, job_id),
        )


def fail_job(
    conn: sqlite3.Connection,
    job_id: str,
    exit_code: int,
    error: str,
    backoff_base: float,
) -> str:
    """Record a failed attempt; schedule a retry or dead-letter the job.

    Returns the resulting state so the worker can log it.
    """
    timestamp = now()
    with write_tx(conn):
        row = conn.execute(
            "SELECT attempts, max_retries FROM jobs WHERE id = ?", (job_id,)
        ).fetchone()
        if row is None:
            raise JobNotFound(f"no such job: {job_id}")

        attempts = row["attempts"] + 1
        if attempts >= row["max_retries"]:
            # Retry budget exhausted -> dead letter queue.
            state, available_at = DEAD, timestamp
        else:
            # delay = base ** attempts, where attempts counts *completed*
            # attempts: with base 2 the first retry waits 2s, then 4s, 8s.
            delay = min(float(backoff_base) ** attempts, MAX_BACKOFF_SECONDS)
            state, available_at = FAILED, timestamp + delay

        conn.execute(
            "UPDATE jobs SET state = ?, attempts = ?, updated_at = ?, "
            "available_at = ?, worker_id = NULL, lease_expires_at = NULL, "
            "last_exit_code = ?, last_error = ? WHERE id = ?",
            (state, attempts, timestamp, available_at, exit_code,
             error or None, job_id),
        )
    return state


def retry_dead_job(conn: sqlite3.Connection, job_id: str) -> Dict[str, Any]:
    """Re-enqueue a dead job with a fresh retry budget."""
    timestamp = now()
    with write_tx(conn):
        row = conn.execute(
            "SELECT state FROM jobs WHERE id = ?", (job_id,)
        ).fetchone()
        if row is None:
            raise JobNotFound(f"no such job: {job_id}")
        if row["state"] != DEAD:
            raise InvalidJob(
                f"job {job_id!r} is in state {row['state']!r}, not {DEAD!r}"
            )
        # attempts resets to 0: a DLQ retry is a deliberate human act taken
        # after the root cause was addressed. Leaving attempts at max_retries
        # would send the job straight back to the DLQ on its first failure,
        # which makes the command nearly useless.
        conn.execute(
            "UPDATE jobs SET state = ?, attempts = 0, reclaims = 0, "
            "updated_at = ?, available_at = ?, worker_id = NULL, "
            "lease_expires_at = NULL WHERE id = ?",
            (PENDING, timestamp, timestamp, job_id),
        )
    return get_job(conn, job_id)


# --------------------------------------------------------------------------
# crash recovery
# --------------------------------------------------------------------------


def reap_expired_leases(conn: sqlite3.Connection) -> List[str]:
    """Return jobs whose owning worker died back to the queue.

    A SIGKILLed worker runs no cleanup handler, so recovery cannot depend on
    the dying process doing anything.  Instead every claim carries an
    expiry, and any *other* live worker (or the next `worker start`) sweeps
    claims whose expiry has passed.  Worst case delay is therefore
    lease_ttl + poll_interval.
    """
    timestamp = now()
    max_reclaims = config.get(conn, "max_reclaims")
    reclaimed: List[str] = []

    with write_tx(conn):
        rows = conn.execute(
            "SELECT id, reclaims FROM jobs "
            "WHERE state = ? AND COALESCE(lease_expires_at, 0) < ?",
            (PROCESSING, timestamp),
        ).fetchall()

        for row in rows:
            reclaims = row["reclaims"] + 1
            if reclaims > max_reclaims:
                # The job keeps taking its worker down with it. Dead-letter it
                # rather than let it cycle forever.
                conn.execute(
                    "UPDATE jobs SET state = ?, reclaims = ?, updated_at = ?, "
                    "worker_id = NULL, lease_expires_at = NULL, "
                    "last_error = ? WHERE id = ?",
                    (DEAD, reclaims, timestamp,
                     f"worker died {reclaims} times while running this job",
                     row["id"]),
                )
            else:
                # A crash is not a failed attempt: the command never returned
                # a verdict, so `attempts` is deliberately left alone.
                conn.execute(
                    "UPDATE jobs SET state = ?, reclaims = ?, updated_at = ?, "
                    "available_at = ?, worker_id = NULL, "
                    "lease_expires_at = NULL WHERE id = ?",
                    (PENDING, reclaims, timestamp, timestamp, row["id"]),
                )
            reclaimed.append(row["id"])

    return reclaimed


# --------------------------------------------------------------------------
# worker registry
# --------------------------------------------------------------------------


def register_worker(
    conn: sqlite3.Connection, worker_id: str, pid: int, host: str
) -> None:
    timestamp = now()
    with write_tx(conn):
        conn.execute(
            "INSERT INTO workers (id, pid, host, started_at, last_heartbeat, "
            "stop_requested, current_job) VALUES (?, ?, ?, ?, ?, 0, NULL) "
            "ON CONFLICT(id) DO UPDATE SET pid = excluded.pid, "
            "started_at = excluded.started_at, "
            "last_heartbeat = excluded.last_heartbeat, "
            "stop_requested = 0, current_job = NULL",
            (worker_id, pid, host, timestamp, timestamp),
        )


def heartbeat_worker(
    conn: sqlite3.Connection, worker_id: str, current_job: Optional[str]
) -> None:
    with write_tx(conn):
        conn.execute(
            "UPDATE workers SET last_heartbeat = ?, current_job = ? WHERE id = ?",
            (now(), current_job, worker_id),
        )


def unregister_worker(conn: sqlite3.Connection, worker_id: str) -> None:
    with write_tx(conn):
        conn.execute("DELETE FROM workers WHERE id = ?", (worker_id,))


def stop_requested(conn: sqlite3.Connection, worker_id: str) -> bool:
    row = conn.execute(
        "SELECT stop_requested FROM workers WHERE id = ?", (worker_id,)
    ).fetchone()
    # A missing row means someone pruned us as stale; treat that as "stop".
    return row is None or bool(row["stop_requested"])


def live_workers(conn: sqlite3.Connection) -> List[Dict[str, Any]]:
    """Workers that have heartbeated recently enough to be considered alive."""
    cutoff = now() - WORKER_STALE_AFTER
    rows = conn.execute(
        "SELECT * FROM workers WHERE last_heartbeat >= ? ORDER BY started_at",
        (cutoff,),
    ).fetchall()
    return [dict(row) for row in rows]


def prune_stale_workers(conn: sqlite3.Connection) -> int:
    """Drop registry rows for workers that stopped heartbeating.

    This matters for correctness of `worker stop`: signalling a PID we have
    not heard from is dangerous, because the OS may have recycled it for an
    unrelated process.
    """
    cutoff = now() - WORKER_STALE_AFTER
    with write_tx(conn):
        cursor = conn.execute(
            "DELETE FROM workers WHERE last_heartbeat < ?", (cutoff,)
        )
        return cursor.rowcount


def request_stop(
    conn: sqlite3.Connection, worker_ids: Optional[List[str]] = None
) -> int:
    """Set the stop flag on live workers; returns how many were flagged."""
    with write_tx(conn):
        if worker_ids is None:
            cursor = conn.execute("UPDATE workers SET stop_requested = 1")
        else:
            if not worker_ids:
                return 0
            placeholders = ", ".join("?" for _ in worker_ids)
            cursor = conn.execute(
                f"UPDATE workers SET stop_requested = 1 WHERE id IN ({placeholders})",
                tuple(worker_ids),
            )
        return cursor.rowcount

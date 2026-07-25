"""SQLite storage: connection setup, schema, and transaction helpers.

Why SQLite rather than a JSON file: every worker is a separate OS process, so
the queue needs a lock that is visible across processes.  SQLite gives us a
filesystem-level write lock and crash-safe commits for free; a JSON file would
require hand-rolled lock files with none of the durability guarantees.
"""

from __future__ import annotations

import os
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

SCHEMA_VERSION = 1

# Kept as individual statements rather than one script: executescript() issues
# an implicit COMMIT, which would silently end the transaction write_tx opened.
SCHEMA_STATEMENTS = (
    """
CREATE TABLE IF NOT EXISTS jobs (
    id               TEXT PRIMARY KEY,
    command          TEXT    NOT NULL,
    state            TEXT    NOT NULL,
    attempts         INTEGER NOT NULL DEFAULT 0,
    max_retries      INTEGER NOT NULL,
    priority         INTEGER NOT NULL DEFAULT 0,
    created_at       REAL    NOT NULL,
    updated_at       REAL    NOT NULL,
    -- earliest epoch time this job may be claimed (backoff gate)
    available_at     REAL    NOT NULL DEFAULT 0,
    -- while processing: epoch time after which the claim is considered lost
    lease_expires_at REAL,
    worker_id        TEXT,
    -- how many times a crashed worker's claim was reclaimed for this job
    reclaims         INTEGER NOT NULL DEFAULT 0,
    last_exit_code   INTEGER,
    last_error       TEXT
)
""",
    "CREATE INDEX IF NOT EXISTS idx_jobs_claimable ON jobs (state, available_at)",
    "CREATE INDEX IF NOT EXISTS idx_jobs_lease ON jobs (state, lease_expires_at)",
    """
CREATE TABLE IF NOT EXISTS workers (
    id             TEXT PRIMARY KEY,
    pid            INTEGER NOT NULL,
    host           TEXT    NOT NULL,
    started_at     REAL    NOT NULL,
    last_heartbeat REAL    NOT NULL,
    stop_requested INTEGER NOT NULL DEFAULT 0,
    current_job    TEXT
)
""",
    """
CREATE TABLE IF NOT EXISTS config (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
)
""",
)


def home() -> Path:
    """Directory holding all runtime state. Override with QUEUECTL_HOME."""
    return Path(os.environ.get("QUEUECTL_HOME", ".queuectl")).resolve()


def db_path() -> Path:
    return home() / "queue.db"


def connect() -> sqlite3.Connection:
    """Open a connection with the pragmas the concurrency model depends on."""
    path = db_path()
    path.parent.mkdir(parents=True, exist_ok=True)

    # isolation_level=None disables the sqlite3 module's implicit transaction
    # handling so that we can issue BEGIN IMMEDIATE ourselves -- that explicit
    # BEGIN is what makes job claiming atomic across processes.
    conn = sqlite3.connect(str(path), timeout=30.0, isolation_level=None)
    conn.row_factory = sqlite3.Row

    # WAL lets readers (status/list) run while a worker holds the write lock.
    conn.execute("PRAGMA journal_mode=WAL")
    # FULL fsyncs every commit: a machine-level crash cannot lose a state
    # transition. At this volume the cost is irrelevant, the safety is not.
    conn.execute("PRAGMA synchronous=FULL")
    # Rather than failing instantly on contention, block for up to 30s waiting
    # for the write lock. With N workers polling, contention is normal.
    conn.execute("PRAGMA busy_timeout=30000")

    init_schema(conn)
    return conn


def init_schema(conn: sqlite3.Connection) -> None:
    """Create tables once. Cheap no-op on every subsequent connection."""
    if conn.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION:
        return
    with write_tx(conn):
        for statement in SCHEMA_STATEMENTS:
            conn.execute(statement)
        conn.execute(f"PRAGMA user_version={SCHEMA_VERSION}")


@contextmanager
def write_tx(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """Run a block inside an exclusive write transaction.

    BEGIN IMMEDIATE takes SQLite's RESERVED write lock up front rather than
    lazily on first write.  Any other process that reaches BEGIN IMMEDIATE
    blocks (up to busy_timeout) until we COMMIT, so read-then-write sequences
    inside this block cannot interleave with another worker's.
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield conn
    except BaseException:
        conn.execute("ROLLBACK")
        raise
    conn.execute("COMMIT")

"""Persisted configuration.

Keys are written on the CLI in kebab-case (`config set max-retries 3`) and
stored in snake_case, so both spellings resolve to the same row.
"""

from __future__ import annotations

import sqlite3
from typing import Any, Dict

from queuectl.db import write_tx
from queuectl.errors import InvalidConfig

#: name -> (default, parser). Only these keys are accepted; a typo should be a
#: loud error rather than a silently ignored setting.
SETTINGS = {
    # Attempts a job gets before it is moved to the DLQ. Snapshotted onto each
    # job at enqueue time (see store.enqueue).
    "max_retries": (3, int),
    # delay = backoff_base ** attempts, read fresh on every failure.
    "backoff_base": (2.0, float),
    # How long a worker's claim on a job stays valid without a heartbeat.
    # This is the dominant term in worst-case crash recovery time.
    "lease_ttl": (30.0, float),
    # How often a worker renews the lease of its in-flight job.
    "heartbeat_interval": (5.0, float),
    # Idle sleep between claim attempts when the queue is empty.
    "poll_interval": (1.0, float),
    # Safety valve: a job whose worker keeps dying is dead-lettered after this
    # many crash reclaims, so a poison pill cannot loop forever.
    "max_reclaims": (10, int),
}


def normalize(key: str) -> str:
    normalized = key.strip().lower().replace("-", "_")
    if normalized not in SETTINGS:
        valid = ", ".join(sorted(k.replace("_", "-") for k in SETTINGS))
        raise InvalidConfig(f"unknown config key {key!r} (valid keys: {valid})")
    return normalized


def get(conn: sqlite3.Connection, key: str) -> Any:
    normalized = normalize(key)
    default, parse = SETTINGS[normalized]
    row = conn.execute(
        "SELECT value FROM config WHERE key = ?", (normalized,)
    ).fetchone()
    if row is None:
        return default
    try:
        return parse(row["value"])
    except (TypeError, ValueError):
        return default


def set_(conn: sqlite3.Connection, key: str, value: str) -> Any:
    normalized = normalize(key)
    _, parse = SETTINGS[normalized]
    # Reject garbage at write time rather than silently falling back to the
    # default on every later read.
    try:
        parsed = parse(value)
    except (TypeError, ValueError):
        raise InvalidConfig(
            f"invalid value {value!r} for {key}: expected {parse.__name__}"
        )
    with write_tx(conn):
        conn.execute(
            "INSERT INTO config (key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (normalized, str(parsed)),
        )
    return parsed


def all_(conn: sqlite3.Connection) -> Dict[str, Any]:
    return {key: get(conn, key) for key in sorted(SETTINGS)}

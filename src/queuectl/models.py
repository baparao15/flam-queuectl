"""Job states and the row -> public-JSON projection."""

from __future__ import annotations

import sqlite3
from typing import Any, Dict

PENDING = "pending"
PROCESSING = "processing"
COMPLETED = "completed"
FAILED = "failed"
DEAD = "dead"

ALL_STATES = (PENDING, PROCESSING, COMPLETED, FAILED, DEAD)

#: States a worker is allowed to claim from. `failed` is claimable directly
#: (gated by available_at) so that no separate failed->pending promoter has to
#: run; the backoff deadline lives on the row itself.
CLAIMABLE_STATES = (PENDING, FAILED)


def job_to_dict(row: sqlite3.Row) -> Dict[str, Any]:
    """Project a job row into the JSON shape the CLI contract promises.

    The assignment fixes the first seven keys; the rest are additive and exist
    so `dlq list` and debugging are useful.
    """
    from queuectl.clock import to_iso

    return {
        "id": row["id"],
        "command": row["command"],
        "state": row["state"],
        "attempts": row["attempts"],
        "max_retries": row["max_retries"],
        "created_at": to_iso(row["created_at"]),
        "updated_at": to_iso(row["updated_at"]),
        "priority": row["priority"],
        "available_at": to_iso(row["available_at"]),
        "lease_expires_at": to_iso(row["lease_expires_at"]),
        "worker_id": row["worker_id"],
        "reclaims": row["reclaims"],
        "last_exit_code": row["last_exit_code"],
        "last_error": row["last_error"],
    }

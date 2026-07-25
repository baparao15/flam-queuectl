"""Time helpers.

Two representations are used deliberately:

* Epoch floats are stored for every timestamp the queue *compares* against
  (``available_at``, ``lease_expires_at``, ``last_heartbeat``).  Numeric
  comparison in SQL is exact and has no formatting pitfalls.
* ISO-8601 UTC strings are produced only at the CLI boundary, because the
  job specification in the assignment shows ``created_at`` /``updated_at``
  in that format.
"""

from __future__ import annotations

import time
from datetime import datetime, timezone

ISO_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


def now() -> float:
    """Current wall-clock time as a UNIX epoch float."""
    return time.time()


def to_iso(epoch: float | None) -> str | None:
    """Render an epoch float as an ISO-8601 UTC string, or None."""
    if epoch is None:
        return None
    return datetime.fromtimestamp(epoch, timezone.utc).strftime(ISO_FORMAT)

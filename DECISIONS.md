# DECISIONS

Line references are to the state of the repo at the commit that adds this
file; the anchors quoted alongside them are stable if the numbers drift.

---

## 1. Which exact line(s) prevent two workers from claiming the same job, and why is that operation atomic across separate OS processes?

**`src/queuectl/db.py:117` — `conn.execute("BEGIN IMMEDIATE")`**, as used by
**`src/queuectl/store.py:135` `claim_job()`** (the `with write_tx(conn):` at
`store.py:150`, wrapping the `SELECT ... LIMIT 1` and the `UPDATE ... SET
state='processing'` that follows it).

The claim is a read-then-write: find one claimable row, then mark it as mine.
That sequence is only safe if no one else can act between the two halves.

`BEGIN IMMEDIATE` is what makes it safe. A plain `BEGIN` in SQLite is
*deferred*: it takes no lock until the first actual write, so two processes can
both run the `SELECT`, both see job `X`, and both proceed to `UPDATE` it — one
after the other — and job `X` runs twice. `BEGIN IMMEDIATE` instead acquires
the database's `RESERVED` write lock *at the BEGIN*, before our `SELECT` runs.

Why that holds **across separate OS processes** and not merely across threads:
the lock is not a Python object, a mutex, or anything in our address space. It
is taken by SQLite on the database *file* — on the OS's file-locking layer
(POSIX advisory byte-range locks, and in WAL mode the shared-memory index in
`queue.db-shm`). SQLite permits exactly one `RESERVED` lock holder at a time
per database file. A second `queuectl` process — started from a different
terminal, with a different PID, its own interpreter and its own connection —
that reaches `BEGIN IMMEDIATE` gets `SQLITE_BUSY` and, because of
`PRAGMA busy_timeout=30000` (`db.py:92`), *blocks* rather than failing. When
we `COMMIT` (`db.py:123`) it acquires the lock, and only then runs its own
`SELECT` — which now sees the row in `processing` and therefore skips it,
because the `WHERE state IN ('pending','failed')` filter at `store.py:151–155`
no longer matches.

So the mutual exclusion is: one writer per database file, enforced by the
kernel's file locks, held for the whole read-modify-write.

Two supporting details:

- **`isolation_level=None` (`db.py:82`)** is required for this to work at all.
  With the `sqlite3` module's default transaction handling, our explicit
  `BEGIN IMMEDIATE` would collide with the implicit one the module opens. That
  line is what lets us choose the locking mode instead of inheriting it.
- **`renew_lease()` (`store.py:169`)** guards on `worker_id = ? AND state =
  'processing'`, so a worker that has already lost a claim cannot extend it.

**How it is verified:** `tests/test_scenarios.py::scenario_exactly_once` runs N
jobs across 4 separate worker processes, where each job appends a line to its
own file. A duplicate execution shows up as a second line. Verified with 200
jobs across 8 workers — every file had exactly one line and every job recorded
`attempts == 1`.

---

## 2. A worker is SIGKILLed halfway through a job. Walk through, step by step, what state the job is in and how it eventually runs again. What is the worst-case delay before recovery?

The premise of `SIGKILL` is that **no code of ours runs**. There is no
handler, no `finally`, no atexit. So recovery cannot be something the dying
worker does — it has to be something another process can infer from what the
dead worker left behind in the database. That is the whole reason claims carry
an expiry.

Step by step, for a job `J` claimed by worker `W` at time `t₀`:

1. **`t₀` — claim.** `claim_job()` sets `state='processing'`,
   `worker_id='host:pid'`, and `lease_expires_at = t₀ + lease_ttl`
   (`store.py:160–162`). `lease_ttl` defaults to 30s.
2. **`t₀ … tₖ` — running.** `W`'s heartbeat thread (`worker.py:87
   _heartbeat_loop`) calls `renew_lease()` every `heartbeat_interval` (5s),
   pushing `lease_expires_at` forward to `now + 30`. This is what lets a job
   run for longer than one lease without being stolen — without it, any job
   outliving the lease would be executed twice.
3. **`tₖ` — SIGKILL.** `W` dies instantly. The heartbeat thread dies with it,
   so renewals stop. The row is left exactly as it was: `state='processing'`,
   `worker_id` still pointing at a PID that no longer exists,
   `lease_expires_at ≈ tₖ + 30` at the latest. **The job is stranded** — this
   is the state the crash rule is about, and immediately after the kill the
   test asserts precisely this.
   (Note the job's own child process is *not* killed: it was started with
   `start_new_session=True` at `worker.py:127`, so it is in its own process
   group. It finishes and its output is discarded, since no one is left to
   record a verdict. This is at-least-once delivery — see the caveat below.)
4. **`tₖ + ~30s` — the lease expires.** `lease_expires_at` is now in the past.
5. **Recovery.** Any *other* live worker calls `reap_expired_leases()`
   (`store.py:276`) at the top of every poll tick (`worker.py:189`), and
   `worker start` calls it once during startup (`worker.py:220`) so a restart
   recovers immediately rather than waiting for a tick. It selects
   `state='processing' AND COALESCE(lease_expires_at,0) < now` and resets those
   rows to `pending` with `available_at = now`, clearing `worker_id` and
   `lease_expires_at`. `queuectl status` performs the same sweep
   (`cli.py:94`), so recovery does not require a worker to be running at all.
6. **`tₖ + ~31s` — rerun.** The job is claimable again and the next
   `claim_job()` picks it up normally.

**Worst-case delay: `lease_ttl + poll_interval` = 30 + 1 = 31s**, comfortably
inside the 60s requirement. The worst case is a kill that lands immediately
after a heartbeat renewal, which buys the dead claim a full fresh lease. If
every worker is dead, the clock does not start over — `lease_expires_at` is an
absolute timestamp, so an operator restarting workers two hours later triggers
recovery at once.

Measured: `tests/test_scenarios.py -k crash --defaults` reclaims **29.9s**
after the kill with shipped defaults; with `lease-ttl` lowered to 5s it
reclaims in **4.8s**. Both match `lease_ttl + poll_interval`.

**A crash is not charged to `attempts`.** `reap_expired_leases()` increments a
separate `reclaims` counter (`store.py:297`) and leaves `attempts` untouched.
The reasoning: `attempts` means "the command ran and returned a verdict", and a
killed worker produced no verdict — we do not know whether the job would have
succeeded. Charging it would let three unlucky infrastructure restarts
dead-letter a perfectly good job. The safety valve is `max_reclaims` (default
10, `store.py:286`): a job that keeps taking its worker down with it is a
poison pill and is dead-lettered rather than allowed to cycle forever.

**Trade-offs I accepted:**

- **At-least-once, not exactly-once.** A job killed at 99% completion runs
  again from the start, and its side effects happen twice. Genuine
  exactly-once would need the job itself to be idempotent or a transactional
  outbox — neither is available when the payload is an arbitrary shell string.
  This is the standard queue trade-off and I chose the same side as SQS,
  Sidekiq and Celery.
- **Recovery latency is tunable but not free.** Lowering `lease_ttl` shortens
  worst-case recovery but increases the chance that a GC pause or an overloaded
  machine delays a heartbeat past the lease, letting a *live* worker's job be
  stolen and run twice. 30s against a 5s heartbeat gives six missed beats of
  slack, which is why the default is not lower.
- **Wall-clock dependent.** Leases compare `time.time()` values written by
  different processes. On one machine that is fine. Across machines sharing a
  filesystem, clock skew would break it, and the lease would need to come from
  the database (`strftime('%s','now')`) instead.

---

## 3. Does `dlq retry` reset `attempts`? Why is that the right call?

**Yes — `attempts` is reset to 0** (`store.py:245 retry_dead_job()`, the
`SET state='pending', attempts=0, reclaims=0` at `store.py:263–266`).

A job reaches the DLQ only after exhausting its budget, so it arrives with
`attempts == max_retries`. If `dlq retry` preserved that, the job would be
re-enqueued with **zero** retries remaining: the first failure would send it
straight back to `dead`, and the retry/backoff machinery would be entirely
bypassed. `dlq retry` would effectively mean "try one more time, right now",
which is not what the command claims to do.

The deciding argument is what a DLQ retry *means*. Automatic retries handle
transient faults, and the DLQ is where jobs land when that assumption has been
proven wrong. Retrying from the DLQ is therefore never automatic — it is a
human action taken *after* something changed: the dependency is back, the typo
in the command is fixed, the disk has space. That is a new bet, not a
continuation of the old one, so it deserves a full budget.

`reclaims` is reset for the same reason.

**What I gave up:** the row no longer remembers how many times it failed
historically — `attempts` reads 0 for a job that has already burned three
attempts. If that history mattered (say, for alerting on chronically bad
jobs), I would keep a `total_attempts` column that never resets and let
`attempts` remain the per-round budget counter. I did not add it because
nothing in the requirements consumes it, and the `updated_at`/`last_error`
fields already carry enough forensics for the DLQ listing.

**The alternative I considered:** a `--reset/--no-reset` flag defaulting to
reset. Rejected as speculative — no requirement asks for it, and an option
whose non-default value produces a job that dies on first failure is a footgun
rather than a feature.

---

## 4. What designs did you consider and reject for `worker stop` (cross-process signalling), and why?

**Chosen: a registry row per worker in SQLite, plus `SIGTERM` to the
registered PID.** Every worker inserts itself into the `workers` table at
startup (`store.py:328 register_worker`) and heartbeats into it. `worker stop`
(`worker.py:290`) sets `stop_requested = 1` on every live row
(`store.py:392 request_stop`) *and* sends `SIGTERM` to each PID
(`worker.py:310`).

Both halves earn their place. The signal makes an **idle** worker exit
immediately instead of at its next poll. The DB flag covers the case the
signal cannot: a worker that is **mid-job** ignores the interrupt until its
command finishes, and the flag is the durable record of the request that
survives until it is next in a position to act on it. The flag is also the
only mechanism on Windows, where `os.kill(pid, SIGTERM)` maps to
`TerminateProcess` and would kill the worker outright — the opposite of
graceful — which is why the signal is guarded by `IS_POSIX` (`worker.py:307`).

One safety property worth calling out: **only workers with a fresh heartbeat
are signalled.** `stop_workers()` calls `prune_stale_workers()` first
(`worker.py:294`, `store.py:377`), which deletes rows older than 20s. Without
that, `queuectl` could `kill` a PID belonging to a long-dead worker that the
OS had since recycled for an unrelated process — signalling a stranger's
process, as root, is a genuinely dangerous bug and the pruning is what
prevents it.

**Rejected — PID files in a directory (`.queuectl/workers/<pid>.pid`).** The
conventional answer, and the one I started with. It needs no schema, but a
`SIGKILL`ed worker leaves its file behind forever, so the "is this worker
alive?" question comes back anyway and has to be answered with `kill(pid, 0)`
or `/proc` — which is exactly the recycled-PID hazard above, now without a
heartbeat to disambiguate. It also puts liveness in a second source of truth
that can disagree with the database, and it needs its own crash-consistency
story (partially-written files, stale directories). Since the database is
already there, already crash-safe, and already the thing every command opens,
a table costs less than a parallel filesystem protocol.

**Rejected — a control socket per worker (Unix domain socket or named pipe).**
The most capable option: real request/response, so `stop` could report what
each worker is doing, and it could address a single worker rather than all of
them. Rejected as disproportionate. It adds a listener thread to every worker,
a wire protocol, connection and partial-read handling, socket-file cleanup
after a crash, and a Windows story — a substantial amount of machinery whose
only user is a command that takes no arguments and means "everyone stop". If
per-worker control or a `worker pause`/`worker drain` command were required,
this is what I would build.

**Rejected — a single global stop flag in the config table.** Two lines of
code and no signals at all. Rejected because the flag has no owner: it must be
cleared before workers may start again, so a crash between "set" and "clear"
leaves the queue in a state where every newly started worker exits instantly,
and a `worker stop` racing a `worker start` silently kills the new workers.
Per-worker rows have no such window — a new worker inserts its own row with
`stop_requested = 0`, so a stop aimed at the previous generation cannot touch
it.

**Rejected — process-group signalling (`kill(-pgid)`).** Elegant for workers
started by one supervisor, and useless for the requirement that actually
matters: workers started from *separate terminals* are in different process
groups and different sessions, so a single `killpg` cannot reach them. It
would solve the easy half of the problem and silently fail the hard half.

---

## 5. If priorities were added tomorrow (high-priority jobs jump the queue), which parts of your design survive unchanged and which break?

Mostly survives — I put the seam in deliberately. The `jobs` table already
carries a `priority INTEGER NOT NULL DEFAULT 0` column (`db.py:29`), every
ordering clause is already `ORDER BY priority DESC, created_at ASC, id ASC`
(`store.py:154`, `store.py:113`), `enqueue()` already accepts and validates a
`priority` field (`store.py:71–74`), and `job_to_dict()` already exposes it.
Enqueue `{"id":"x","command":"...","priority":10}` today and it jumps the
queue. What is genuinely missing is a `--priority` flag on `enqueue` as a
convenience over hand-written JSON, and documentation.

**Survives unchanged:**

- **The atomicity argument.** `BEGIN IMMEDIATE` is indifferent to the `ORDER
  BY`. Priority changes *which* row the `SELECT` returns, not whether two
  processes can return the same one. This is the whole reason ordering was
  worth keeping inside a single SQL statement rather than in Python.
- **Crash recovery.** Leases and the reaper key off `state` and
  `lease_expires_at`; a reclaimed job returns to `pending` and re-enters the
  queue at its own priority automatically.
- **Retry/backoff and the DLQ.** They act on a job's own row and never
  consider ordering.
- **`worker stop`, the registry, config, persistence, the CLI contract.**
  Untouched.
- **Index coverage.** `idx_jobs_claimable(state, available_at)` still filters
  the candidate set; only the final sort changes.

**What breaks or needs care:**

- **Starvation.** The real cost of priorities, and not a code change — a
  steady stream of high-priority work means a `priority=0` job may never run.
  The fix is a policy decision (ageing: order by `priority + elapsed/k`, or a
  weighted lottery across priority bands), and it needs to be made
  deliberately rather than discovered in production.
- **Index efficiency.** With enough jobs the sort is no longer free;
  `idx_jobs_claimable` would want to become `(state, priority DESC,
  available_at)` so the claim stays an index scan instead of sorting the whole
  pending set.
- **The DLQ ordering assumption.** `dlq list` inherits the same `ORDER BY`, so
  the DLQ would silently stop being chronological. For a forensic listing that
  is the wrong default — it should be pinned to `updated_at DESC` explicitly.
- **`dlq retry` semantics.** A retried job keeps its original priority, which
  is probably right, but it becomes a question someone has to answer rather
  than an obvious default.
- **My tests.** `scenario_exactly_once` assumes nothing about order and is
  fine; anything that later asserts FIFO would need updating. Nothing does
  today.

**What would actually break** is only if priority had to be *mutable* — a
`queuectl priority set <id> <n>` command. Changing the priority of a job that
is already `processing` has no effect on the run in flight, and the ordering
of a job sitting in `failed` interacts with `available_at` in a way I have not
thought through. That is the part I would design rather than assume.

---

## Configuration semantics (required by the system requirements)

Config changes affect already-enqueued jobs **asymmetrically, and on purpose**:

- **`max-retries` does NOT affect existing jobs.** It is snapshotted onto each
  row at enqueue time (`store.py:63`, the `max_retries` column), which is also
  why it appears in the job JSON the assignment specifies. A job's retry
  budget is therefore fixed at the moment it is created. Otherwise
  `config set max-retries 1` would retroactively dead-letter every in-flight
  job that had already used one attempt — a config change silently destroying
  queued work.
- **`backoff-base` DOES affect existing jobs.** It is read fresh on every
  failure (`worker.py:150`, passed into `fail_job()`), so the next delay uses
  the current value. Backoff is a live operational dial: when a downstream
  dependency is struggling you raise it and expect the queue to back off
  *now*, including for jobs already retrying.
- **`lease-ttl`, `heartbeat-interval`, `poll-interval` are read at worker
  startup** (`worker.py:62–64`), so changing them requires restarting workers.
  A running worker's timing does not shift underneath it.

---

## Storage choice

SQLite, in WAL mode with `synchronous=FULL` (`db.py:86–92`).

Chosen over a JSON file because the locking story has to hold for separate OS
processes, and hand-rolled `flock`/atomic-rename over a JSON file gives no
crash-atomic multi-row updates and no `BEGIN IMMEDIATE` equivalent — a queue
that loses or duplicates a job at exactly the wrong moment is disqualifying,
and file locking is where that bug lives.

`synchronous=FULL` fsyncs every commit, so a power loss cannot lose a state
transition. It costs throughput, which at this scale is irrelevant next to the
`fork`+`exec` of the job's own shell. WAL is what keeps `status` and `list`
readable while a worker holds the write lock.

The honest limitation: **SQLite is single-writer**. Every claim serialises on
one lock, so this design scales to tens of workers on one machine, not to a
distributed fleet. Crossing that line means Postgres (`SELECT ... FOR UPDATE
SKIP LOCKED`) or Redis. `claim_job()` is the only function that would need to
change — which is the point of keeping it as one small function.

---

## Known gaps

Stated plainly rather than discovered in review:

- **`worker stop` is all-or-nothing.** No `--worker <id>`, no drain-without-
  exit. See the control-socket discussion above.
- **No job timeout.** A command that hangs forever holds its lease forever,
  because the heartbeat keeps renewing it. Nothing recovers it short of
  killing the worker. Adding a `timeout` field and a `proc.wait(timeout)` in
  `_execute()` is the natural fix and is on the bonus list.
- **Job output beyond a 2000-character tail of the last failure is
  discarded** (`worker.py:37`). Enough to diagnose from `dlq list`, not a
  substitute for real log capture.
- **One signal path is verified, one is still only argued.** This was
  developed on Windows. What *is* demonstrated there:

  - **SIGINT (Ctrl+C) reaches the handler and shuts down cleanly.** A real
    `worker start --count 3` session logs `signal 2, finishing current job`
    followed by `stopped` for all three workers, then `all workers stopped`.
  - **A graceful stop finishes the in-flight job.** With an 8s job running,
    `worker stop` issued from another process blocked for 7.9s and the job
    ended `completed`, not abandoned.
  - **SIGKILL recovery**, simulated with `TerminateProcess` — faithful in that
    no handler runs, though not the same syscall.

  What is *not* verified: **`SIGTERM` delivered mid-job on POSIX**. Windows
  maps `os.kill(pid, SIGTERM)` to `TerminateProcess`, which kills outright, so
  the combination "signal arrives while a command is running, worker still
  finishes it" cannot be exercised here — the two halves are each verified
  separately but not together. It is the first thing to re-run on Linux.

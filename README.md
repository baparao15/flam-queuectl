# queuectl

A CLI-driven background job queue: persistent jobs, multiple worker processes
across separate terminals, exponential-backoff retries, a dead letter queue,
and crash recovery that survives `SIGKILL`.

Python 3.9+, standard library only — no runtime dependencies.

> **Demo recording:** _TODO — add link before submitting. Run `./demo.sh`
> with a screen recorder running; it is a scripted ~2 minute walkthrough._

---

## Setup

```bash
git clone <repo-url> && cd queuectl
```

Run it straight from the clone (no install):

```bash
./queuectl status
```

Or install it so `queuectl` is on your `PATH`:

```bash
pip install -e .
```

Both give the same CLI; the rest of this README uses `./queuectl`.

State lives in `./.queuectl/queue.db` relative to the working directory.
Override with `QUEUECTL_HOME`:

```bash
QUEUECTL_HOME=/tmp/myqueue ./queuectl status
```

### Running on Windows

The graded path is bash + `python3`. The CLI also runs on Windows, with two
differences worth knowing:

| | bash / Git Bash | Windows CMD | PowerShell |
|---|---|---|---|
| Invoke | `./queuectl` | `.\queuectl` | `.\queuectl` |
| JSON spec | `'{"id":"a","command":"echo hi"}'` | `"{\"id\":\"a\",\"command\":\"echo hi\"}"` | `'{""id"":""a"",""command"":""echo hi""}'` |
| Flag form | `--id a --command "echo hi"` | *(identical)* | *(identical)* |

The `.\` prefix is required in CMD when `NoDefaultCurrentDirectoryInExePath`
is set, which is the Windows default. The JSON quoting differs because neither
CMD nor PowerShell passes inner double quotes through the way a POSIX shell
does — the JSON itself is identical, only the escaping changes. **On Windows,
prefer the flag form** and the problem disappears.

Windows is a development convenience, not the target: `os.kill` there maps to
`TerminateProcess`, so a graceful `SIGTERM` cannot be expressed. `worker stop`
still shuts down gracefully via the database stop flag, and the in-flight job
still finishes. See the platform caveat under Testing.

---

## Usage

### Enqueue

Two equivalent forms. The JSON spec matches the assignment's interface:

```bash
./queuectl enqueue '{"id":"job1","command":"echo hello"}'
```

The flag form does the same thing without any JSON, so it behaves identically
in bash, cmd.exe and PowerShell:

```bash
./queuectl enqueue --id job1 --command "echo hello"
```

`id` is optional (a short random one is generated), `command` is required.
`--max-retries` and `--priority` may be set per job. Pass `-` as the spec to
read JSON from stdin.

### Run workers

`worker start` runs in the **foreground** and blocks until stopped:

```bash
./queuectl worker start --count 3
```

Open more terminals and run it again — those workers are separate OS
processes contending for the same queue, and the concurrency guarantees hold
across all of them.

Stop them gracefully from **any other terminal**; in-flight jobs finish first:

```bash
./queuectl worker stop
```

`Ctrl+C` (SIGINT) and SIGTERM in the worker's own terminal do the same thing.

### Inspect

```bash
./queuectl status                      # counts per state + live workers
./queuectl list                        # all jobs, as a table
./queuectl list --state pending        # filter by state
./queuectl list --state failed --json  # JSON array on stdout, nothing else
```

Valid states: `pending`, `processing`, `completed`, `failed`, `dead`.

### Dead letter queue

```bash
./queuectl dlq list              # dead jobs with their last error
./queuectl dlq retry job1        # re-enqueue with a fresh retry budget
```

### Configuration

```bash
./queuectl config list
./queuectl config set max-retries 5
./queuectl config set backoff-base 2
./queuectl config get backoff-base
```

| Key | Default | Meaning |
|---|---|---|
| `max-retries` | 3 | Attempts before a job is dead-lettered |
| `backoff-base` | 2 | `delay = base ** attempts` seconds |
| `lease-ttl` | 30 | How long a worker's claim survives without a heartbeat |
| `heartbeat-interval` | 5 | How often a worker renews its claim |
| `poll-interval` | 1 | Idle sleep between claim attempts |
| `max-reclaims` | 10 | Crash reclaims before a job is treated as a poison pill |

`max-retries` is snapshotted onto each job at enqueue time, so changing it does
not affect jobs already in the queue. `backoff-base` is read fresh on every
failure, so it *does*. That asymmetry is deliberate — see
[DECISIONS.md](DECISIONS.md).

### A complete session

```bash
./queuectl enqueue '{"id":"ok","command":"echo hello"}'
./queuectl enqueue '{"id":"bad","command":"exit 1"}'
./queuectl worker start --count 2      # blocks; Ctrl+C when done
# ... in another terminal:
./queuectl status
./queuectl list --state dead --json
./queuectl dlq retry bad
./queuectl worker stop
```

---

## Architecture

```
                      enqueue / list / status / dlq / config
                                      |
  worker start --count N              v
        |                    +-------------------+
        +--> worker process  |   .queuectl/      |
        +--> worker process  |     queue.db      |   SQLite, WAL,
        +--> worker process  |   (jobs, workers, |   synchronous=FULL
                    ^        |    config)        |
   (more workers    |        +-------------------+
    from other      |                 ^
    terminals) -----+-----------------+
```

| Module | Responsibility |
|---|---|
| `cli.py` | Argument parsing and output formatting; the interface contract |
| `worker.py` | Worker loop, signal handling, supervisor, `worker stop` |
| `store.py` | Every job state transition; the claim and the reaper |
| `db.py` | Connection pragmas, schema, `BEGIN IMMEDIATE` transaction helper |
| `config.py` | Persisted settings with validation |
| `models.py` | States and the row → JSON projection |
| `clock.py` | Epoch floats internally, ISO-8601 at the CLI boundary |

### Job lifecycle

```
                  claim                success
   pending ----------------> processing ---------> completed
      ^                        |    |
      |    lease expired       |    | non-zero exit, attempts < max_retries
      +------------------------+    v
      |    (worker crashed)       failed
      |                             |
      |   backoff elapsed           | attempts >= max_retries
      +-----------------------------+
                                    v
                                  dead  --- dlq retry ---> pending
```

`failed` jobs are claimed directly once their backoff deadline passes, so
there is no separate process promoting them back to `pending`.

### The two guarantees

**A job is never run by two workers at once.** Claiming is a `SELECT` followed
by an `UPDATE` inside a `BEGIN IMMEDIATE` transaction. That takes SQLite's
write lock on the database *file* before the `SELECT` runs, so a second worker
process blocks until the first commits and then sees the row already in
`processing`. The lock is enforced by the OS, which is why it works across
separate processes and terminals rather than only across threads.

**A job never sits in `processing` forever.** A `SIGKILL`ed worker runs no
cleanup code, so recovery cannot depend on the dying process. Instead each
claim carries `lease_expires_at`, which the owning worker renews from a
heartbeat thread. If the worker dies the renewals stop, and any other live
worker — or the next `worker start`, or `queuectl status` — sweeps the expired
claim back to `pending`. Worst case is `lease_ttl + poll_interval` = **31s**
with the shipped defaults, measured at 29.9s.

Both are argued in detail, with line references, in
[DECISIONS.md](DECISIONS.md).

---

## Testing

```bash
python3 tests/test_scenarios.py
```

This drives the real CLI as a subprocess — it does not import the package —
so it exercises the same interface contract a reviewer's script would. It
covers the five required scenarios:

| # | Scenario | What it asserts |
|---|---|---|
| 1 | A basic job completes | `completed`, `attempts == 1`, exit code 0 |
| 2 | Retry, backoff, DLQ | 3 attempts, ≥6s of real backoff (2s + 4s), lands in `dead`, `dlq retry` resets `attempts` |
| 3 | Many jobs, many workers | Each job writes to its own file; every file has exactly one line |
| 4 | `SIGKILL` mid-job | Job is stranded in `processing`, then reclaimed within the 60s budget and completed; a crash does not consume an attempt |
| 5 | Full restart | Jobs and config survive with nothing running |

Useful flags:

```bash
python3 tests/test_scenarios.py -k crash --defaults   # crash test with the shipped 30s lease
python3 tests/test_scenarios.py -k once --jobs 200 --workers 8   # heavier concurrency stress
python3 tests/test_scenarios.py --keep                # keep the temp queue dirs for inspection
```

Each scenario runs against its own throwaway `QUEUECTL_HOME`.

**Last run:** all 5 scenarios pass; the exactly-once scenario also verified at
200 jobs across 8 worker processes.

**Platform caveat:** this was developed on Windows. Ctrl+C (SIGINT) is
verified there — workers log `signal 2, finishing current job` and exit
cleanly — and a graceful stop is verified to finish the in-flight job (an 8s
job held `worker stop` for 7.9s and ended `completed`). What cannot be
exercised on Windows is `SIGTERM` delivered *mid-job*, because `os.kill` maps
to `TerminateProcess` and kills outright. Re-run this suite on Linux before
relying on that path; see the closing section of DECISIONS.md.

---

## Demo

`demo.sh` is a scripted ~2 minute walkthrough covering config, enqueue,
backoff, the DLQ, `dlq retry`, a hard-killed worker recovering, and graceful
shutdown. Start a screen recorder and run:

```bash
./demo.sh
```

It resets the queue first, so it is safe to re-run until you get a take you
like. It lowers `lease-ttl` to 5s so crash recovery is watchable on camera;
the shipped default of 30s is what the 31s worst case refers to.

---

## Manual crash test

```bash
./queuectl enqueue '{"id":"slow","command":"sleep 45"}'
./queuectl worker start --count 1        # terminal 1, blocks

# terminal 2:
./queuectl list --state processing        # slow is running
pkill -9 -f "queuectl worker"             # hard kill, no cleanup runs
./queuectl list --state processing        # still stranded in processing
./queuectl worker start --count 1         # restart in terminal 1
# within ~31s:
./queuectl list --state processing --json # reclaims: 1, and a new worker_id
```

On Windows use `taskkill /F /PID <pid>` instead of `pkill` — Git Bash's `kill`
operates on MSYS PIDs and cannot signal a native Windows process. Get the PID
from `queuectl status`.

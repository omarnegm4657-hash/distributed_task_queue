# Distributed Task Queue

A Python task queue with a durable broker, independent gRPC workers, a CLI, and a live web dashboard. Clients submit named tasks and retrieve their results. Workers pull assignments from a shared queue as execution slots become free. Tasks can wait in the queue while all workers are offline.

## Windows quick start

From the project folder in PowerShell, create an environment and install the project. Python 3.11 or newer is required.

```powershell
py -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e .
```

Open three PowerShell terminals in the project folder. Run the broker in the first:

```powershell
.\.venv\Scripts\python.exe -m taskqueue broker
```

Run a worker in each of the other two terminals:

```powershell
.\.venv\Scripts\python.exe -m taskqueue worker --name worker-a
```

```powershell
.\.venv\Scripts\python.exe -m taskqueue worker --name worker-b --slots 2
```

Open the dashboard at **http://127.0.0.1:8000**. To submit and retrieve a task from another terminal:

```powershell
$task = .\.venv\Scripts\python.exe -m taskqueue submit sum_numbers --args-file examples/sum.json | ConvertFrom-Json
.\.venv\Scripts\python.exe -m taskqueue status $task.id
.\.venv\Scripts\python.exe -m taskqueue result $task.id
```

`result` exits with code 2 if the task is still pending or running, and 1 if it failed. The completed example returns a sum of 108 and a count of 6. Built-in tasks are `sum_numbers`, `word_count`, and `count_primes`. Use `--task <name>` on a worker to restrict it to a handler. Repeat the option for multiple handlers.

The broker writes to `.taskqueue/queue.sqlite3` by default. Use `--db` for an explicit database path. Reuse that path to recover tasks after a restart.

## Dashboard workflow

1. Choose a task type, enter its arguments, and select **Add to pending**. Edit or remove individual drafts before submission. The browser remembers pending tasks and the most recently started batch for that dashboard address. You can draft tasks while disconnected. Start Execution becomes available when a batch-capable broker is connected.
2. Select **Start Execution** to submit the whole batch, up to 40 tasks and 1 MiB of request data. The broker validates every item before committing the batch. If the connection drops before confirmation, use **Retry submission** to recover that batch without creating duplicate tasks.
3. Follow assignments, retries, and results in **Live execution**. The movement indicators come from persisted broker events. A running assignment uses a processing indicator because the handlers do not report partial progress. Use a worker's **View all completed** control to filter the task history by worker.
4. Inspect completed tasks individually as they return. The dashboard formats results by task type, includes attempt details and readable errors, and keeps raw JSON under an expandable section. Unique word count is case-insensitive and splits on whitespace, keeping punctuation attached to tokens.

The queue totals cover all broker tasks. Batch execution time runs from its first claim to the last terminal outcome, including any retry delay between those points. Throughput counts terminal outcomes per second during that interval. Each task's execution time sums the broker-observed duration of its attempts and excludes time spent waiting for a claim.

## Linux and macOS

Use `python3 -m venv .venv` and `.venv/bin/python -m pip install -e .`. Run the same commands using `.venv/bin/python` in place of the Windows executable.

## Workers on separate computers over a LAN

1. Install the project on the broker computer and on each worker computer. Use the same version of the project across them. A worker needs an installed handler and a way to reach the broker. It does not need the SQLite database or a shared directory.
2. Find the broker's LAN IPv4 address with `ipconfig` on Windows. Keep the HTTP dashboard local to the broker unless you also need browser access from another device. For example, if its LAN address is `192.168.1.20`:

   ```powershell
   .\.venv\Scripts\python.exe -m taskqueue broker --grpc-host 192.168.1.20 --grpc-port 50051
   ```

3. If Windows Firewall blocks inbound connections, allow TCP port 50051 on the broker's Private network profile for the worker addresses. The following example is for an administrator PowerShell terminal and assumes worker addresses `192.168.1.21` and `192.168.1.22`. Use your actual addresses:

   ```powershell
   New-NetFirewallRule -DisplayName "Course Task Queue gRPC" -Direction Inbound -Action Allow -Protocol TCP -LocalPort 50051 -RemoteAddress 192.168.1.21,192.168.1.22 -Profile Private
   ```

4. On each worker computer, check routing with `Test-NetConnection 192.168.1.20 -Port 50051`, then run:

   ```powershell
   .\.venv\Scripts\python.exe -m taskqueue worker --broker 192.168.1.20:50051 --name lab-worker-a
   ```

   Give the second worker a different name. On the broker computer, submit several `count_primes` tasks. Check the Workers and Attempts views for different worker names. No worker endpoint configuration is needed at the broker.

The LAN setup is for a trusted private network. The application uses unencrypted gRPC and HTTP and has no client authentication. Keep its ports off the public internet.

## Architecture and failure behavior

```text
CLI / dashboard ──HTTP──► broker ──► SQLite on the broker host
                            ▲
                            │ gRPC: claim, renew lease, send result
                       worker A / worker B / ...
```

- Submission commits the task and its history before the broker returns an ID. The HTTP API accepts a task name and JSON arguments. `POST /api/tasks` submits work, `GET /api/tasks/{id}` returns status, attempts, and the result or error. `GET /api/tasks` lists tasks, and `GET /api/workers` and `GET /api/overview` report broker and worker state. POST /api/batches commits the batch, GET /api/batches/{id} returns its tasks and results, and GET /api/events?after=<sequence> reads the next page of persisted events.
- Each free worker slot claims the oldest eligible task it can handle. The database serializes writes during the check-and-claim operation and enforces one active attempt per task and per slot. Separate tasks can complete in any order. Faster workers return for more work sooner.
- A worker keeps its lease alive while its task process runs. By default the lease lasts 30 seconds, renewals occur every 5 seconds, and an attempt has a 120-second deadline. On expiry or a retryable handler error the broker can schedule another attempt. The default is three total attempts with 1- and 2-second backoffs. A permanent handler error or exhausted attempts produces a terminal failure.
- The broker remains authoritative for time and attempt ownership. A worker reports results with its attempt token. The broker rejects an expired or replaced attempt and returns the same acknowledgement for a duplicate of an already recorded report. Claims, attempts, queue state, and results survive broker process restarts with the same database.
- **At-least-once execution with bounded attempts.** When a suitable worker is available, a task remains eligible until claimed, and a lost attempt can be delivered again within the retry budget. If a worker performs the task and loses its connection before the broker records the outcome, another worker may execute it again, potentially while the first attempt is still running. Delivery and recovery depend on a live broker, an eligible worker, and remaining attempts. Repeated failures can exhaust the budget before any handler finishes. The broker records a single terminal outcome. Task handlers that write to external systems must implement their own idempotency, typically keyed by the logical task. Client submission idempotency keys prevent a retried submission from creating another task. They cannot undo a handler's external side effects.
- **Graceful shutdown.** Press Ctrl+C in a worker terminal to stop claiming new tasks and drain current ones. The default drain window is 30 seconds, configurable with `--grace`. Active tasks continue renewing their leases while they drain. A forced worker stop or an expired drain window leaves remaining attempts eligible for recovery after lease expiry.
- **Single broker.** The system is temporarily unavailable during a broker outage. Restart recovery needs the database intact on the broker host. There is no automatic takeover if that host or disk is lost. Results and worker history are retained in the database indefinitely for this version. Use a separate database for an independent run or benchmark.

To add a handler, register its name, validator, callable, and example arguments in `taskqueue/handlers.py`. Deploy that registry to the broker and workers that should execute it. A handler can raise `RetryableError` for recoverable errors. Keep arguments and results JSON-compatible and bounded.

## Benchmark

The benchmark launches isolated brokers and separate real worker processes. It compares one worker with multiple one-slot workers on identical `count_primes` tasks, checks equality of the results, and reports each worker's completions. The measurement is the time from first claim to last committed result, which includes task-process startup, work, and result reporting. It excludes task submission and broker startup. Reported speedup is the one-worker median divided by the multi-worker median.

```powershell
.\.venv\Scripts\python.exe -m taskqueue benchmark --workers 4 --tasks 12 --limit 400000 --repeats 3 --output .taskqueue/benchmark.json
```

The saved JSON includes elapsed time, throughput in tasks per second, speedup, per-worker counts, and the workload. Results from this command are same-machine measurements. More workers can add overhead or saturate the same CPU.

## Run the tests

```powershell
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"
.\.venv\Scripts\python.exe -m playwright install chromium
.\.venv\Scripts\python.exe -m pytest -q
```

The browser tests try installed Google Chrome first, then Playwright Chromium. Use the same commands with `.venv/bin/python` on Linux or macOS. The tests launch their own processes and databases. They do not require a manually running broker.

Regenerate the worker protocol bindings after editing the schema:

```powershell
.\.venv\Scripts\python.exe -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. taskqueue/proto/queue.proto
```

Saved evidence: [benchmark report](verification/benchmark.json), and [LAN-interface smoke test](verification/lan-smoke.json). The LAN-interface test used one physical Windows host. It does not verify a second computer or cross-host firewall configuration.

## Course mapping

| Requirement or lecture | Implementation |
| --- | --- |
| Shared queue, processing, and result retrieval | `broker.py` HTTP API and `store.py` durable SQLite state. `worker.py` executes registered work in subprocesses and reports results. |
| Dynamic load balancing and scalability (L1) | `Worker._slot` in `worker.py` and `Store.claim` in `store.py`. Each free slot pulls compatible work. `benchmark.py` compares worker counts. |
| RPC, deadlines, uncertain outcomes (L5, L6, L10) | `proto/queue.proto`, broker-side lease deadlines, monotonic worker timers, and retries of uncertain reports. |
| Worker failure and recovery (L4-2) | `Store._reap` and `Store._finish` expire claims and requeue failed attempts. Integration tests kill a real worker and restart a real broker. |
| Mutual-exclusion principle (L8) | The broker claims tasks with a database transaction and unique indexes for active attempts. Workers coordinate through RPC. |
| Idempotence (L12) | Submission keys and result acknowledgements in `store.py`, plus lease-token checks for obsolete attempts. |
| Dashboard | `taskqueue/static/` displays broker state, queue counts, verified task assignments, retries, and results from the HTTP API. |


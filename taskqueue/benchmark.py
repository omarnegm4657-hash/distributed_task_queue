"""Benchmark real local worker processes with identical independent workloads."""
from collections import Counter
from contextlib import ExitStack
import json
from pathlib import Path
import statistics
import tempfile
import time

from .local import running_broker, worker_process


def run_trial(root, workers, workload):
    with running_broker(root / "queue.sqlite3", root / "broker.log",
                        extra=("--deadline", 300)) as (client, endpoint), ExitStack() as resources:
        names = [f"worker-{index + 1}" for index in range(workers)]
        ids = [client.submit("count_primes", args) for args in workload]
        processes = []
        for name in names:
            process = worker_process(endpoint, name, root / f"{name}.log")
            resources.callback(process.close)
            processes.append(process)
        completed = {}
        deadline = time.monotonic() + 300
        while len(completed) < len(ids):
            for process in processes:
                process.check()
            for task_id in ids:
                if task_id in completed:
                    continue
                task = client.status(task_id)
                if task["state"] == "failed":
                    raise RuntimeError(f"Benchmark task failed: {task['error']}")
                if task["state"] == "succeeded":
                    completed[task_id] = task
            if time.monotonic() >= deadline and len(completed) < len(ids):
                raise RuntimeError("Benchmark workload timed out")
            if len(completed) < len(ids):
                time.sleep(.05)
        records = [completed[task_id] for task_id in ids]
        starts = [task["history"][0]["started"] for task in records]
        ends = [task["updated"] for task in records]
        elapsed = max(ends) - min(starts)
        if elapsed <= 0:
            raise RuntimeError("Invalid benchmark clock interval")
        distribution = Counter(task["history"][-1]["worker_name"] for task in records)
        return dict(workers=workers, tasks=len(ids), elapsed_seconds=elapsed,
                    throughput_tasks_per_second=len(ids) / elapsed,
                    completed_by_worker={name: distribution[name] for name in names},
                    attempts=sum(task["attempts"] for task in records),
                    results=[task["result"] for task in records])


def benchmark(workers, tasks, limit, repeats, output):
    workload = [{"limit": limit}] * tasks
    trials = []
    output = Path(output)
    expected = None
    with tempfile.TemporaryDirectory(prefix="taskqueue-bench-") as temp:
        for index in range(repeats):
            configurations = (1, workers) if index % 2 == 0 else (workers, 1)
            for count in configurations:
                row = run_trial(Path(temp) / f"trial-{index}-{count}", count, workload)
                results = row.pop("results")
                if expected is None:
                    expected = results
                if results != expected:
                    raise RuntimeError("Benchmark configurations returned different task results")
                trials.append(dict(trial=index + 1, **row))
    summary = []
    for count in (1, workers):
        elapsed = statistics.median(row["elapsed_seconds"] for row in trials if row["workers"] == count)
        summary.append(dict(workers=count, median_seconds=elapsed, throughput_tasks_per_second=tasks / elapsed,
                            speedup=(summary[0]["median_seconds"] / elapsed if summary else 1.0)))
    report = dict(placement="same-machine loopback, separate OS processes",
                  timing="first claim to last committed result on broker clock",
                  workload=dict(task="count_primes", arguments={"limit": limit}, tasks=tasks, repeats=repeats),
                  trials=trials, summary=summary, equal_results=True)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return report


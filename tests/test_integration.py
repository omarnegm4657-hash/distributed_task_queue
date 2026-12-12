from contextlib import ExitStack
import json
import subprocess
import sys

import pytest

from taskqueue.client import APIError
from taskqueue.local import broker_process, running_broker, wait_for, worker_process


SHORT = ("--lease", "2", "--renew", ".25", "--worker-ttl", "2", "--deadline", "45")


def await_task(client, task_id, state="succeeded", timeout=45):
    def found():
        status = client.status(task_id)
        if status["state"] == "failed" and state != "failed":
            pytest.fail(str(status))
        return status if status["state"] == state else None
    return wait_for(found, f"{task_id} to become {state}", timeout)


def test_real_workers_pull_with_no_fixed_addresses_and_return_results(tmp_path):
    with running_broker(tmp_path / "q.db", tmp_path / "broker.log") as (client, endpoint), ExitStack() as stack:
        assert client.call("/api/workers") == []
        jobs = [
            client.submit("count_primes", {"limit": 400_000}), client.submit("word_count", {"text": "hello world"}),
            client.submit("sum_numbers", {"numbers": [12, 3, -1]}),
        ]
        assert client.status(jobs[0])["state"] == "queued"
        first = worker_process(endpoint, "prime-worker", tmp_path / "prime.log", ("--task", "count_primes"))
        stack.callback(first.close)
        second = worker_process(endpoint, "text-worker", tmp_path / "text.log",
                                ("--task", "word_count", "--task", "sum_numbers", "--slots", 2))
        stack.callback(second.close)
        prime, text, numbers = [await_task(client, job) for job in jobs]
        assert prime["result"] == {"limit": 400_000, "prime_count": 33860}
        assert text["result"] == {"words": 2, "characters": 11}
        assert numbers["result"] == {"sum": 14, "count": 3}
        assert prime["history"][0]["worker_name"] == "prime-worker"
        assert {job["history"][0]["worker_name"] for job in (text, numbers)} == {"text-worker"}
        assert {job["history"][0]["slot"] for job in (text, numbers)} <= {0, 1}


def test_real_worker_killed_during_execution_is_reassigned(tmp_path):
    with running_broker(tmp_path / "q.db", tmp_path / "broker.log", SHORT) as (client, endpoint), ExitStack() as stack:
        stalled = worker_process(endpoint, "victim", tmp_path / "victim.log")
        stack.callback(stalled.close)
        task_id = client.submit("count_primes", {"limit": 1_800_000})
        first = await_task(client, task_id, state="running")
        assert first["history"][0]["worker_name"] == "victim"
        wait_for(lambda: any(e["event"] == "executing" and e["task_id"] == task_id for e in stalled.events()), "started task execution")
        stalled.kill()
        assert stalled.process.poll() is not None
        replacement = worker_process(endpoint, "replacement", tmp_path / "replacement.log")
        stack.callback(replacement.close)
        completed = await_task(client, task_id)
        assert completed["attempts"] == 2
        assert [(a["worker_name"], a["outcome"]) for a in completed["history"]] == [
            ("victim", "expired"), ("replacement", "success"),
        ]
        assert completed["result"]["limit"] == 1_800_000
        assert [e["kind"] for e in completed["events"]].count("retry_scheduled") == 1
        workers = {w["name"]: w for w in client.call("/api/workers")}
        assert workers["victim"]["status"] == "offline"


def test_broker_kill_and_restart_preserves_queue_attempts_and_results(tmp_path):
    with ExitStack() as stack:
        path = tmp_path / "q.db"
        broker, client, endpoint, port = broker_process(path, tmp_path / "before.log", extra=SHORT)
        stack.callback(broker.close)
        fast = worker_process(endpoint, "sum", tmp_path / "sum.log", ("--task", "sum_numbers"))
        stack.callback(fast.close)
        completed = client.submit("sum_numbers", {"numbers": [1, 2]})
        assert await_task(client, completed)["result"]["sum"] == 3
        slow = worker_process(endpoint, "slow", tmp_path / "slow.log", ("--task", "count_primes"))
        stack.callback(slow.close)
        running = client.submit("count_primes", {"limit": 1_700_000})
        await_task(client, running, state="running")
        pending = client.submit("word_count", {"text": "persist this"})
        assert client.status(pending)["state"] == "queued"
        slow.kill()
        broker.kill()
        next_broker, second, new_endpoint, _ = broker_process(path, tmp_path / "after.log", port=port, extra=SHORT)
        stack.callback(next_broker.close)
        assert second.status(completed)["result"]["sum"] == 3 and second.status(pending)["state"] == "queued"
        recover = worker_process(new_endpoint, "recover", tmp_path / "recover.log", ("--slots", 2))
        stack.callback(recover.close)
        assert await_task(second, pending)["result"]["words"] == 2
        assert await_task(second, running)["attempts"] == 2


def test_worker_graceful_shutdown_drains_running_work(tmp_path):
    with running_broker(tmp_path / "q.db", tmp_path / "broker.log", SHORT) as (client, endpoint), ExitStack() as stack:
        worker = worker_process(endpoint, "draining", tmp_path / "drain.log")
        stack.callback(worker.close)
        task = client.submit("count_primes", {"limit": 1_100_000})
        await_task(client, task, state="running")
        wait_for(lambda: any(e["event"] == "executing" and e["task_id"] == task for e in worker.events()),
                 "executing task before graceful shutdown")
        worker.interrupt()
        pending = client.submit("word_count", {"text": "should stay queued"})
        assert await_task(client, task)["attempts"] == 1
        assert worker.process.wait(timeout=15) == 0
        assert any(e["event"] == "worker_draining" for e in worker.events())
        assert client.status(pending)["state"] == "queued"


def test_public_api_and_cli(tmp_path):
    with running_broker(tmp_path / "q.db", tmp_path / "broker.log") as (client, endpoint), ExitStack() as stack:
        with pytest.raises(APIError) as caught:
            client.submit("word_count", {"text": True})
        assert caught.value.status == 422
        with pytest.raises(APIError) as caught:
            client.status("missing")
        assert caught.value.status == 404
        process = worker_process(endpoint, "cli-worker", tmp_path / "worker.log")
        stack.callback(process.close)
        path = tmp_path / "args.json"
        path.write_text('{"numbers":[3,5]}', encoding="utf-8")
        def cli(command, *args):
            return subprocess.run([sys.executable, "-m", "taskqueue", command, *args, "--url", client.base],
                                  check=True, capture_output=True, text=True, timeout=15)
        task = json.loads(cli("submit", "sum_numbers", "--args-file", str(path)).stdout)["id"]
        await_task(client, task)
        assert json.loads(cli("result", task).stdout) == {"count": 2, "sum": 8}
        assert json.loads(cli("status", task).stdout)["state"] == "succeeded"


def test_benchmark_reports_identical_work_and_measured_speedup(tmp_path):
    from taskqueue.benchmark import benchmark
    path = tmp_path / "benchmark.json"
    report = benchmark(workers=2, tasks=6, limit=250_000, repeats=1, output=path)
    assert report == json.loads(path.read_text())
    assert report["equal_results"] is True
    assert [row["workers"] for row in report["summary"]] == [1, 2]
    single, multiple = report["summary"]
    assert multiple["speedup"] == pytest.approx(single["median_seconds"] / multiple["median_seconds"])
    assert all(row["throughput_tasks_per_second"] > 0 for row in report["summary"])
    assert all(report["trials"][1]["completed_by_worker"].values())


def test_attempt_deadline_stops_renewal_and_exhausts_budget(tmp_path):
    limits = ("--lease", ".65", "--renew", ".15", "--worker-ttl", "2", "--deadline", "1.2", "--max-attempts", "1")
    with running_broker(tmp_path / "deadline.db", tmp_path / "broker.log", limits) as (client, endpoint), ExitStack() as stack:
        process = worker_process(endpoint, "bounded", tmp_path / "worker.log")
        stack.callback(process.close)
        task = client.submit("count_primes", {"limit": 5_000_000})
        failed = await_task(client, task, state="failed")
        assert failed["attempts"] == 1
        assert failed["history"][0]["outcome"] == "expired"
        assert failed["result"] is None and failed["error"]
        next_task = client.submit("sum_numbers", {"numbers": [10]})
        assert await_task(client, next_task)["result"]["sum"] == 10

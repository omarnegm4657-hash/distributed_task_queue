from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4

import pytest

from taskqueue.settings import Policy, json_bytes
from taskqueue.store import Conflict, Store


def token():
    return uuid4().hex


def make_store(tmp_path, **settings):
    time = [100.0]
    return Store(tmp_path / "queue.sqlite3", Policy(**settings), clock=lambda: time[0]), time


def register(store, name="worker", handlers=("sum_numbers",), slots=1):
    session = token()
    store.heartbeat(session, name, handlers, slots)
    return session


def test_submit_without_workers_persists_and_idempotency_is_atomic(tmp_path):
    store, time = make_store(tmp_path)
    with ThreadPoolExecutor(max_workers=8) as pool:
        ids = list(pool.map(lambda _: store.submit("sum_numbers", {"numbers": [1]}, "client-key"), range(16)))
    assert len(set(ids)) == 1
    reopened = Store(store.path, store.policy, clock=lambda: time[0])
    assert reopened.task(ids[0])["state"] == "queued"
    with pytest.raises(Conflict):
        reopened.submit("sum_numbers", {"numbers": [2]}, "client-key")


def test_concurrent_claims_take_one_current_attempt(tmp_path):
    store, _ = make_store(tmp_path)
    task = store.submit("sum_numbers", {"numbers": [1]})
    sessions = [register(store, name=str(i)) for i in range(12)]
    barrier = Barrier(len(sessions))
    def claim(session):
        barrier.wait(timeout=5)
        return store.claim(session, 0, token())
    with ThreadPoolExecutor(max_workers=len(sessions)) as pool:
        claims = [result for result in pool.map(claim, sessions) if result]
    assert len(claims) == 1 and claims[0]["task_id"] == task
    assert len(store.task(task)["history"]) == 1


def test_lost_claim_response_recovers_slot_and_results_are_idempotent(tmp_path):
    store, _ = make_store(tmp_path)
    session = register(store)
    first = store.submit("sum_numbers", {"numbers": [1]})
    second = store.submit("sum_numbers", {"numbers": [2]})
    request = token()
    claim = store.claim(session, 0, request)
    assert claim["task_id"] == first
    assert store.claim(session, 0, request) == claim
    assert store.claim(session, 0, token()) == claim
    result = json_bytes({"sum": 1})
    assert store.report(session, claim["token"], "success", result) == "accepted"
    assert store.report(session, claim["token"], "success", result) == "accepted"
    assert store.report(session, claim["token"], "success", b"2") == "conflict"
    assert store.claim(session, 0, request) is None
    assert store.claim(session, 0, token())["task_id"] == second


def test_reaper_stale_token_and_renewal_are_bounded(tmp_path):
    store, time = make_store(tmp_path, lease=3, renew=1, deadline=6)
    a, b = register(store, "a"), register(store, "b")
    task = store.submit("sum_numbers", {"numbers": []})
    first = store.claim(a, 0, token())
    time[0] = 102
    assert store.renew(a, first["token"]) == 4
    time[0] = 104
    assert store.renew(a, first["token"]) == 2
    time[0] = 106
    assert store.renew(a, first["token"]) is None
    assert store.reap() == 1 and store.reap() == 0
    assert store.task(task)["state"] == "retry_wait"
    assert store.claim(b, 0, token()) is None
    time[0] = 107
    second = store.claim(b, 0, token())
    assert second["attempt"] == 2
    assert store.report(b, second["token"], "success", b'{"sum":0}') == "accepted"
    assert store.report(a, first["token"], "success", b'{"sum":1}') == "stale"
    assert store.task(task)["result"] == {"sum": 0}
    assert [e["kind"] for e in store.task(task)["events"]].count("retry_scheduled") == 1


def test_retry_exhaustion_and_permanent_failure(tmp_path):
    store, time = make_store(tmp_path, max_attempts=2)
    worker = register(store)
    retry = store.submit("sum_numbers", {"numbers": [1]})
    permanent = store.submit("sum_numbers", {"numbers": [2]})
    claim = store.claim(worker, 0, token())
    assert store.report(worker, claim["token"], "retryable", None, "temporary") == "accepted"
    assert store.report(worker, claim["token"], "retryable", None, "temporary") == "accepted"
    claim = store.claim(worker, 0, token())
    assert claim["task_id"] == permanent
    assert store.report(worker, claim["token"], "permanent", None, "invalid input") == "accepted"
    assert store.task(permanent)["state"] == "failed" and store.task(permanent)["attempts"] == 1
    time[0] += 1
    claim = store.claim(worker, 0, token())
    assert claim["task_id"] == retry
    assert store.report(worker, claim["token"], "retryable", None, "still unavailable") == "accepted"
    assert store.task(retry)["state"] == "failed" and store.task(retry)["attempts"] == 2


def test_capabilities_fifo_and_draining(tmp_path):
    store, _ = make_store(tmp_path)
    session = register(store, handlers=("sum_numbers",), slots=2)
    store.submit("word_count", {"text": "hello world"})
    sum_id = store.submit("sum_numbers", {"numbers": [1]})
    another = store.submit("sum_numbers", {"numbers": [2]})
    first = store.claim(session, 0, token())
    assert first["task_id"] == sum_id
    assert store.workers()[0]["status"] == "available"
    second = store.claim(session, 1, token())
    assert second["task_id"] == another and store.workers()[0]["status"] == "busy"
    store.heartbeat(session, "worker", ("sum_numbers",), 2, draining=True)
    assert store.workers()[0]["status"] == "draining"
    store.report(session, first["token"], "success", b"{}")
    assert store.claim(session, 0, token()) is None


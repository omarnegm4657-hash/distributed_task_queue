from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest

from taskqueue.client import APIError
from taskqueue.local import running_broker
from taskqueue.store import Conflict, Store


def test_batch_submission_is_atomic_replay_safe_and_persisted(tmp_path):
    path = tmp_path / "batch.db"
    storage = Store(path)
    batch_id = uuid4().hex
    items = [{"task": "sum_numbers", "args": {"numbers": [2, 8]}},
             {"task": "word_count", "args": {"text": "batch submission"}}]

    with pytest.raises(ValueError, match="Task 2"):
        storage.submit_batch(batch_id, items[:1] + [{"task": "unknown", "args": {}}])
    assert storage.tasks() == [] and storage.batch(batch_id) is None

    with ThreadPoolExecutor(max_workers=4) as threads:
        copies = list(threads.map(lambda _: storage.submit_batch(batch_id, items), range(8)))
    assert all(row == copies[0] for row in copies)
    assert len(set(copies[0])) == len(items)
    store = Store(path)
    assert [task["id"] for task in store.batch(batch_id)["tasks"]] == copies[0]
    with pytest.raises(Conflict):
        store.submit_batch(batch_id, list(reversed(items)))
    assert len(store.events_after(0, 50)) == 2


def test_batch_and_event_api_keeps_single_submission_compatible(tmp_path):
    with running_broker(tmp_path / "queue.db", tmp_path / "broker.log") as (client, _):
        batch_id = uuid4().hex
        with pytest.raises(APIError) as invalid:
            client.call("/api/batches", {"tasks": [{"task": "sum_numbers", "args": {"numbers": "bad"}}]}, batch_id)
        assert invalid.value.status == 422 and client.call("/api/tasks") == []
        request = {"tasks": [{"task": "sum_numbers", "args": {"numbers": []}},
                             {"task": "count_primes", "args": {"limit": 10000}}]}
        reply = client.call("/api/batches", request, batch_id)
        assert client.call("/api/batches", request, batch_id) == reply
        assert [task["id"] for task in client.call(f"/api/batches/{batch_id}")["tasks"]] == reply["task_ids"]
        solo = client.submit("word_count", {"text": "no batch"})
        events = client.call("/api/events")
        assert [event["task_id"] for event in events] == reply["task_ids"] + [solo]
        assert client.call(f"/api/events?after={events[0]['seq']}&limit=1") == events[1:2]


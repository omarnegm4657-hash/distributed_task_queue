from contextlib import contextmanager, ExitStack
import re

from playwright.sync_api import Error, expect, sync_playwright

from taskqueue.local import running_broker, wait_for, worker_process
from test_integration import SHORT, await_task


@contextmanager
def dashboard(client):
    with sync_playwright() as playwright:
        try:
            browser = playwright.chromium.launch(channel="chrome")
        except Error:
            browser = playwright.chromium.launch()
        try:
            page = browser.new_page(viewport={"width": 1280, "height": 900})
            errors = []
            page.on("pageerror", lambda error: errors.append(str(error)))
            page.goto(client.base)
            expect(page.locator("#connection")).to_have_text("Broker connected")
            yield page
            assert errors == []
        finally:
            browser.close()


def add_task(page, handler, value):
    page.select_option("#task-type", handler)
    page.fill("#arguments", value)
    page.get_by_role("button", name="Add to pending").click()


def active_batch(page, client):
    batch_id = page.evaluate("JSON.parse(localStorage.getItem('taskqueue.batch.v1')).batchId")
    return client.call(f"/api/batches/{batch_id}")


def test_batch_edit_submit_and_show_individual_results(tmp_path):
    with running_broker(tmp_path / "dashboard.db", tmp_path / "broker.log", SHORT) as (client, endpoint):
        with dashboard(client) as page, ExitStack() as processes:
            add_task(page, "count_primes", "1200000")
            add_task(page, "count_primes", "100000")
            add_task(page, "sum_numbers", "10, 20")
            add_task(page, "word_count", "Hello hello world")
            add_task(page, "count_primes", "10000")
            add_task(page, "word_count", "remove this")
            page.locator("#drafts .draft").filter(has_text="remove this").get_by_role("button", name="Remove").click()
            page.locator("#drafts .draft").filter(has_text="Sum Numbers").get_by_role("button", name="Edit").click()
            page.fill("#arguments", "10,20,30,40")
            page.get_by_role("button", name="Save changes").click()
            page.reload()
            expect(page.locator("#draft-count")).to_have_text("5 / 40")
            assert client.call("/api/tasks") == []
            page.get_by_role("button", name="Start Execution").click()
            expect(page.locator("#batch-results .result-card.queued")).to_have_count(5)
            expect(page.locator("#batch-results h3")).to_have_text([
                "Task 1 · Count Primes", "Task 2 · Count Primes", "Task 3 · Sum Numbers",
                "Task 4 · Word Count", "Task 5 · Count Primes",
            ])
            expect(page.locator("#live-queue .queue-link")).to_have_count(5)
            batch = active_batch(page, client)
            cards = {key: page.locator(f'[data-task-id="{task["id"]}"]')
                     for key, task in zip(("long", "second", "sum", "word", "prime"), batch["tasks"])}

            for name in ("batch-a", "batch-b"):
                worker = worker_process(endpoint, name, tmp_path / f"{name}.log")
                processes.callback(worker.close)

            def parallel_backlog():
                counts = client.call("/api/overview")["counts"]
                return counts["running"] == 2 and counts["queued"] > 0

            wait_for(parallel_backlog, "two active slots and an overflow queue")
            expect(cards["sum"]).to_contain_text("100", timeout=40_000)
            assert client.status(batch["tasks"][0]["id"])["state"] == "running"
            expect(cards["sum"]).to_contain_text("10, 20, 30, 40")
            expect(cards["word"]).to_contain_text(re.compile(r"Unique words\s*2"), timeout=40_000)
            expect(cards["prime"]).to_contain_text(re.compile(r"Prime numbers found\s*1,229"), timeout=40_000)
            expect(cards["prime"]).to_contain_text("1–10,000")
            expect(cards["sum"].locator("details")).not_to_have_attribute("open", "")
            cards["sum"].get_by_text("Raw JSON").click()
            expect(cards["sum"].locator("pre")).to_contain_text('"sum": 100')
            expect(page.locator("#batch-description")).to_contain_text("5 / 5 finished", timeout=45_000)
            expect(page.locator("#batch-throughput")).to_contain_text("tasks/s")
            assert len({task["history"][-1]["worker_name"] for task in active_batch(page, client)["tasks"]}) == 2
            expect(page.locator("#workers .completed-link")).to_have_count(5)
            expect(page.locator(".worker h3")).to_have_text(["Worker 1", "Worker 2"])
            worker_card = page.locator('.worker[data-worker-name="batch-a"]')
            count = worker_card.locator(".completed-link").count()
            assert count > 0
            worker_card.get_by_role("button", name="View all completed").click()
            worker_label = worker_card.locator("h3").inner_text()
            expect(page.locator("#worker-filter")).to_contain_text("Completed by " + worker_label)
            expect(page.locator("#tasks tr")).to_have_count(count)
            page.get_by_role("button", name="Clear filter").click()
            expect(page.locator("#tasks tr")).to_have_count(5)
            page.set_viewport_size({"width": 390, "height": 844})
            assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")


def test_dashboard_tracks_a_real_worker_failure_and_result(tmp_path):
    with running_broker(tmp_path / "dashboard.db", tmp_path / "broker.log", SHORT) as (client, endpoint):
        with dashboard(client) as page:
            page.evaluate("""() => {
                window.flightRecords = [];
                new MutationObserver(records => {
                    for (const record of records) for (const item of record.addedNodes) {
                        if (item.dataset?.seq) window.flightRecords.push([Number(item.dataset.seq), item.dataset.kind]);
                    }
                }).observe(document.getElementById("flights"), {childList: true});
            }""")
            expect(page.locator("#workers")).to_contain_text("No worker sessions yet")
            add_task(page, "count_primes", "2100000")
            page.get_by_role("button", name="Start Execution").click()
            expect(page.locator("#batch-results .result-card.queued")).to_have_count(1)
            task_id = active_batch(page, client)["tasks"][0]["id"]
            first = worker_process(endpoint, "dashboard-victim", tmp_path / "first.log")
            try:
                await_task(client, task_id, state="running")
                expect(page.locator('.worker[data-worker-name="dashboard-victim"] h3')).to_have_text("Worker 1")
                expect(page.locator("#workers")).to_contain_text("attempt 1")
                expect(page.locator(".worker .spinner")).to_be_visible()
                wait_for(lambda: any(e["event"] == "executing" for e in first.events()), "task process starts")
                first.kill()
            finally:
                first.close()
            second = worker_process(endpoint, "dashboard-recovery", tmp_path / "second.log")
            try:
                expect(page.locator("#batch-results .result-card.succeeded")).to_have_count(1, timeout=45_000)
                expect(page.locator("#events")).to_contain_text("Retry scheduled")
                expect(page.locator("#events")).to_contain_text("Task reassigned")
                expect(page.locator('.worker[data-worker-name="dashboard-victim"]')).to_contain_text("Offline")
                expect(page.locator('.worker[data-worker-name="dashboard-recovery"] h3')).to_have_text("Worker 2")
                page.locator("#workers .completed-link").click()
                expect(page.locator("#detail-body")).to_contain_text("Attempt 1 · Worker 1 · expired")
                expect(page.locator("#detail-body")).to_contain_text("Attempt 2 · Worker 2 · success")
                expect(page.locator("#detail-body")).to_contain_text("Prime numbers found")
                page.wait_for_function("window.flightRecords.some(([, kind]) => kind === 'succeeded')")
                markers = {tuple(entry) for entry in page.evaluate("window.flightRecords")}
                event_ids = {(event["seq"], event["kind"]) for event in client.call("/api/events")}
                assert markers <= event_ids
                assert {"claimed", "retry_scheduled", "succeeded"} <= {kind for _, kind in markers}
            finally:
                second.close()



def test_dashboard_can_draft_tasks_while_broker_reconnects(tmp_path):
    with running_broker(tmp_path / "queue.db", tmp_path / "broker.log") as (client, _):
        with dashboard(client) as page:
            page.route("**/api/config", lambda route: route.abort())
            page.reload()
            expect(page.locator("#connection")).to_have_text("Broker unavailable")
            add_task(page, "sum_numbers", "10,20,30")
            expect(page.locator("#drafts")).to_contain_text("10, 20, 30")
            expect(page.get_by_role("button", name="Start Execution")).to_be_disabled()
            page.select_option("#task-type", "count_primes")
            page.fill("#arguments", "9999")
            page.unroute("**/api/config")
            expect(page.locator("#connection")).to_have_text("Broker connected")
            expect(page.locator("#task-type")).to_have_value("count_primes")
            expect(page.locator("#arguments")).to_have_value("9999")
            expect(page.get_by_role("button", name="Start Execution")).to_be_enabled()

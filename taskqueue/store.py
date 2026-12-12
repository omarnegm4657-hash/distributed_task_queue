"""SQLite is authoritative for claims, attempts, results, and dashboard history."""
from contextlib import contextmanager
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

from .handlers import validate_task
from .settings import MAX_BATCH_TASKS, Policy, json_bytes

SCHEMA = """
CREATE TABLE IF NOT EXISTS tasks (
    seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE,
    handler TEXT NOT NULL, args BLOB NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('queued','running','retry_wait','succeeded','failed')),
    submitted REAL NOT NULL, ready_at REAL NOT NULL, updated REAL NOT NULL,
    idempotency_key TEXT UNIQUE, attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL, result BLOB, error TEXT
);
CREATE TABLE IF NOT EXISTS batches (
    id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, submitted REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS batch_tasks (
    batch_id TEXT NOT NULL REFERENCES batches(id), task_id TEXT NOT NULL UNIQUE REFERENCES tasks(id),
    position INTEGER NOT NULL, PRIMARY KEY(batch_id,position)
);
CREATE TABLE IF NOT EXISTS workers (
    session TEXT PRIMARY KEY, name TEXT NOT NULL, handlers TEXT NOT NULL,
    slots INTEGER NOT NULL, last_seen REAL NOT NULL, draining INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS attempts (
    token TEXT PRIMARY KEY, task_id TEXT NOT NULL REFERENCES tasks(id),
    number INTEGER NOT NULL, session TEXT NOT NULL REFERENCES workers(session),
    slot INTEGER NOT NULL, request_id TEXT NOT NULL, started REAL NOT NULL,
    expires REAL NOT NULL, deadline REAL NOT NULL, ended REAL,
    outcome TEXT, report BLOB, error TEXT,
    UNIQUE(task_id,number), UNIQUE(session,slot,request_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS one_active_attempt_per_task
    ON attempts(task_id) WHERE ended IS NULL;
CREATE UNIQUE INDEX IF NOT EXISTS one_active_attempt_per_slot
    ON attempts(session,slot) WHERE ended IS NULL;
CREATE INDEX IF NOT EXISTS worker_completions
    ON attempts(session,ended DESC) WHERE outcome='success';
CREATE INDEX IF NOT EXISTS attempts_expiry ON attempts(expires) WHERE ended IS NULL;
CREATE INDEX IF NOT EXISTS ready_tasks ON tasks(state,ready_at,seq);
CREATE TABLE IF NOT EXISTS events (
    seq INTEGER PRIMARY KEY, task_id TEXT NOT NULL REFERENCES tasks(id),
    at REAL NOT NULL, kind TEXT NOT NULL, worker_session TEXT, worker_name TEXT,
    attempt INTEGER, detail TEXT
);
CREATE INDEX IF NOT EXISTS task_events ON events(task_id,seq);
"""


class Conflict(ValueError):
    """An idempotency key was reused with different arguments."""


class Store:
    def __init__(self, path, policy=None, clock=time.time):
        self.path = Path(path)
        self.policy = policy or Policy()
        self.clock = clock
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._connection() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(SCHEMA)

    @contextmanager
    def _connection(self, write=False, snapshot=False):
        db = sqlite3.connect(self.path, timeout=5, isolation_level=None)
        db.row_factory = sqlite3.Row
        try:
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("PRAGMA synchronous=FULL")
            if write:
                db.execute("BEGIN IMMEDIATE")
            elif snapshot:
                db.execute("BEGIN")
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    @staticmethod
    def _event(db, task_id, now, kind, attempt=None, detail=None):
        session = attempt["session"] if attempt else None
        name = None
        if session:
            name = db.execute("SELECT name FROM workers WHERE session=?", (session,)).fetchone()["name"]
        db.execute(
            "INSERT INTO events(task_id,at,kind,worker_session,worker_name,attempt,detail) "
            "VALUES (?,?,?,?,?,?,?)",
            (task_id, now, kind, session, name, attempt["number"] if attempt else None, detail),
        )

    def submit(self, handler, args, key=None):
        validate_task(handler, args)
        payload = json_bytes(args)
        if key is not None and (not key.strip() or len(key) > 128):
            raise ValueError("Idempotency key must contain 1 to 128 characters")
        with self._connection(write=True) as db:
            now = self.clock()
            if key is not None:
                current = db.execute(
                    "SELECT id,handler,args FROM tasks WHERE idempotency_key=?", (key,),
                ).fetchone()
                if current:
                    if current["handler"] != handler or current["args"] != payload:
                        raise Conflict("The idempotency key already identifies a different task")
                    return current["id"]
            return self._insert_task(db, handler, payload, now, key)

    def _insert_task(self, db, handler, payload, now, key=None):
        task_id = uuid4().hex
        db.execute(
            "INSERT INTO tasks(id,handler,args,state,submitted,ready_at,updated,idempotency_key,"
            "max_attempts) VALUES (?,?,?,'queued',?,?,?,?,?)",
            (task_id, handler, payload, now, now, now, key, self.policy.max_attempts),
        )
        self._event(db, task_id, now, "submitted")
        return task_id

    def submit_batch(self, batch_id, tasks):
        if not isinstance(tasks, list) or not 1 <= len(tasks) <= MAX_BATCH_TASKS:
            raise ValueError(f"Submit between 1 and {MAX_BATCH_TASKS} tasks")
        entries = []
        digest = sha256()
        for position, value in enumerate(tasks, 1):
            try:
                if not isinstance(value, dict) or set(value) != {"task", "args"}:
                    raise ValueError("Expected task and args")
                handler, args = value["task"], value["args"]
                validate_task(handler, args)
                payload = json_bytes(args)
            except ValueError as exc:
                raise ValueError(f"Task {position}: {exc}") from exc
            digest.update(handler.encode("utf-8") + bytes(1) + payload + bytes(1))
            entries.append((handler, payload))
        fingerprint = digest.hexdigest()
        with self._connection(write=True) as db:
            previous = db.execute("SELECT fingerprint FROM batches WHERE id=?", (batch_id,)).fetchone()
            if previous:
                if previous["fingerprint"] != fingerprint:
                    raise Conflict("This batch ID already identifies a different set of tasks")
                return [row["task_id"] for row in db.execute(
                    "SELECT task_id FROM batch_tasks WHERE batch_id=? ORDER BY position", (batch_id,),
                )]
            now = self.clock()
            db.execute("INSERT INTO batches(id,fingerprint,submitted) VALUES (?,?,?)", (batch_id, fingerprint, now))
            ids = []
            for position, (handler, payload) in enumerate(entries):
                task_id = self._insert_task(db, handler, payload, now)
                db.execute("INSERT INTO batch_tasks VALUES (?,?,?)", (batch_id, task_id, position))
                ids.append(task_id)
            return ids

    def heartbeat(self, session, name, handlers, slots, draining=False):
        with self._connection(write=True) as db:
            db.execute(
                "INSERT INTO workers(session,name,handlers,slots,last_seen,draining) VALUES (?,?,?,?,?,?) "
                "ON CONFLICT(session) DO UPDATE SET last_seen=excluded.last_seen, draining=excluded.draining",
                (session, name, json.dumps(handlers), slots, self.clock(), int(draining)),
            )

    @staticmethod
    def _assignment(db, attempt, now):
        task = db.execute("SELECT id,handler,args FROM tasks WHERE id=?", (attempt["task_id"],)).fetchone()
        return dict(task_id=task["id"], handler=task["handler"], args_json=task["args"],
                    token=attempt["token"], attempt=attempt["number"],
                    remaining_seconds=attempt["deadline"] - now)

    def claim(self, session, slot, request_id):
        with self._connection(write=True) as db:
            now = self.clock()
            self._reap(db, now)
            worker = db.execute("SELECT * FROM workers WHERE session=?", (session,)).fetchone()
            if worker is None or not 0 <= slot < worker["slots"]:
                raise ValueError("Worker session or slot is not registered")
            replay = db.execute(
                "SELECT * FROM attempts WHERE session=? AND slot=? AND request_id=?",
                (session, slot, request_id),
            ).fetchone()
            if replay:
                return self._assignment(db, replay, now) if replay["ended"] is None else None
            active = db.execute(
                "SELECT * FROM attempts WHERE session=? AND slot=? AND ended IS NULL", (session, slot),
            ).fetchone()
            if active:
                return self._assignment(db, active, now)
            if worker["draining"] or now - worker["last_seen"] >= self.policy.worker_ttl:
                return None
            handlers = json.loads(worker["handlers"])
            placeholders = ",".join("?" for _ in handlers)
            task = db.execute(
                f"SELECT * FROM tasks WHERE state IN ('queued','retry_wait') AND ready_at <= ? "
                f"AND handler IN ({placeholders}) ORDER BY seq LIMIT 1", (now, *handlers),
            ).fetchone()
            if task is None:
                return None
            token = uuid4().hex
            attempt = task["attempts"] + 1
            deadline = now + self.policy.deadline
            db.execute(
                "INSERT INTO attempts(token,task_id,number,session,slot,request_id,started,expires,deadline) "
                "VALUES (?,?,?,?,?,?,?,?,?)",
                (token, task["id"], attempt, session, slot, request_id, now, now + self.policy.lease, deadline),
            )
            db.execute(
                "UPDATE tasks SET state='running',attempts=?,updated=?,error=NULL WHERE id=?",
                (attempt, now, task["id"]),
            )
            row = db.execute("SELECT * FROM attempts WHERE token=?", (token,)).fetchone()
            self._event(db, task["id"], now, "claimed", row)
            return self._assignment(db, row, now)

    def renew(self, session, token):
        with self._connection(write=True) as db:
            now = self.clock()
            attempt = db.execute(
                "SELECT * FROM attempts WHERE token=? AND session=?", (token, session),
            ).fetchone()
            if not attempt or attempt["ended"] is not None or attempt["expires"] <= now:
                return None
            expires = min(now + self.policy.lease, attempt["deadline"])
            db.execute("UPDATE attempts SET expires=? WHERE token=?", (expires, token))
            db.execute("UPDATE workers SET last_seen=? WHERE session=?", (now, session))
            return attempt["deadline"] - now

    def report(self, session, token, outcome, payload=None, error=None):
        with self._connection(write=True) as db:
            now = self.clock()
            attempt = db.execute(
                "SELECT * FROM attempts WHERE token=? AND session=?", (token, session),
            ).fetchone()
            if attempt is None or attempt["outcome"] == "expired":
                return "stale"
            if attempt["ended"] is not None:
                stored = attempt["outcome"], attempt["report"], attempt["error"]
                return "accepted" if stored == (outcome, payload, error) else "conflict"
            if attempt["expires"] <= now:
                self._expire(db, attempt, now)
                return "stale"
            self._finish(db, attempt, now, outcome, payload, error)
            db.execute("UPDATE workers SET last_seen=? WHERE session=?", (now, session))
            return "accepted"

    def _finish(self, db, attempt, now, outcome, payload, error):
        db.execute(
            "UPDATE attempts SET ended=?,outcome=?,report=?,error=? WHERE token=?",
            (now, outcome, payload, error, attempt["token"]),
        )
        task_id = attempt["task_id"]
        task = db.execute("SELECT max_attempts FROM tasks WHERE id=?", (task_id,)).fetchone()
        ready = now
        if outcome == "success":
            state = "succeeded"
        elif outcome in ("retryable", "expired") and attempt["number"] < task["max_attempts"]:
            state = "retry_wait"
            ready += min(2 ** (attempt["number"] - 1), 60)
        else:
            state = "failed"
        db.execute(
            "UPDATE tasks SET state=?,ready_at=?,updated=?,result=?,error=? WHERE id=?",
            (state, ready, now, payload, error, task_id),
        )
        if outcome == "expired":
            self._event(db, task_id, now, "lease_expired", attempt, error)
        self._event(db, task_id, now, "retry_scheduled" if state == "retry_wait" else state,
                    attempt, error)

    def _expire(self, db, attempt, now):
        error = "Attempt deadline elapsed" if attempt["deadline"] <= now else "Worker lease expired"
        self._finish(db, attempt, now, "expired", None, error)

    def _reap(self, db, now):
        rows = db.execute("SELECT * FROM attempts WHERE ended IS NULL AND expires <= ?", (now,)).fetchall()
        for attempt in rows:
            self._expire(db, attempt, now)
        return len(rows)

    def reap(self):
        with self._connection(write=True) as db:
            return self._reap(db, self.clock())

    @staticmethod
    def _task_view(row, details=False):
        task = {key: row[key] for key in (
            "id", "handler", "state", "submitted", "ready_at", "updated", "attempts", "max_attempts", "error"
        )}
        if details:
            task["args"] = json.loads(row["args"])
            task["result"] = json.loads(row["result"]) if row["result"] is not None else None
        return task

    def task(self, task_id):
        with self._connection(snapshot=True) as db:
            row = db.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
            if row is None:
                return None
            data = self._task_view(row, details=True)
            data["history"] = self._histories(db, [task_id]).get(task_id, [])
            data["events"] = [
                dict(event) for event in db.execute(
                    "SELECT * FROM events WHERE task_id=? ORDER BY seq DESC LIMIT 100", (task_id,),
                )
            ]
            return data

    @staticmethod
    def _histories(db, ids):
        histories = {}
        if ids:
            placeholders = ",".join("?" for _ in ids)
            for row in db.execute(
                "SELECT a.task_id,a.number,a.session,w.name AS worker_name,a.slot,a.started,a.expires,"
                "a.deadline,a.ended,a.outcome,a.error FROM attempts a JOIN workers w USING(session) "
                f"WHERE a.task_id IN ({placeholders}) ORDER BY a.number", ids,
            ):
                entry = dict(row)
                histories.setdefault(entry.pop("task_id"), []).append(entry)
        return histories

    def batch(self, batch_id):
        with self._connection(snapshot=True) as db:
            record = db.execute("SELECT submitted FROM batches WHERE id=?", (batch_id,)).fetchone()
            if record is None:
                return None
            tasks = [self._task_view(row, details=True) for row in db.execute(
                "SELECT t.* FROM batch_tasks b JOIN tasks t ON b.task_id=t.id "
                "WHERE b.batch_id=? ORDER BY b.position", (batch_id,),
            )]
            histories = self._histories(db, [task["id"] for task in tasks])
            for task in tasks:
                task["history"] = histories.get(task["id"], [])
            return dict(id=batch_id, submitted=record["submitted"], server_time=self.clock(), tasks=tasks)

    def events_after(self, cursor, limit):
        with self._connection() as db:
            return [dict(event) for event in db.execute(
                "SELECT * FROM events WHERE seq>? ORDER BY seq LIMIT ?", (cursor, limit),
            )]

    def tasks(self, limit=50, offset=0, worker_session=None):
        if worker_session is None:
            sql = "SELECT * FROM tasks ORDER BY seq DESC LIMIT ? OFFSET ?"
            parameters = (limit, offset)
        else:
            sql = (
                "SELECT t.* FROM attempts a JOIN tasks t ON t.id=a.task_id "
                "WHERE a.session=? AND a.outcome='success' ORDER BY a.ended DESC LIMIT ? OFFSET ?"
            )
            parameters = (worker_session, limit, offset)
        with self._connection() as db:
            return [self._task_view(row) for row in db.execute(sql, parameters)]

    def _workers(self, db, now, include_completed=False):
        assignments = {}
        for attempt in db.execute(
            "SELECT a.session,a.task_id,t.handler,a.slot,a.number AS attempt,a.expires "
            "FROM attempts a JOIN tasks t ON a.task_id=t.id WHERE a.ended IS NULL ORDER BY a.slot"
        ):
            assignments.setdefault(attempt["session"], []).append(dict(attempt))
        completions = {}
        if include_completed:
            completions = {row["session"]: row["count"] for row in db.execute(
                "SELECT session, COUNT(*) AS count FROM attempts WHERE outcome='success' GROUP BY session"
            )}
        workers = []
        for row in db.execute("SELECT * FROM workers ORDER BY last_seen DESC"):
            worker = dict(row)
            worker["handlers"] = json.loads(worker["handlers"])
            worker["assignments"] = assignments.get(worker["session"], [])
            if now - worker["last_seen"] >= self.policy.worker_ttl:
                status = "offline"
            elif worker["draining"]:
                status = "draining"
            elif len(worker["assignments"]) >= worker["slots"]:
                status = "busy"
            else:
                status = "available"
            worker["status"] = status
            if include_completed:
                worker["completed_count"] = completions.get(worker["session"], 0)
                worker["completed_tasks"] = [dict(task) for task in db.execute(
                    "SELECT t.id,t.handler,a.ended FROM attempts a JOIN tasks t ON t.id=a.task_id "
                    "WHERE a.session=? AND a.outcome='success' ORDER BY a.ended DESC LIMIT 5",
                    (worker["session"],),
                )] if worker["completed_count"] else []
            workers.append(worker)
        return workers

    def workers(self):
        with self._connection(snapshot=True) as db:
            return self._workers(db, self.clock())

    def overview(self):
        with self._connection(snapshot=True) as db:
            counts = dict.fromkeys(("queued", "running", "retry_wait", "succeeded", "failed"), 0)
            counts.update({row["state"]: row["count"] for row in db.execute(
                "SELECT state, COUNT(*) AS count FROM tasks GROUP BY state",
            )})
            events = [dict(row) for row in db.execute("SELECT * FROM events ORDER BY seq DESC LIMIT 30")]
            now = self.clock()
            queued = [self._task_view(row) for row in db.execute(
                "SELECT * FROM tasks WHERE state IN ('queued','retry_wait') ORDER BY seq LIMIT 12",
            )]
            return dict(counts=counts, workers=self._workers(db, now, include_completed=True),
                        events=events, queue=queued, server_time=now)


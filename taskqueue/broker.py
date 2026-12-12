"""FastAPI client API and gRPC worker service over one durable store."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
import json
import logging
from pathlib import Path
import sqlite3

from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
import grpc
from starlette.concurrency import run_in_threadpool

from .handlers import HANDLERS
from .proto import queue_pb2 as pb, queue_pb2_grpc as rpc
from .settings import MAX_BATCH_BYTES, MAX_BATCH_TASKS, MAX_BYTES, MAX_ERROR, json_bytes
from .store import Conflict


def identifier(value):
    return len(value) == 32 and all(char in "0123456789abcdef" for char in value)


class BrokerService(rpc.TaskBrokerServicer):
    def __init__(self, store):
        self.store = store

    @staticmethod
    def validate(context, *values):
        if not all(identifier(value) for value in values):
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "Invalid session, request, or attempt ID")

    @staticmethod
    def storage(context, action, *args):
        try:
            return action(*args)
        except ValueError as exc:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
        except sqlite3.OperationalError:
            context.abort(grpc.StatusCode.UNAVAILABLE, "Broker storage temporarily unavailable")

    def Heartbeat(self, request, context):
        self.validate(context, request.session)
        handlers = sorted(set(request.handlers))
        if not request.name.strip() or len(request.name) > 80 or not 1 <= request.slots <= 16:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "Invalid worker name or slot count")
        if not handlers or any(handler not in HANDLERS for handler in handlers):
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "Unknown worker capabilities")
        self.storage(context, self.store.heartbeat, request.session, request.name, handlers,
                     request.slots, request.draining)
        return pb.Acknowledgement(status=pb.Acknowledgement.ACCEPTED,
                                  renew_seconds=self.store.policy.renew)

    def ClaimTask(self, request, context):
        self.validate(context, request.session, request.request_id)
        assignment = self.storage(context, self.store.claim, request.session, request.slot, request.request_id)
        return pb.ClaimResponse(**assignment) if assignment else pb.ClaimResponse()

    def RenewLease(self, request, context):
        self.validate(context, request.session, request.token)
        remaining = self.storage(context, self.store.renew, request.session, request.token)
        status = pb.Acknowledgement.STALE if remaining is None else pb.Acknowledgement.ACCEPTED
        return pb.Acknowledgement(status=status, remaining_seconds=remaining or 0)

    def ReportResult(self, request, context):
        self.validate(context, request.session, request.token)
        if request.outcome == pb.ResultRequest.SUCCESS and not request.error:
            try:
                if len(request.result_json) > MAX_BYTES:
                    raise ValueError("Result exceeds size limit")
                payload = json_bytes(json.loads(request.result_json))
            except (ValueError, UnicodeError, RecursionError) as exc:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
            outcome, error = "success", None
        elif (request.outcome in (pb.ResultRequest.RETRYABLE_ERROR, pb.ResultRequest.PERMANENT_ERROR)
              and not request.result_json and 0 < len(request.error) <= MAX_ERROR):
            outcome = "retryable" if request.outcome == pb.ResultRequest.RETRYABLE_ERROR else "permanent"
            payload, error = None, request.error
        else:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "Invalid result outcome")
        result = self.storage(context, self.store.report, request.session, request.token, outcome, payload, error)
        return pb.Acknowledgement(status={
            "accepted": pb.Acknowledgement.ACCEPTED,
            "stale": pb.Acknowledgement.STALE,
            "conflict": pb.Acknowledgement.CONFLICT,
        }[result])


async def read_json(request, limit):
    body = bytearray()
    async for piece in request.stream():
        if len(body) + len(piece) > limit:
            raise HTTPException(413, "Task submission exceeds size limit")
        body.extend(piece)
    return json.loads(body)


def create_app(store, grpc_bind):
    @asynccontextmanager
    async def lifespan(app):
        store.reap()
        pool = ThreadPoolExecutor(max_workers=16)
        server = grpc.server(pool, options=(("grpc.so_reuseport", 0),))
        rpc.add_TaskBrokerServicer_to_server(BrokerService(store), server)
        maintenance = None
        try:
            port = server.add_insecure_port(grpc_bind)
            if not port:
                raise RuntimeError(f"Unable to bind worker RPC listener to {grpc_bind}")
            server.start()
            app.state.grpc_port = port

            async def recover():
                while True:
                    await asyncio.sleep(min(store.policy.lease / 4, .5))
                    try:
                        await run_in_threadpool(store.reap)
                    except sqlite3.OperationalError:
                        logging.exception("Unable to recover expired claims")

            maintenance = asyncio.create_task(recover())
            yield
        finally:
            if maintenance:
                maintenance.cancel()
                await asyncio.gather(maintenance, return_exceptions=True)
            await run_in_threadpool(lambda: server.stop(grace=2).wait())
            pool.shutdown(wait=True)

    app = FastAPI(title="Distributed Task Queue", lifespan=lifespan)

    @app.exception_handler(sqlite3.OperationalError)
    async def unavailable(_request, _exc):
        return JSONResponse(status_code=503, content={"detail": "Broker storage temporarily unavailable"})

    @app.get("/api/config")
    def config():
        return dict(grpc_port=app.state.grpc_port, lease_seconds=store.policy.lease,
                    max_attempts=store.policy.max_attempts, max_batch_tasks=MAX_BATCH_TASKS,
                    task_types=[dict(name=name, example=handler.example) for name, handler in HANDLERS.items()])

    @app.post("/api/tasks", status_code=202)
    async def submit(request: Request, idempotency_key: str | None = Header(default=None)):
        try:
            value = await read_json(request, MAX_BYTES + 1024)
            if not isinstance(value, dict) or set(value) != {"task", "args"}:
                raise ValueError("Expected an object containing task and args")
            task_id = await run_in_threadpool(store.submit, value["task"], value["args"], idempotency_key)
        except Conflict as exc:
            raise HTTPException(409, str(exc)) from exc
        except (ValueError, UnicodeError, RecursionError) as exc:
            raise HTTPException(422, str(exc)) from exc
        return {"id": task_id, "status_url": f"/api/tasks/{task_id}"}

    @app.post("/api/batches", status_code=202)
    async def submit_batch(request: Request, idempotency_key: str = Header()):
        if not identifier(idempotency_key):
            raise HTTPException(422, "Batch ID must be a 32-character lowercase hex idempotency key")
        try:
            payload = await read_json(request, MAX_BATCH_BYTES)
            if not isinstance(payload, dict) or set(payload) != {"tasks"}:
                raise ValueError("Expected an object containing tasks")
            ids = await run_in_threadpool(store.submit_batch, idempotency_key, payload["tasks"])
        except Conflict as exc:
            raise HTTPException(409, str(exc)) from exc
        except (ValueError, UnicodeError, RecursionError) as exc:
            raise HTTPException(422, str(exc)) from exc
        return {"id": idempotency_key, "task_ids": ids}

    @app.get("/api/batches/{batch_id}")
    def batch(batch_id: str):
        result = store.batch(batch_id)
        if result is None:
            raise HTTPException(404, "Unknown batch ID")
        return result

    @app.get("/api/events")
    def events(after: int = Query(0, ge=0), limit: int = Query(100, ge=1, le=200)):
        return store.events_after(after, limit)

    @app.get("/api/tasks")
    def tasks(limit: int = Query(50, ge=1, le=200), offset: int = Query(0, ge=0),
              worker_session: str | None = Query(default=None, pattern=r"^[0-9a-f]{32}$")):
        return store.tasks(limit, offset, worker_session)

    @app.get("/api/tasks/{task_id}")
    def task(task_id: str):
        data = store.task(task_id)
        if data is None:
            raise HTTPException(404, "Unknown task ID")
        return data

    @app.get("/api/workers")
    def workers():
        return store.workers()

    @app.get("/api/overview")
    def overview():
        return store.overview()

    assets = Path(__file__).with_name("static")
    if assets.is_dir():
        app.mount("/", StaticFiles(directory=assets, html=True), name="dashboard")
    return app


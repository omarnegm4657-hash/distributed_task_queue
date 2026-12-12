"""Worker sessions claim only for free slots and execute installed handlers."""
import json
import logging
import multiprocessing as mp
import os
import random
import signal
import threading
import time
from uuid import uuid4

import grpc

from .handlers import HANDLERS, RetryableError, validate_task
from .proto import queue_pb2 as pb, queue_pb2_grpc as rpc
from .settings import MAX_ERROR, RPC_TIMEOUT, json_bytes

LOG = logging.getLogger(__name__)
TRANSIENT = {grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED,
             grpc.StatusCode.CANCELLED, grpc.StatusCode.RESOURCE_EXHAUSTED}


def event(kind, **fields):
    print(json.dumps({"event": kind, **fields}), flush=True)


def execute(sender, task_id, handler, raw_args):
    """The execution process has neither broker credentials nor queue ownership."""
    # The supervisor owns draining even when a terminal signal reaches its process group.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    if hasattr(signal, "SIGBREAK"):
        signal.signal(signal.SIGBREAK, signal.SIG_IGN)
    with sender:
        try:
            args = json.loads(raw_args)
            validate_task(handler, args)
            event("executing", task_id=task_id, handler=handler, pid=os.getpid())
            data = json_bytes(HANDLERS[handler].execute(**args))
        except RetryableError as exc:
            sender.send((pb.ResultRequest.RETRYABLE_ERROR, b"", str(exc)[:MAX_ERROR] or "Retry requested"))
        except Exception as exc:
            message = f"{type(exc).__name__}: {exc}"[:MAX_ERROR]
            sender.send((pb.ResultRequest.PERMANENT_ERROR, b"", message))
        else:
            sender.send((pb.ResultRequest.SUCCESS, data, ""))


class Worker:
    def __init__(self, endpoint, name, slots, handlers, grace):
        self.endpoint, self.name, self.slots = endpoint, name, slots
        self.handlers, self.grace = handlers, grace
        self.session = uuid4().hex
        self.stopping = threading.Event()
        self.forced = threading.Event()
        self.registered = threading.Event()
        self.renew_every = 5.0
        self.context = mp.get_context("spawn")

    def shutdown(self, *_):
        if self.stopping.is_set():
            self.forced.set()
        self.stopping.set()

    def _heartbeat(self, stub):
        reply = stub.Heartbeat(pb.Worker(session=self.session, name=self.name, handlers=self.handlers,
                                         slots=self.slots, draining=self.stopping.is_set()), timeout=RPC_TIMEOUT)
        self.renew_every = reply.renew_seconds

    def run(self):
        previous = {}
        for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
            if hasattr(signal, name):
                number = getattr(signal, name)
                previous[number] = signal.signal(number, self.shutdown)
        try:
            with grpc.insecure_channel(self.endpoint) as channel:
                return self._run(rpc.TaskBrokerStub(channel))
        finally:
            for number, handler in previous.items():
                signal.signal(number, handler)

    def _run(self, stub):
        threads = [
            threading.Thread(target=self._slot, args=(stub, slot), name=f"execution-slot-{slot}")
            for slot in range(self.slots)
        ]
        for thread in threads:
            thread.start()
        shutdown_at = None
        next_heartbeat = 0.0
        event("worker_started", name=self.name, session=self.session, pid=os.getpid(), slots=self.slots)
        try:
            while any(thread.is_alive() for thread in threads):
                now = time.monotonic()
                if self.stopping.is_set() and shutdown_at is None:
                    shutdown_at = now + self.grace
                    next_heartbeat = 0.0
                    event("worker_draining", name=self.name)
                if shutdown_at is not None and now >= shutdown_at:
                    self.forced.set()
                if now >= next_heartbeat:
                    try:
                        self._heartbeat(stub)
                        self.registered.set()
                    except grpc.RpcError as exc:
                        if exc.code() not in TRANSIENT:
                            LOG.error("Worker registration rejected: %s", exc.details())
                            self.stopping.set()
                            self.forced.set()
                            return 1
                    next_heartbeat = time.monotonic() + min(self.renew_every, 1.0 if not self.registered.is_set() else 5.0)
                time.sleep(.05)
        finally:
            self.stopping.set()
            for thread in threads:
                thread.join()
            if self.registered.is_set():
                try:
                    self._heartbeat(stub)
                except grpc.RpcError:
                    pass
            event("worker_stopped", name=self.name)
        return 0

    def _slot(self, stub, slot):
        request_id = uuid4().hex
        pause = .25
        while not self.stopping.is_set():
            if not self.registered.wait(.1):
                continue
            try:
                task = stub.ClaimTask(
                    pb.ClaimRequest(session=self.session, slot=slot, request_id=request_id), timeout=RPC_TIMEOUT,
                )
            except grpc.RpcError as exc:
                if exc.code() not in TRANSIENT:
                    LOG.warning("Claim rejected for slot %d: %s", slot, exc.details())
                self.stopping.wait(pause + random.uniform(0, .05))
                pause = min(2, pause * 2)
                continue
            request_id = uuid4().hex
            if not task.task_id:
                self.stopping.wait(pause + random.uniform(0, .05))
                pause = min(1, pause * 1.5)
                continue
            pause = .25
            event("claimed", task_id=task.task_id, attempt=task.attempt, slot=slot)
            expires = time.monotonic() + task.remaining_seconds
            outcome = self._execute(stub, task, expires)
            if outcome is not None:
                self._report(stub, task, expires, *outcome)

    def _execute(self, stub, task, expires):
        request = pb.AttemptRequest(session=self.session, token=task.token)
        receiver, sender = self.context.Pipe(duplex=False)
        child = self.context.Process(target=execute, args=(sender, task.task_id, task.handler, task.args_json), daemon=True)
        try:
            try:
                child.start()
            except OSError as exc:
                return pb.ResultRequest.RETRYABLE_ERROR, b"", f"Unable to start task process: {exc}"[:MAX_ERROR]
            sender.close()
            renew_at = time.monotonic() + self.renew_every
            while not self.forced.is_set() and time.monotonic() < expires:
                if receiver.poll(.05):
                    try:
                        return receiver.recv()
                    except EOFError:
                        return pb.ResultRequest.RETRYABLE_ERROR, b"", "Task process exited without a result"
                if time.monotonic() >= renew_at:
                    try:
                        reply = stub.RenewLease(request, timeout=RPC_TIMEOUT)
                    except grpc.RpcError:
                        renew_at = time.monotonic() + min(.5, self.renew_every)
                        continue
                    if reply.status != pb.Acknowledgement.ACCEPTED:
                        return None
                    expires = min(expires, time.monotonic() + reply.remaining_seconds)
                    renew_at = time.monotonic() + self.renew_every
            return None
        finally:
            receiver.close()
            sender.close()
            if child.pid is not None:
                child.join(.1)
                if child.is_alive():
                    child.terminate()
                    child.join(1)
                if child.is_alive():
                    child.kill()
                    child.join()
            child.close()

    def _report(self, stub, task, expires, outcome, data, error):
        request = pb.ResultRequest(session=self.session, token=task.token, outcome=outcome,
                                   result_json=data, error=error)
        while not self.forced.is_set() and time.monotonic() < expires + RPC_TIMEOUT:
            try:
                reply = stub.ReportResult(request, timeout=RPC_TIMEOUT)
            except grpc.RpcError as exc:
                if exc.code() not in TRANSIENT:
                    LOG.error("Result rejected for %s: %s", task.task_id, exc.details())
                    break
                self.forced.wait(.25)
                continue
            event("reported", task_id=task.task_id, attempt=task.attempt,
                  status=pb.Acknowledgement.Status.Name(reply.status))
            break


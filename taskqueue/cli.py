"""Command-line entry points for the broker, workers, clients, and benchmark."""
import argparse
import json
import logging
import math
from pathlib import Path
import socket
import sys
from urllib.error import URLError

from .client import Client, APIError
from .handlers import HANDLERS
from .settings import MAX_BYTES, Policy


def bounded_integer(low, high):
    def parse(value):
        result = int(value)
        if not low <= result <= high:
            raise argparse.ArgumentTypeError(f"Expected an integer between {low} and {high}")
        return result
    return parse


def positive_float(value):
    result = float(value)
    if not math.isfinite(result) or result <= 0:
        raise argparse.ArgumentTypeError("Expected a positive finite duration")
    return result


def bind_address(host, port):
    return f"[{host}]:{port}" if ":" in host and not host.startswith("[") else f"{host}:{port}"


def main(argv=None):
    parser = argparse.ArgumentParser(prog="taskqueue", description="Distributed task queue")
    commands = parser.add_subparsers(dest="command", required=True)
    broker = commands.add_parser("broker", help="run the HTTP API and gRPC broker")
    broker.add_argument("--db", default=".taskqueue/queue.sqlite3")
    broker.add_argument("--http-host", default="127.0.0.1")
    broker.add_argument("--http-port", type=bounded_integer(1, 65535), default=8000)
    broker.add_argument("--grpc-host", default="127.0.0.1")
    broker.add_argument("--grpc-port", type=bounded_integer(0, 65535), default=50051)
    broker.add_argument("--lease", type=positive_float, default=30.0)
    broker.add_argument("--renew", type=positive_float, default=5.0)
    broker.add_argument("--deadline", type=positive_float, default=120.0)
    broker.add_argument("--max-attempts", type=bounded_integer(1, 10), default=3)
    broker.add_argument("--worker-ttl", type=positive_float, default=15.0)

    worker = commands.add_parser("worker", help="connect a worker to the shared queue")
    worker.add_argument("--broker", default="127.0.0.1:50051")
    worker.add_argument("--name", default=socket.gethostname())
    worker.add_argument("--slots", type=bounded_integer(1, 16), default=1)
    worker.add_argument("--task", choices=HANDLERS, action="append", help="limit this worker to a task type")
    worker.add_argument("--grace", type=positive_float, default=30.0, help="seconds to drain after shutdown")

    for name in ("submit", "status", "result"):
        command = commands.add_parser(name)
        command.add_argument("--url", default="http://127.0.0.1:8000")
        if name == "submit":
            command.add_argument("task", choices=HANDLERS)
            command.add_argument("--args-file", type=Path, required=True)
            command.add_argument("--idempotency-key")
        else:
            command.add_argument("id")

    bench = commands.add_parser("benchmark", help="compare isolated real-worker runs")
    bench.add_argument("--workers", type=bounded_integer(2, 16), default=4)
    bench.add_argument("--tasks", type=bounded_integer(1, 200), default=12)
    bench.add_argument("--limit", type=bounded_integer(2, 5_000_000), default=400_000)
    bench.add_argument("--repeats", type=bounded_integer(1, 10), default=3)
    bench.add_argument("--output", type=Path, default=Path(".taskqueue/benchmark.json"))

    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        if args.command == "broker":
            import uvicorn
            from .broker import create_app
            from .store import Store
            policy = Policy(args.lease, args.renew, args.deadline, args.max_attempts, args.worker_ttl)
            app = create_app(Store(args.db, policy), bind_address(args.grpc_host, args.grpc_port))
            uvicorn.run(app, host=args.http_host, port=args.http_port)
        elif args.command == "worker":
            from .worker import Worker
            return Worker(args.broker, args.name, args.slots, sorted(set(args.task or HANDLERS)), args.grace).run()
        elif args.command == "benchmark":
            from .benchmark import benchmark
            report = benchmark(args.workers, args.tasks, args.limit, args.repeats, args.output)
            print(json.dumps(report["summary"], indent=2))
        else:
            client = Client(args.url)
            if args.command == "submit":
                with args.args_file.open("rb") as stream:
                    payload = stream.read(MAX_BYTES + 1)
                if len(payload) > MAX_BYTES:
                    raise ValueError("Arguments file exceeds the task size limit")
                data = {"id": client.submit(args.task, json.loads(payload), args.idempotency_key)}
            else:
                data = client.status(args.id)
                if args.command == "result":
                    status = data["state"]
                    if status != "succeeded":
                        print(data["error"] or f"Task is {status}", file=sys.stderr)
                        return 1 if status == "failed" else 2
                    data = data["result"]
            print(json.dumps(data, indent=2))
        return 0
    except (APIError, URLError, ValueError, OSError, RuntimeError) as exc:
        print(f"taskqueue: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130


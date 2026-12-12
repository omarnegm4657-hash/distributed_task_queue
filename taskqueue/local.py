"""Real process helpers for the benchmark and integration tests."""
from contextlib import contextmanager
from pathlib import Path
import os
import signal
import socket
import subprocess
import sys
import time

from .client import Client


def wait_for(predicate, label, timeout=20):
    until = time.monotonic() + timeout
    while time.monotonic() < until:
        try:
            result = predicate()
        except OSError:
            result = None
        if result:
            return result
        time.sleep(.05)
    raise RuntimeError(f"Timed out waiting for {label}")


def free_http_port():
    with socket.socket() as handle:
        handle.bind(("127.0.0.1", 0))
        return handle.getsockname()[1]


class Launch:
    def __init__(self, args, log):
        self.log = Path(log)
        self.log.parent.mkdir(parents=True, exist_ok=True)
        with self.log.open("wb") as output:
            windows = {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP} if os.name == "nt" else {}
            unix = {"start_new_session": True} if os.name != "nt" else {}
            self.process = subprocess.Popen(
                [sys.executable, "-u", "-m", "taskqueue", *map(str, args)],
                stdout=output, stderr=subprocess.STDOUT, **windows, **unix,
            )

    def check(self):
        if self.process.poll() is not None:
            raise RuntimeError(f"Process exited with code {self.process.returncode}: {self.log.read_text(errors='replace')}")

    def events(self):
        import json
        events = []
        for line in self.log.read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith("{"):
                try:
                    events.append(json.loads(line))
                except ValueError:
                    pass
        return events

    def interrupt(self):
        number = signal.CTRL_BREAK_EVENT if os.name == "nt" else signal.SIGTERM
        self.process.send_signal(number)

    def kill(self):
        if self.process.poll() is not None:
            return
        if os.name == "nt":
            subprocess.run(["taskkill", "/PID", str(self.process.pid), "/T", "/F"],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10)
            if self.process.poll() is None:
                self.process.kill()
        else:
            try:
                os.killpg(self.process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        self.process.wait(timeout=10)

    def close(self):
        if self.process.poll() is not None:
            return
        try:
            self.interrupt()
            self.process.wait(timeout=5)
        except (OSError, subprocess.TimeoutExpired):
            self.kill()


def broker_process(db, log, port=None, extra=()):
    port = port or free_http_port()
    launch = Launch(["broker", "--db", db, "--http-port", port, "--grpc-port", 0, *extra], log)
    client = Client(f"http://127.0.0.1:{port}")

    def config():
        launch.check()
        return client.call("/api/config")

    try:
        policy = wait_for(config, "broker startup")
        return launch, client, f"127.0.0.1:{policy['grpc_port']}", port
    except BaseException:
        launch.close()
        raise


def worker_process(endpoint, name, log, extra=()):
    return Launch(["worker", "--broker", endpoint, "--name", name, *extra], log)


@contextmanager
def running_broker(db, log, extra=()):
    launch, client, endpoint, _ = broker_process(db, log, extra=extra)
    try:
        yield client, endpoint
    finally:
        launch.close()


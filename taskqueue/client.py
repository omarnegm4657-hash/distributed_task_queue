"""Small HTTP client shared by the CLI, verification, and benchmark."""
import json
from urllib.error import HTTPError
from urllib.request import Request, ProxyHandler, build_opener


class APIError(RuntimeError):
    def __init__(self, status, detail):
        super().__init__(detail)
        self.status = status


class Client:
    def __init__(self, base):
        self.base = base.rstrip("/")
        self.opener = build_opener(ProxyHandler({}))

    def call(self, path, body=None, key=None):
        headers = {}
        if body is not None:
            headers["Content-Type"] = "application/json"
        if key is not None:
            headers["Idempotency-Key"] = key
        payload = None if body is None else json.dumps(body, allow_nan=False).encode()
        try:
            with self.opener.open(Request(self.base + path, data=payload, headers=headers), timeout=5) as response:
                return json.load(response)
        except HTTPError as exc:
            with exc:
                try:
                    detail = json.load(exc)["detail"]
                except (ValueError, KeyError):
                    detail = exc.reason
            raise APIError(exc.code, detail) from exc

    def submit(self, handler, args, key=None):
        return self.call("/api/tasks", {"task": handler, "args": args}, key)["id"]

    def status(self, task_id):
        return self.call(f"/api/tasks/{task_id}")


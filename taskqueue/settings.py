"""Limits and canonical JSON shared by the broker and workers."""
from dataclasses import dataclass
import json
import math

MAX_BYTES = 256 * 1024
MAX_ERROR = 1000
MAX_BATCH_TASKS = 40
MAX_BATCH_BYTES = 1024 * 1024
RPC_TIMEOUT = 2.0


def json_bytes(value):
    try:
        data = json.dumps(value, sort_keys=True, allow_nan=False, ensure_ascii=True,
                          separators=(",", ":")).encode("ascii")
    except (ValueError, TypeError, RecursionError) as exc:
        raise ValueError("Expected bounded, finite JSON data") from exc
    if len(data) > MAX_BYTES:
        raise ValueError(f"JSON exceeds the {MAX_BYTES}-byte limit")
    return data


@dataclass(frozen=True)
class Policy:
    lease: float = 30.0
    renew: float = 5.0
    deadline: float = 120.0
    max_attempts: int = 3
    worker_ttl: float = 15.0

    def __post_init__(self):
        timings = self.lease, self.renew, self.deadline, self.worker_ttl
        if not all(math.isfinite(value) and value > 0 for value in timings):
            raise ValueError("Timing limits must be finite and positive")
        if not self.renew < self.lease <= self.deadline or self.renew >= self.worker_ttl:
            raise ValueError("Require renew < lease <= deadline and renew < worker TTL")
        if not 1 <= self.max_attempts <= 10:
            raise ValueError("Maximum attempts must be between 1 and 10")


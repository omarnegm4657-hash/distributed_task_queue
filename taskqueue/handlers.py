"""Explicit registry of bounded task handlers."""
from dataclasses import dataclass
from math import isqrt
import re
from typing import Callable


class RetryableError(Exception):
    """A handler can request a retry for a temporary failure."""


def one_field(args, key):
    if not isinstance(args, dict) or set(args) != {key}:
        raise ValueError(f"Expected an arguments object with the field {key!r}")
    return args[key]


def numbers_args(args):
    values = one_field(args, "numbers")
    if not isinstance(values, list) or len(values) > 10_000:
        raise ValueError("numbers must be an array of up to 10,000 integers")
    if any(type(n) is not int or abs(n) > 10**12 for n in values):
        raise ValueError("Each number must be an integer between -10^12 and 10^12")


def text_args(args):
    text = one_field(args, "text")
    if not isinstance(text, str) or len(text) > 60_000:
        raise ValueError("text must be a string of up to 60,000 characters")


def prime_args(args):
    limit = one_field(args, "limit")
    if type(limit) is not int or not 2 <= limit <= 5_000_000:
        raise ValueError("limit must be an integer between 2 and 5,000,000")


def sum_numbers(numbers):
    return {"sum": sum(numbers), "count": len(numbers)}


def word_count(text):
    return {"words": len(re.findall(r"\S+", text)), "characters": len(text)}


def count_primes(limit):
    count = 1
    for candidate in range(3, limit + 1, 2):
        for divisor in range(3, isqrt(candidate) + 1, 2):
            if candidate % divisor == 0:
                break
        else:
            count += 1
    return {"limit": limit, "prime_count": count}


@dataclass(frozen=True)
class Handler:
    execute: Callable
    validate: Callable
    example: dict


HANDLERS = {
    "sum_numbers": Handler(sum_numbers, numbers_args, {"numbers": [1, 2, 3]}),
    "word_count": Handler(word_count, text_args, {"text": "Distributed systems course"}),
    "count_primes": Handler(count_primes, prime_args, {"limit": 200_000}),
}


def validate_task(name, args):
    handler = HANDLERS.get(name) if isinstance(name, str) else None
    if handler is None:
        raise ValueError("Unknown task type")
    handler.validate(args)


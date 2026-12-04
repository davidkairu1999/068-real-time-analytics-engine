"""Exact aggregates with atomic per-event admission and explicit EOF finalization."""

import json
import re
from datetime import UTC, datetime, timedelta
from fractions import Fraction

MAX_LINE_BYTES = 4096
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
IDENTIFIER = re.compile(r"[A-Za-z0-9_-]{1,64}\Z")
TIMESTAMP = re.compile(r"20[0-9]{2}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z\Z")


class StreamError(ValueError):
    """A controlled configuration, schema, identity or bounded-state failure."""


def integer(value, minimum, maximum):
    if type(value) is not int or not minimum <= value <= maximum:
        raise StreamError("integer outside supported range")
    return value


def _seconds(value):
    if not isinstance(value, str) or not TIMESTAMP.fullmatch(value):
        raise StreamError("timestamp must be canonical UTC seconds in years 2000 through 2099")
    try:
        date = datetime.fromisoformat(value)
    except ValueError as exc:
        raise StreamError("invalid UTC calendar timestamp") from exc
    delta = date - EPOCH
    return delta.days * 86400 + delta.seconds


def _format(value):
    if value is None:
        return None
    return (EPOCH + timedelta(seconds=value)).isoformat(timespec="seconds").replace("+00:00", "Z")


def validate_event(value):
    if not isinstance(value, dict) or set(value) != {"id", "timestamp", "category", "value"}:
        raise StreamError("event schema mismatch")
    if not isinstance(value["id"], str) or not IDENTIFIER.fullmatch(value["id"]):
        raise StreamError("invalid event identifier")
    _seconds(value["timestamp"])
    if not isinstance(value["category"], str):
        raise StreamError("invalid synthetic category")
    category = " ".join(value["category"].lower().split())
    if not re.fullmatch(r"[a-z0-9][a-z0-9 &-]{0,31}", category):
        raise StreamError("invalid synthetic category")
    return {
        "id": value["id"],
        "timestamp": value["timestamp"],
        "category": category,
        "value": integer(value["value"], -1000000000, 1000000000),
    }


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise StreamError("duplicate JSON key")
        result[key] = value
    return result


def _integer_token(token):
    if len(token) > 11:
        raise StreamError("integer token exceeds event bounds")
    return int(token)


def _reject_number(_token):
    raise StreamError("only finite JSON integer values are supported")


def decode_event(line):
    if not isinstance(line, bytes):
        raise StreamError("JSONL input must be bytes")
    if line.endswith(b"\n"):
        line = line[:-1]
        if line.endswith(b"\r"):
            line = line[:-1]
    if len(line) > MAX_LINE_BYTES:
        raise StreamError("JSONL line byte limit exceeded")
    try:
        value = json.loads(
            line.decode("utf-8"),
            object_pairs_hook=_pairs,
            parse_int=_integer_token,
            parse_float=_reject_number,
            parse_constant=_reject_number,
        )
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise StreamError("invalid bounded JSON event") from exc
    return validate_event(value)


class Engine:
    """One finite in-memory stream; identifiers remain remembered until destruction."""

    def __init__(
        self,
        window_seconds=60,
        lateness_seconds=10,
        max_ids=1000,
        max_buckets=100,
        max_records=10000,
    ):
        self.window_seconds = integer(window_seconds, 1, 3600)
        self.lateness_seconds = integer(lateness_seconds, 0, 3600)
        self.max_ids = integer(max_ids, 1, 10000)
        self.max_buckets = integer(max_buckets, 1, 100)
        self.max_records = integer(max_records, 1, 10000)
        self.seen = {}
        self.buckets = {}
        self.max_time = None
        self.watermark = None
        self.counters = {"records": 0, "accepted": 0, "duplicates": 0, "late": 0}
        self.closed = False

    def _aggregate(self, key, value):
        average = Fraction(value["sum"], value["count"])
        return {
            "window_start": _format(key[0]),
            "window_end": _format(key[0] + self.window_seconds),
            "category": key[1],
            **value,
            "average": {"numerator": average.numerator, "denominator": average.denominator},
        }

    def _frame(self, kind, finalized, event_id=None):
        frame = {
            "type": kind,
            "watermark": _format(self.watermark),
            "max_event_time": _format(self.max_time),
            "counters": dict(self.counters),
            "state": {"ids": len(self.seen), "buckets": len(self.buckets)},
            "finalized": finalized,
        }
        if event_id is not None:
            frame["event_id"] = event_id
        return frame

    def status(self):
        return {
            **self._frame("status", []),
            "closed": self.closed,
            "open": [self._aggregate(key, self.buckets[key]) for key in sorted(self.buckets)],
        }

    def process(self, value):
        if self.closed:
            raise StreamError("stream is already closed")
        event = validate_event(value)
        if self.counters["records"] >= self.max_records:
            raise StreamError("stream record limit reached")
        key = event["id"]
        fingerprint = (event["timestamp"], event["category"], event["value"])
        if key in self.seen:
            if self.seen[key] != fingerprint:
                raise StreamError("conflicting event identifier")
            self.counters["records"] += 1
            self.counters["duplicates"] += 1
            return self._frame("duplicate", [], key)
        if len(self.seen) >= self.max_ids:
            raise StreamError("deduplication identifier limit reached")
        timestamp = _seconds(event["timestamp"])
        if self.watermark is not None and timestamp < self.watermark:
            self.seen[key] = fingerprint
            self.counters["records"] += 1
            self.counters["late"] += 1
            return self._frame("late", [], key)
        maximum = timestamp if self.max_time is None else max(self.max_time, timestamp)
        watermark = maximum - self.lateness_seconds
        closing = [key for key in sorted(self.buckets) if key[0] + self.window_seconds <= watermark]
        bucket_key = (timestamp // self.window_seconds * self.window_seconds, event["category"])
        prospective = {key: value for key, value in self.buckets.items() if key not in closing}
        if bucket_key not in prospective and len(prospective) >= self.max_buckets:
            raise StreamError("active window-category bucket limit reached")
        prior = prospective.get(bucket_key)
        updated = {"count": 1, "sum": event["value"], "min": event["value"], "max": event["value"]}
        if prior is not None:
            updated = {
                "count": prior["count"] + 1,
                "sum": prior["sum"] + event["value"],
                "min": min(prior["min"], event["value"]),
                "max": max(prior["max"], event["value"]),
            }
        finalized = [
            {**self._aggregate(key, self.buckets[key]), "reason": "watermark"} for key in closing
        ]
        prospective[bucket_key] = updated
        # No admission failure below this point: publish the complete next state together.
        self.buckets = prospective
        self.seen[key] = fingerprint
        self.max_time, self.watermark = maximum, watermark
        self.counters["records"] += 1
        self.counters["accepted"] += 1
        return {
            **self._frame("update", finalized, key),
            "running": self._aggregate(bucket_key, updated),
        }

    def finish(self):
        if self.closed:
            raise StreamError("stream is already closed")
        finalized = [
            {**self._aggregate(key, self.buckets[key]), "reason": "end_of_stream"}
            for key in sorted(self.buckets)
        ]
        self.buckets = {}
        self.closed = True
        return self._frame("end", finalized)

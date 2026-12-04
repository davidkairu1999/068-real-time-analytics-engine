"""Precise event-time semantics, atomic admission and an independent batch oracle."""

import math
import random
from datetime import UTC, datetime, timedelta

import pytest
from support import event

from windowlab import Engine, StreamError


def test_window_edges_watermark_equality_late_and_duplicate_ordering():
    engine = Engine()
    first_event = event("a", "2025-01-01T00:00:59Z", value=3)
    first = engine.process(first_event)
    assert first["running"]["window_start"] == "2025-01-01T00:00:00Z"
    assert first["running"]["window_end"] == "2025-01-01T00:01:00Z"
    boundary = engine.process(event("b", "2025-01-01T00:01:00Z", value=7))
    assert boundary["running"]["window_start"] == "2025-01-01T00:01:00Z"
    assert boundary["finalized"] == []
    advanced = engine.process(event("c", "2025-01-01T00:01:10Z", "office", -2))
    assert advanced["watermark"] == "2025-01-01T00:01:00Z"
    assert len(advanced["finalized"]) == 1
    assert advanced["finalized"][0]["sum"] == 3
    assert advanced["finalized"][0]["reason"] == "watermark"
    equal = engine.process(event("equal", "2025-01-01T00:01:00Z", value=5))
    assert equal["type"] == "update"
    assert equal["running"]["count"] == 2 and equal["running"]["sum"] == 12
    assert equal["running"]["average"] == {"numerator": 6, "denominator": 1}
    late = engine.process(event("late", "2025-01-01T00:00:59Z", value=999))
    assert late["type"] == "late" and late["finalized"] == []
    assert late["watermark"] == equal["watermark"]
    assert engine.process(first_event)["type"] == "duplicate"
    before = engine.status()
    with pytest.raises(StreamError, match="conflicting"):
        engine.process({**first_event, "value": 4})
    assert engine.status() == before


def test_out_of_order_running_aggregates_are_exact_and_watermark_does_not_retreat():
    engine = Engine()
    first = engine.process(event("newer", "2025-01-01T00:00:40Z", " Books ", 7))
    second = engine.process(event("older", "2025-01-01T00:00:32Z", "BOOKS", -3))
    assert second["watermark"] == first["watermark"] == "2025-01-01T00:00:30Z"
    assert second["max_event_time"] == "2025-01-01T00:00:40Z"
    assert second["running"] == {
        "window_start": "2025-01-01T00:00:00Z",
        "window_end": "2025-01-01T00:01:00Z",
        "category": "books",
        "count": 2,
        "sum": 4,
        "min": -3,
        "max": 7,
        "average": {"numerator": 2, "denominator": 1},
    }
    assert engine.process(event("too-old", "2025-01-01T00:00:29Z"))["type"] == "late"


def test_negative_fractional_average_zero_and_large_exact_sum():
    engine = Engine()
    for index, value in enumerate([-1, 0, 0]):
        frame = engine.process(event(str(index), value=value))
    assert frame["running"]["average"] == {"numerator": -1, "denominator": 3}
    assert frame["running"]["min"] == -1 and frame["running"]["max"] == 0
    large = Engine()
    large.process(event("a", value=1000000000))
    result = large.process(event("b", value=1000000000))
    assert result["running"]["sum"] == 2000000000
    assert result["running"]["average"] == {"numerator": 1000000000, "denominator": 1}


def test_late_ids_are_remembered_duplicates_allowed_at_id_cap_and_record_cap_is_atomic():
    engine = Engine(max_ids=2, max_records=4)
    accepted = event("accepted", "2025-01-01T00:00:20Z")
    late = event("late", "2025-01-01T00:00:05Z")
    engine.process(accepted)
    assert engine.process(late)["type"] == "late"
    assert engine.process(late)["type"] == "duplicate"
    before = engine.status()
    with pytest.raises(StreamError, match="identifier limit"):
        engine.process(event("new", "2025-01-01T00:01:00Z"))
    assert engine.status() == before
    result = engine.process(accepted)
    assert result["type"] == "duplicate"
    assert result["counters"] == {"records": 4, "accepted": 1, "duplicates": 2, "late": 1}
    before = engine.status()
    with pytest.raises(StreamError, match="record limit"):
        engine.process(accepted)
    assert engine.status() == before


def test_bucket_cap_rejection_changes_neither_watermark_nor_dedup_state():
    engine = Engine(max_buckets=1)
    engine.process(event("first", "2025-01-01T00:00:10Z"))
    before = engine.status()
    rejected = event("retry-id", "2025-01-01T00:00:20Z", "office")
    with pytest.raises(StreamError, match="bucket limit"):
        engine.process(rejected)
    assert engine.status() == before
    accepted = engine.process({**rejected, "category": "books"})
    assert accepted["type"] == "update"
    assert accepted["state"] == {"ids": 2, "buckets": 1}


def test_watermark_finalization_frees_capacity_before_new_bucket_admission():
    engine = Engine(max_buckets=1, lateness_seconds=0)
    engine.process(event("first", "2025-01-01T00:00:10Z"))
    frame = engine.process(event("next", "2025-01-01T00:01:00Z", "office"))
    assert frame["type"] == "update"
    assert frame["state"] == {"ids": 2, "buckets": 1}
    assert len(frame["finalized"]) == 1
    assert frame["finalized"][0]["window_end"] == frame["watermark"]
    assert frame["running"]["category"] == "office"


def test_conflicting_duplicate_remains_conflict_after_its_window_finalizes():
    engine = Engine(lateness_seconds=0)
    old = event("old", "2025-01-01T00:00:00Z")
    engine.process(old)
    engine.process(event("advance", "2025-01-01T00:02:00Z"))
    before = engine.status()
    with pytest.raises(StreamError, match="conflicting"):
        engine.process({**old, "value": -1})
    assert engine.status() == before
    assert engine.process(old)["type"] == "duplicate"


def test_normalized_identity_and_caller_objects_cannot_mutate_engine_state():
    engine = Engine()
    source = event(category=" BOOKS ")
    response = engine.process(source)
    source["value"] = 999
    response["running"]["sum"] = 999
    response["counters"]["accepted"] = 999
    assert engine.process(event())["type"] == "duplicate"
    assert engine.status()["open"][0]["sum"] == 10
    assert engine.status()["counters"]["accepted"] == 1


@pytest.mark.parametrize("invalid", [{"id": "bad"}, {**event(), "value": True}])
def test_schema_errors_leave_all_engine_state_unchanged(invalid):
    engine = Engine()
    engine.process(event())
    before = engine.status()
    with pytest.raises(StreamError):
        engine.process(invalid)
    assert engine.status() == before


def test_eof_finalizes_remaining_buckets_once_without_infinite_watermark():
    engine = Engine()
    engine.process(event("b", category="office"))
    engine.process(event("a", category="books"))
    before = engine.status()
    final = engine.finish()
    assert final["type"] == "end"
    assert final["watermark"] == before["watermark"]
    assert final["max_event_time"] == before["max_event_time"]
    assert final["counters"] == before["counters"]
    assert final["state"] == {"ids": 2, "buckets": 0}
    assert [row["category"] for row in final["finalized"]] == ["books", "office"]
    assert all(row["reason"] == "end_of_stream" for row in final["finalized"])
    closed = engine.status()
    assert closed["closed"] is True and closed["open"] == []
    for operation in (engine.finish, lambda: engine.process(event("after"))):
        with pytest.raises(StreamError, match="closed"):
            operation()
        assert engine.status() == closed


def test_empty_stream_has_a_single_empty_end_frame():
    final = Engine().finish()
    assert final == {
        "type": "end",
        "watermark": None,
        "max_event_time": None,
        "counters": {"records": 0, "accepted": 0, "duplicates": 0, "late": 0},
        "state": {"ids": 0, "buckets": 0},
        "finalized": [],
    }


def test_seeded_arrivals_match_independent_batch_reference():
    randomizer = random.Random(6801)
    base = datetime(2025, 1, 1, tzinfo=UTC)
    arrivals = []
    for index in range(80):
        second = max(0, index * 3 + randomizer.randint(-20, 8))
        timestamp = (base + timedelta(seconds=second)).strftime("%Y-%m-%dT%H:%M:%SZ")
        item = event(
            f"r{index}",
            timestamp,
            randomizer.choice(["books", "office"]),
            randomizer.randint(-20, 20),
        )
        arrivals.append(item)
        if index % 7 == 0:
            arrivals.append(dict(item))
    engine = Engine(window_seconds=30, lateness_seconds=10)
    seen, groups, finalized = set(), {}, []
    maximum, previous_watermark = None, None
    expected_counts = {"records": 0, "accepted": 0, "duplicates": 0, "late": 0}
    for item in arrivals:
        timestamp = int(
            datetime.strptime(item["timestamp"], "%Y-%m-%dT%H:%M:%SZ")
            .replace(tzinfo=UTC)
            .timestamp()
        )
        expected_counts["records"] += 1
        if item["id"] in seen:
            kind = "duplicate"
            expected_counts["duplicates"] += 1
        elif maximum is not None and timestamp < maximum - 10:
            kind = "late"
            seen.add(item["id"])
            expected_counts["late"] += 1
        else:
            kind = "update"
            seen.add(item["id"])
            expected_counts["accepted"] += 1
            maximum = timestamp if maximum is None else max(maximum, timestamp)
            groups.setdefault((timestamp // 30 * 30, item["category"]), []).append(item["value"])
        frame = engine.process(item)
        assert frame["type"] == kind
        assert frame["counters"] == expected_counts
        assert previous_watermark is None or frame["watermark"] >= previous_watermark
        previous_watermark = frame["watermark"]
        assert all(row["window_end"] <= frame["watermark"] for row in frame["finalized"])
        finalized.extend(frame["finalized"])
    final = engine.finish()
    assert final["watermark"] == previous_watermark
    finalized.extend(final["finalized"])
    expected = []
    for (start, category), values in sorted(groups.items()):
        total = sum(values)
        divisor = math.gcd(total, len(values))
        expected.append(
            {
                "window_start": datetime.fromtimestamp(start, UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "window_end": datetime.fromtimestamp(start + 30, UTC).strftime(
                    "%Y-%m-%dT%H:%M:%SZ"
                ),
                "category": category,
                "count": len(values),
                "sum": total,
                "min": min(values),
                "max": max(values),
                "average": {"numerator": total // divisor, "denominator": len(values) // divisor},
            }
        )
    observed = sorted(
        [{key: value for key, value in row.items() if key != "reason"} for row in finalized],
        key=lambda row: (row["window_start"], row["category"]),
    )
    assert observed == expected
    assert len({(row["window_start"], row["category"]) for row in finalized}) == len(finalized)

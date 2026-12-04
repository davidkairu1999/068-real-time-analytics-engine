"""Strict event and bounded configuration contracts."""

import json

import pytest
from support import encoded, event

from windowlab import Engine, StreamError, decode_event


@pytest.mark.parametrize("field", ["id", "timestamp", "category", "value"])
def test_required_event_fields(field):
    item = event()
    del item[field]
    with pytest.raises(StreamError):
        Engine().process(item)


def test_unknown_event_fields_are_rejected():
    with pytest.raises(StreamError):
        Engine().process({**event(), "extra": "not permitted"})


@pytest.mark.parametrize("value", [True, False, "1", 1.0, None, [], {}, -1000000001, 1000000001])
def test_values_are_bounded_integers_without_boolean_coercion(value):
    with pytest.raises(StreamError):
        Engine().process(event(value=value))


@pytest.mark.parametrize("identifier", [None, True, "", "with space", "../path", "é", "x" * 65])
def test_identifiers_are_strict_bounded_ascii(identifier):
    with pytest.raises(StreamError):
        Engine().process(event(identifier=identifier))


@pytest.mark.parametrize("category", [None, 1, "", " ", "é", "x" * 33, "bad/category", "\ud800"])
def test_categories_are_bounded_normalized_ascii(category):
    with pytest.raises(StreamError):
        Engine().process(event(category=category))


@pytest.mark.parametrize(
    "timestamp",
    [
        None,
        0,
        "2025-01-01",
        "2025-01-01T00:00:00",
        "2025-01-01T00:00:00+00:00",
        "2025-01-01T00:00:00.000Z",
        "2025-01-01T00:00:00z",
        "2025-02-29T00:00:00Z",
        "2024-02-30T00:00:00Z",
        "2025-13-01T00:00:00Z",
        "2025-01-01T24:00:00Z",
        "2025-01-01T00:00:60Z",
        "1999-12-31T23:59:59Z",
        "2100-01-01T00:00:00Z",
    ],
)
def test_timestamps_are_calendar_valid_canonical_utc_seconds(timestamp):
    with pytest.raises(StreamError):
        Engine().process(event(timestamp=timestamp))


@pytest.mark.parametrize(
    "timestamp", ["2000-01-01T00:00:00Z", "2024-02-29T00:00:00Z", "2099-12-31T23:59:59Z"]
)
def test_valid_calendar_edges_are_supported(timestamp):
    engine = Engine()
    engine.process(event(timestamp=timestamp))
    engine.finish()


@pytest.mark.parametrize(
    "line",
    [
        b"",
        b"\n",
        b"{",
        b"\xff",
        b"[]",
        b"null",
        b'{"id":"one","id":"two"}',
        b'{"value":NaN}',
        b'{"value":Infinity}',
        b'{"value":-Infinity}',
        b'{"value":1.0}',
        b'{"value":1e999999999999999999999}',
        b'{"value":' + b"9" * 5000 + b"}",
        b'{"id":"\\ud800"}',
    ],
)
def test_malformed_or_noninteger_json_is_controlled(line):
    with pytest.raises(StreamError):
        Engine().process(decode_event(line))


def test_json_duplicate_keys_rejected_even_when_values_identical():
    line = encoded(event()).rstrip()[:-1] + b',"value":10}\n'
    with pytest.raises(StreamError):
        decode_event(line)


@pytest.mark.parametrize(
    "options",
    [
        {"window_seconds": 0},
        {"window_seconds": -1},
        {"window_seconds": True},
        {"window_seconds": 1.0},
        {"window_seconds": 3601},
        {"lateness_seconds": -1},
        {"lateness_seconds": False},
        {"lateness_seconds": 3601},
        {"max_ids": 0},
        {"max_ids": True},
        {"max_ids": 10001},
        {"max_buckets": 0},
        {"max_buckets": "1"},
        {"max_buckets": 101},
        {"max_records": 0},
        {"max_records": False},
        {"max_records": 10001},
    ],
)
def test_invalid_configuration_is_rejected(options):
    with pytest.raises(StreamError):
        Engine(**options)


def test_event_object_and_json_input_types_are_explicit():
    for item in (None, [], "event", 1):
        with pytest.raises(StreamError):
            Engine().process(item)
    with pytest.raises(StreamError):
        decode_event(json.dumps(event()))

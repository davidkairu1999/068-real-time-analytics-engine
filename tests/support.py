"""Deterministic synthetic events shared by engine and subprocess tests."""

import json


def event(identifier="e1", timestamp="2025-01-01T00:00:10Z", category="books", value=10):
    return {"id": identifier, "timestamp": timestamp, "category": category, "value": value}


def encoded(value):
    return json.dumps(value, ensure_ascii=True, separators=(",", ":")).encode() + b"\n"

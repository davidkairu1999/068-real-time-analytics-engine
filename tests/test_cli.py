"""Observable streaming output before EOF through real bounded subprocess pipes."""

import io
import json
import os
import selectors
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path

import pytest
from support import encoded, event

from windowlab.__main__ import main

PROJECT = Path(__file__).resolve().parents[1]


@contextmanager
def interactive_process(*arguments):
    process = subprocess.Popen(
        [sys.executable, "-m", "windowlab", *arguments],
        cwd=PROJECT,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        bufsize=0,
    )
    try:
        yield process
    finally:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=3)
        for stream in (process.stdin, process.stdout, process.stderr):
            stream.close()


def read_frame(process, pending, timeout=3):
    deadline = time.monotonic() + timeout
    with selectors.DefaultSelector() as selector:
        selector.register(process.stdout, selectors.EVENT_READ)
        while b"\n" not in pending:
            remaining = deadline - time.monotonic()
            assert remaining > 0 and selector.select(remaining), (
                "response not flushed before deadline"
            )
            chunk = os.read(process.stdout.fileno(), 8192)
            assert chunk, "stream closed before a complete response"
            pending.extend(chunk)
            assert len(pending) <= 1000000
    line, _, rest = pending.partition(b"\n")
    pending[:] = rest
    return json.loads(line)


def test_actual_subprocess_emits_each_response_while_stdin_is_still_open():
    arrivals = [
        event("a", "2025-01-01T00:00:20Z", value=4),
        event("b", "2025-01-01T00:00:15Z", value=-2),
        event("b", "2025-01-01T00:00:15Z", value=-2),
        event("advance", "2025-01-01T00:01:20Z", "office", 9),
        event("late", "2025-01-01T00:00:05Z"),
        event("late", "2025-01-01T00:00:05Z"),
    ]
    expected_types = ["update", "update", "duplicate", "update", "late", "duplicate"]
    pending, frames = bytearray(), []
    with interactive_process() as process:
        for item, kind in zip(arrivals, expected_types, strict=True):
            process.stdin.write(encoded(item))
            process.stdin.flush()
            frame = read_frame(process, pending)
            assert frame["type"] == kind and frame["event_id"] == item["id"]
            assert process.poll() is None
            assert not process.stdin.closed
            frames.append(frame)
        assert frames[1]["running"]["average"] == {"numerator": 1, "denominator": 1}
        assert frames[3]["finalized"][0]["sum"] == 2
        assert frames[3]["finalized"][0]["count"] == 2
        process.stdin.close()
        final = read_frame(process, pending)
        assert final["type"] == "end"
        assert final["counters"] == {"records": 6, "accepted": 3, "duplicates": 2, "late": 1}
        assert final["watermark"] == frames[-1]["watermark"]
        assert final["state"] == {"ids": 4, "buckets": 0}
        assert len(final["finalized"]) == 1 and final["finalized"][0]["sum"] == 9
        assert process.wait(timeout=3) == 0
        assert process.stdout.read() == b"" and not pending
        assert process.stderr.read() == b""


def run_cli(data, *arguments):
    return subprocess.run(
        [sys.executable, "-m", "windowlab", *arguments],
        cwd=PROJECT,
        input=data,
        capture_output=True,
        timeout=5,
        check=False,
    )


@pytest.mark.parametrize("ending", [b"", b"\n", b"\r\n"])
def test_exact_line_bound_accepts_last_record_and_supported_delimiters(ending):
    payload = encoded(event()).rstrip(b"\n")
    payload += b" " * (4096 - len(payload))
    result = run_cli(payload + ending)
    assert result.returncode == 0, result.stderr
    assert [json.loads(line)["type"] for line in result.stdout.splitlines()] == ["update", "end"]


@pytest.mark.parametrize(
    "payload",
    [
        b"\n",
        b"\xff\n",
        b"{\n",
        b'{"value":NaN}\n',
        b'{"value":1e999999999999999999}\n',
        b'{"id":"\\ud800"}\n',
        b" " * 4097 + b"\n",
    ],
)
def test_invalid_stream_exits_without_traceback_or_false_end_frame(payload):
    result = run_cli(payload)
    assert result.returncode == 2
    assert result.stdout == b""
    assert b"Traceback" not in result.stderr
    error = json.loads(result.stderr)
    assert error["type"] == "error" and error["line"] == 1


def test_conflicting_duplicate_keeps_prior_output_and_stops_at_error_line():
    result = run_cli(encoded(event()) + encoded(event(value=11)))
    assert result.returncode == 2
    frames = [json.loads(line) for line in result.stdout.splitlines()]
    assert len(frames) == 1 and frames[0]["type"] == "update"
    error = json.loads(result.stderr)
    assert error["line"] == 2 and "conflicting" in error["error"]


def test_unicode_line_separator_inside_json_does_not_split_a_record():
    payload = json.dumps(event(category="books\u2028office"), ensure_ascii=False).encode() + b"\n"
    result = run_cli(payload)
    assert result.returncode == 0, result.stderr
    frames = [json.loads(line) for line in result.stdout.splitlines()]
    assert len(frames) == 2 and frames[0]["running"]["category"] == "books office"


def test_empty_stdin_and_record_limit_exit_meaningfully():
    empty = run_cli(b"")
    assert empty.returncode == 0
    assert json.loads(empty.stdout)["type"] == "end"
    limited = run_cli(encoded(event()) * 2, "--max-records", "1")
    assert limited.returncode == 2
    assert len(limited.stdout.splitlines()) == 1
    assert json.loads(limited.stderr)["line"] == 2


def test_cli_main_success_and_error_dispatch(monkeypatch, capsys):
    monkeypatch.setattr(sys, "stdin", io.TextIOWrapper(io.BytesIO(encoded(event()))))
    assert main(["--window-seconds", "30", "--allowed-lateness-seconds", "0"]) == 0
    captured = capsys.readouterr()
    assert [json.loads(line)["type"] for line in captured.out.splitlines()] == ["update", "end"]
    monkeypatch.setattr(sys, "stdin", io.TextIOWrapper(io.BytesIO(b"bad\n")))
    assert main([]) == 2
    assert json.loads(capsys.readouterr().err)["line"] == 1
    assert main(["--max-buckets", "0"]) == 2
    assert json.loads(capsys.readouterr().err)["line"] == 0

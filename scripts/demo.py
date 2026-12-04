"""Drive real installed CLI pipes and require a response before sending the next line."""

import hashlib
import json
import os
import platform
import selectors
import subprocess
import sys
import time
from pathlib import Path
from tempfile import TemporaryDirectory


class Lines:
    def __init__(self, stream):
        self.stream = stream
        self.buffer = bytearray()
        self.selector = selectors.DefaultSelector()
        self.selector.register(stream, selectors.EVENT_READ)

    def read(self, timeout=3):
        deadline = time.monotonic() + timeout
        while b"\n" not in self.buffer:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not self.selector.select(remaining):
                raise AssertionError("incremental response deadline exceeded")
            chunk = os.read(self.stream.fileno(), 65536)
            assert chunk, "stream ended before the expected response"
            self.buffer.extend(chunk)
            assert len(self.buffer) <= 65536, "response exceeded bounded harness buffer"
        line, _, rest = self.buffer.partition(b"\n")
        self.buffer = bytearray(rest)
        return json.loads(line)

    def close(self):
        self.selector.close()


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=2)
    for stream in (process.stdin, process.stdout, process.stderr):
        stream.close()


def fingerprint(path):
    return hashlib.sha256(path.read_bytes()).hexdigest(), path.stat().st_mtime_ns


def launch(directory):
    return subprocess.Popen(
        [
            sys.executable,
            "-I",
            "-m",
            "windowlab",
            "--window-seconds",
            "60",
            "--allowed-lateness-seconds",
            "10",
        ],
        cwd=directory,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        bufsize=0,
    )


def main():
    root = Path(__file__).resolve().parents[1]
    scratch, evidence = root / ".scratch", root / "evidence"
    scratch.mkdir(exist_ok=True)
    evidence.mkdir(exist_ok=True)
    receipt = evidence / "integration.json"
    receipt.unlink(missing_ok=True)
    source = root / "fixtures/events.jsonl"
    original = fingerprint(source)
    records = source.read_bytes().split(b"\n")
    assert records.pop() == b"" and len(records) == 10
    print(
        f"Project 068 actual interactive installed CLI ({platform.system()}, "
        f"Python {platform.python_version()})"
    )
    print("Each input line is written and flushed; its response is read before sending more input.")
    with TemporaryDirectory(prefix="window-demo-", dir=scratch) as directory:
        process = launch(directory)
        reader = Lines(process.stdout)
        frames = []
        try:
            for number, record in enumerate(records, 1):
                process.stdin.write(record + b"\n")
                process.stdin.flush()
                frame = reader.read()
                assert process.poll() is None and not process.stdin.closed
                frames.append(frame)
                print(f"\nINPUT {number}; OBSERVED BEFORE EOF\n{json.dumps(frame, sort_keys=True)}")
            assert [frame["type"] for frame in frames] == [
                "update",
                "update",
                "update",
                "duplicate",
                "update",
                "late",
                "duplicate",
                "update",
                "update",
                "update",
            ]
            assert frames[1]["running"]["count"] == 2
            assert frames[1]["running"]["sum"] == 6
            assert frames[4]["watermark"] == "2026-01-01T00:01:00Z"
            assert len(frames[4]["finalized"]) == 2
            assert frames[7]["type"] == "update"  # equality with pre-event watermark
            assert frames[-1]["running"]["average"] == {"numerator": 19, "denominator": 3}
            watermarks = [frame["watermark"] for frame in frames]
            assert watermarks == sorted(watermarks)
            process.stdin.close()
            final = reader.read()
            assert final["type"] == "end" and final["watermark"] == frames[-1]["watermark"]
            assert len(final["finalized"]) == 2
            assert final["state"] == {"ids": 8, "buckets": 0}
            assert final["counters"] == {"records": 10, "accepted": 7, "duplicates": 2, "late": 1}
            assert process.wait(timeout=3) == 0
            assert (
                not reader.buffer and process.stdout.read() == b"" and process.stderr.read() == b""
            )
            print(f"\nINPUT EOF; FINAL RESPONSE\n{json.dumps(final, sort_keys=True)}")
        finally:
            reader.close()
            stop(process)
        finalized = [row for frame in [*frames, final] for row in frame["finalized"]]
        assert len(finalized) == 4
        assert sum(row["count"] for row in finalized) == 7
        assert sum(row["sum"] for row in finalized) == 26
        assert all(row["reason"] == "watermark" for row in frames[4]["finalized"])
        assert all(row["reason"] == "end_of_stream" for row in final["finalized"])
        conflicting = launch(directory)
        output, errors = Lines(conflicting.stdout), Lines(conflicting.stderr)
        try:
            conflicting.stdin.write(records[0] + b"\n")
            conflicting.stdin.flush()
            accepted = output.read()
            assert accepted["type"] == "update" and conflicting.poll() is None
            changed = json.loads(records[0])
            changed["value"] = 11
            conflicting.stdin.write(json.dumps(changed).encode() + b"\n")
            conflicting.stdin.flush()
            error = errors.read()
            assert error == {"type": "error", "error": "conflicting event identifier", "line": 2}
            assert conflicting.wait(timeout=3) == 2
            assert not output.buffer and conflicting.stdout.read() == b""
            print(f"\nSEPARATE CONFLICT SESSION; EXIT 2\n{json.dumps(error, sort_keys=True)}")
        finally:
            output.close()
            errors.close()
            stop(conflicting)
        assert fingerprint(source) == original
        assert not list(Path(directory).iterdir())
    assert not Path(directory).exists()
    proof = {
        "status": "PASS",
        "runtime": {"python": platform.python_version(), "platform": platform.system()},
        "session": {
            "pid": process.pid,
            "exit_code": process.returncode,
            "input_records": 10,
            "pre_eof_observations": len(frames),
            "running_before_eof": True,
            "finalized_before_eof": True,
            "out_of_order_accepted": True,
            "watermarks_monotonic": True,
            "exact_average_verified": True,
            "frames": frames,
            "end": final,
        },
        "conflict_session": {
            "pid": conflicting.pid,
            "exit_code": conflicting.returncode,
            "error": error,
            "no_final_flush": True,
        },
        "source_preserved": True,
        "source_sha256": original[0],
        "cleanup": {
            "owned_processes_stopped": process.poll() is not None
            and conflicting.poll() is not None,
            "owned_pipes_closed": all(
                stream.closed
                for child in (process, conflicting)
                for stream in (child.stdin, child.stdout, child.stderr)
            ),
            "owned_scratch_removed": not Path(directory).exists(),
        },
    }
    receipt.write_text(json.dumps(proof, sort_keys=True, indent=2) + "\n")
    print(
        "\nVERIFIED: 10 responses observed while stdin remained open; "
        "running and finalized output before EOF."
    )
    print(
        "VERIFIED: 7 accepted / 2 duplicate / 1 late; 4 finalized buckets; "
        "exact accepted sum 26; final books-window average 19/3."
    )
    print(
        "VERIFIED: EOF flush preserves watermark; conflicting duplicate exits 2; "
        "source preserved; owned children/pipes/scratch cleaned."
    )


if __name__ == "__main__":
    main()

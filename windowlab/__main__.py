"""Read bounded JSONL on stdin and flush one response per event, followed by EOF."""

import argparse
import json
import sys
from contextlib import suppress

from .core import MAX_LINE_BYTES, Engine, StreamError, decode_event


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--window-seconds", type=int, default=60)
    parser.add_argument("--allowed-lateness-seconds", type=int, default=10)
    parser.add_argument("--max-ids", type=int, default=1000)
    parser.add_argument("--max-buckets", type=int, default=100)
    parser.add_argument("--max-records", type=int, default=10000)
    args = parser.parse_args(argv)
    number = 0
    try:
        engine = Engine(
            args.window_seconds,
            args.allowed_lateness_seconds,
            args.max_ids,
            args.max_buckets,
            args.max_records,
        )
        while line := sys.stdin.buffer.readline(MAX_LINE_BYTES + 2):
            number += 1
            result = engine.process(decode_event(line))
            print(json.dumps(result, sort_keys=True, separators=(",", ":")), flush=True)
        print(json.dumps(engine.finish(), sort_keys=True, separators=(",", ":")), flush=True)
    except BrokenPipeError:
        with suppress(BrokenPipeError):
            sys.stdout.close()
        return 2
    except (StreamError, OSError) as exc:
        message = str(exc) if isinstance(exc, StreamError) else "stream I/O failed"
        print(json.dumps({"type": "error", "error": message, "line": number}), file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

# Project 068 — Real-Time Analytics Engine

A bounded event-time stream processor that reads synthetic JSONL from stdin and
flushes one JSON response for each valid event before reading the next. It maintains
tumbling windows, exact running aggregates, monotonic watermarks and duplicate-ID
state. Windows finalize as the watermark advances; EOF explicitly flushes those
still open.

This is a finite, single-process, in-memory laboratory using Python's standard
library. Personal documentation review, code walkthrough and independent practice
remain **Pending**.

## Install and run

Use Python 3.12 from this independent repository:

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install --require-hashes -r requirements-dev.txt
.venv/bin/python -m pip install --no-build-isolation --no-deps -e .
.venv/bin/python -m pip check
.venv/bin/python -m windowlab --help
.venv/bin/python -m windowlab < fixtures/events.jsonl
```

Runtime has no third-party dependencies; development tools are pinned with hashes.
The installed `windowlab` command accepts the same arguments as `python -m windowlab`.
There is no subcommand. To change the event-time policy:

```sh
.venv/bin/python -m windowlab --window-seconds 60 --allowed-lateness-seconds 10 --max-ids 1000 --max-buckets 100 --max-records 10000 < fixtures/events.jsonl
.venv/bin/python scripts/demo.py
```

The interactive demonstration launches the installed CLI in a separate process,
writes one event, and reads its response while stdin is still open before sending
the next event. It checks running and finalized output before EOF, out-of-order
acceptance, exact duplicates, a late event and a separate conflicting-ID session.
See the captured [demonstration](docs/demo.txt) and [verification](docs/verification.md)
for actual executed evidence. A file redirection alone does not prove before-EOF
interaction.

## Event and response contracts

Each nonempty input line must be one UTF-8 JSON object with exactly these fields:

```json
{"id":"event-1","timestamp":"2026-01-01T00:00:20Z","category":"Books","value":10}
```

| Field | Contract |
| --- | --- |
| `id` | 1–64 ASCII letters, digits, underscores or hyphens; identity is case sensitive |
| `timestamp` | Valid UTC calendar time in canonical `YYYY-MM-DDTHH:MM:SSZ` form, years 2000–2099 |
| `category` | Lowercased with whitespace collapsed; then 1–32 ASCII characters, starting with a letter or digit and otherwise allowing letters, digits, spaces, `&` and `-` |
| `value` | Native JSON integer from −1,000,000,000 through 1,000,000,000; zero and negative values are valid |

Blank lines, missing/extra fields, duplicate JSON keys, invalid UTF-8, booleans as
integers, floating-point/exponent numbers and nonfinite numbers are rejected.
Timestamp offsets, fractions and leap seconds are unsupported. Each payload is
limited to 4,096 bytes, excluding its optional LF or CRLF terminator. A final valid
line without a newline is accepted at EOF.

An `update`, `duplicate` or `late` response contains `event_id`, `watermark`,
`max_event_time`, `counters`, `state` and `finalized`. An update also contains its
`running` window-category aggregate. Aggregates report window start/end, category,
count, sum, minimum, maximum and an exact reduced rational average:
`{"numerator":19,"denominator":3}` represents 19/3 without floating-point rounding.
Finalized aggregates add reason `watermark` or `end_of_stream`.

Counters distinguish all processed records, accepted events, exact duplicates and
late events. State counts remembered IDs and active window-category buckets. The
final `end` frame flushes open buckets once, leaves the watermark unchanged and has
zero active buckets. An empty stream produces an end frame with null event-time
fields and no aggregates.

## Event-time policy

Windows are aligned to the Unix epoch using integer UTC seconds. For width `W`,
an event at `t` belongs to `[floor(t/W)*W, floor(t/W)*W + W)`: the start is inclusive
and the end is exclusive. A timestamp exactly on a boundary enters the next window.
Each category has a separate aggregate within a window.

The watermark is the largest **accepted event timestamp** minus allowed lateness.
It never decreases. A previously unseen event is late when its timestamp is
strictly less than the watermark **before that event**; equality is accepted.
Late events do not change aggregates, maximum event time or watermark. This policy
can reject an event even when another category's bucket for that window is still
open. Accepted events advance the watermark when appropriate and finalize every
existing bucket whose end is less than or equal to the new watermark.

Processing time is when the program receives an event; it does not determine its
window. Waiting without input does not advance event time or close windows. EOF
flushes remaining buckets without inventing a later watermark.

The captured installed-CLI demo verifies these rules: an out-of-order event remains admissible,
the fifth input advances the watermark to `2026-01-01T00:01:00Z`, and a later event
exactly at that watermark is accepted. It observes all 10 input responses before
EOF: 7 accepted events, 2 duplicate records and 1 late event, producing 4 finalized
buckets totaling 26. Two buckets finalize during the fifth input and two at EOF;
the final books bucket has count 3, sum 19 and exact average 19/3.

## Identity, bounds and failures

Identity checks precede lateness. Reusing an ID with the same timestamp, normalized
category and integer value produces `duplicate`, including after its bucket was
finalized. Reusing it with different content raises a conflict. New late IDs are
remembered too, so repeating that late event becomes a duplicate.

| Option | Default | Supported range |
| --- | ---: | ---: |
| `--window-seconds` | 60 | 1–3,600 |
| `--allowed-lateness-seconds` | 10 | 0–3,600 |
| `--max-ids` | 1,000 | 1–10,000 |
| `--max-buckets` | 100 | 1–100 |
| `--max-records` | 10,000 | 1–10,000 |

IDs are never evicted during a stream. At the ID cap, exact duplicates remain
admissible until the record cap; a new ID, including a late ID, fails. The record
cap includes accepted, duplicate and late records. An accepted event first computes
the buckets its prospective watermark would close, then checks remaining active
capacity. This allows advancement to free capacity. Invalid events, conflicts and
cap failures leave engine state unchanged.

The CLI exits 0 after a valid EOF and 2 on a schema, conflict, capacity or I/O
failure. Controlled errors go to stderr with the input line number and without
echoing event values. An error stops the stream without an end frame; previously
emitted stdout remains valid output and is not rolled back. A caller requiring a
complete stream must require the end frame and successful exit. stdout backpressure
can block processing; the engine provides no idle timeout.

The caps bound logical state and total successful input records, not operating-system
memory or wall-clock execution. All state is lost on process restart. This project
does not provide persistent checkpoints, distributed processing, broker delivery
guarantees, automatic deduplication eviction or an exactly-once external sink.

## Complete quality checks

```sh
mkdir -p evidence .scratch/build-temp
.venv/bin/python -m pip check
.venv/bin/ruff check windowlab tests scripts
.venv/bin/ruff format --check windowlab tests scripts
.venv/bin/pytest --cov=windowlab --cov-branch --cov-report=term-missing
.venv/bin/python -m pip_audit -r requirements-runtime.txt --require-hashes --disable-pip --format json --output evidence/runtime-audit.json
.venv/bin/python -m pip_audit -r requirements-dev.txt --require-hashes --disable-pip --format json --output evidence/tooling-audit.json
TMPDIR="$PWD/.scratch/build-temp" .venv/bin/python -m build --no-isolation
.venv/bin/python scripts/verify_wheel.py
.venv/bin/python scripts/demo.py > evidence/demo.txt
```

Read [architecture](docs/architecture.md), [verification](docs/verification.md),
[project report](docs/project-report.md) and [learning guide](docs/learning-guide.md).
The independent challenge—bounded sliding-window aggregation checked against a
batch reference—is **reserved and unimplemented**.

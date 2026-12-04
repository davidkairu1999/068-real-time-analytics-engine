# Architecture — incremental event-time windows

## Dataflow and ownership

```mermaid
flowchart LR
    A[Synthetic JSONL on stdin] --> B[Bounded UTF-8 and strict schema decoder]
    B --> C[ID and pre-event watermark admission]
    C --> D[Prospective window state and cap checks]
    D --> E[Commit one in-memory transition]
    E --> F[Flush one JSON response to stdout]
    C --> G[Duplicate or late response]
    G --> F
    H[EOF] --> I[Finalize remaining buckets once]
    I --> F
```

`windowlab/core.py` owns strict event validation and the finite `Engine` state
machine. `windowlab/__main__.py` reads at most 4,098 bytes per line read, allowing
a 4,096-byte payload plus CRLF, and explicitly flushes each response before its
next read. It does not buffer the entire input or wait for EOF before reporting.
The application opens no network listener, starts no worker process and writes no
source or output file itself. The caller owns stdin/stdout redirection.

The demonstration owns separate installed-CLI subprocesses and temporary working
directories. Its bounded pipe reader requires each response while the child is
alive and stdin remains open. It later closes stdin, observes the end frame and
checks exit status. A separate session verifies conflicting-ID failure. Demo
cleanup concerns only its children, pipes and temporary directory; checked-in
fixtures are read and checked for unchanged bytes and modification time.

## State and exact arithmetic

The engine retains a map from ID to normalized `(timestamp, category, value)`, a
map from `(window_start_seconds, category)` to `{count, sum, min, max}`, the maximum
accepted timestamp, its watermark, four counters, and a closed flag. Snapshots and
response aggregates copy their mutable content rather than exposing aggregate
state through returned dictionaries.

Timestamp parsing requires canonical UTC whole seconds in years 2000–2099. Integer
seconds are calculated from a UTC datetime delta, without floating-point epoch
conversion. A tumbling window of width `W` is `[floor(t/W)*W, floor(t/W)*W + W)`.
Windows align with the Unix epoch; arbitrary supported widths need not divide a
calendar minute or day. Internal formatted values can extend into 1999 for an
initial watermark or 2100 for a final window end without admitting input outside
the supported input years.

Counts and sums are Python integers. At most 10,000 records with values bounded by
absolute 1,000,000,000 imply an aggregate sum bounded by absolute 10,000,000,000,000.
Minimum and maximum initialize from the first actual value, including zero or a
negative number. Averages use `Fraction(sum, count)` and serialize the reduced
numerator and positive denominator. Zero averages are represented as 0/1. No
empty aggregate is created.

## Atomic event admission

The engine validates and normalizes events even when called directly through the
Python API. The CLI decoder additionally rejects duplicate JSON keys, noninteger
JSON numbers, invalid encoding and oversized payloads. The record cap is checked
before any event transition. For an admissible record, evaluation proceeds in this
order:

| Step | Decision and effect |
| --- | --- |
| Existing ID | Equal normalized content increments only record/duplicate counters; different content raises a conflict |
| New ID capacity | Reject if the remembered-ID limit has already been reached |
| Lateness | If `timestamp < previous_watermark`, remember the ID and increment record/late counters without updating aggregates or event time |
| Prospective event time | Set maximum to `max(previous_maximum, timestamp)` and watermark to maximum minus configured lateness |
| Prospective buckets | Identify all existing buckets with `end <= new_watermark`, remove them from the candidate map, then check capacity for the event's bucket |
| Aggregate and commit | Construct the updated aggregate and sorted finalized output, then replace bucket state and record the ID, event time and accepted counters together |

Expected validation, identity and cap failures occur before mutation. Existing
aggregate dictionaries are not edited while constructing the candidate map.
Atomicity applies to one engine call; it is not a transaction spanning stdout,
multiple events or process crashes. An output I/O failure can occur after the
in-memory transition, and previously emitted frames cannot be recalled.

Exact duplicates and late records do not advance the watermark. A timestamp equal
to the pre-event watermark is accepted. Lateness is an event-timestamp cutoff,
not merely a test of whether the event's window has already finalized. An accepted
event cannot reopen a finalized window: its timestamp is at least the old
watermark, and any finalized window ended at or before that watermark.

For a 60-second window and 10 seconds of allowed lateness, an event at 00:00:20
sets watermark 00:00:10. An arrival at 00:00:15 can still contribute. An event at
00:01:10 then sets watermark 00:01:00 and finalizes all categories in the first
minute. A new event at 00:00:59 is late, while one at 00:01:00 remains admissible.
Arrival order changes intermediate output and can change late admission; event
time determines window membership.

## Responses, finalization and failure

Every successfully processed input produces one frame with type `update`,
`duplicate` or `late`. Each has counters `records`, `accepted`, `duplicates`, `late`
and state counts `ids`, `buckets`. An update includes its current `running`
aggregate and any `finalized` aggregates, sorted by window start then category.
Finalized records carry reason `watermark`. A single frame may both finalize old
buckets and report a new running bucket.

EOF calls `finish()` once: all remaining buckets are returned with reason
`end_of_stream`, bucket state becomes empty, and the engine closes. Maximum event
time, watermark, counters and remembered IDs remain unchanged. Processing or
finishing again raises a controlled error. A fresh empty engine emits an empty
end frame with null event-time fields.

The CLI stops on the first malformed record, ID conflict, capacity failure or I/O
error with exit code 2. Controlled diagnostics give the line number and a static
message without event values. No end frame is emitted on these failures. Valid
prior stdout is retained, so downstream consumers must distinguish a complete
stream using its end frame and successful process exit. Broken stdout pipes are
handled as failure without claiming that buffered results reached a sink.

## Resource and durability limits

Window width is 1–3,600 seconds; lateness is 0–3,600 seconds. Configurable limits are
1–10,000 remembered IDs, 1–100 active window-category buckets and 1–10,000 processed
records. Defaults are respectively 60 seconds, 10 seconds, 1,000 IDs, 100 buckets
and 10,000 records. At most the active-bucket cap can be finalized in one frame;
IDs, category lengths, timestamp formats and numeric ranges bound its fields.
Logical state bounds are not an operating-system memory reservation or a throughput
benchmark. Looking for closable buckets scans and sorts at most the bucket cap.

Deduplication stores every distinct admitted ID, including late IDs, until the
engine is discarded. No automatic eviction occurs after window finalization.
This prevents duplicate replay within one finite stream but limits stream length;
capacity exhaustion fails explicitly. Restarting loses both IDs and active
aggregates. There is no persistence, checkpoint recovery, broker offset protocol,
distributed watermark coordination or exactly-once external side effect.

Only accepted event timestamps advance time; idle processing time has no effect.
Blocking stdin reads and stdout backpressure have no application timeout. The
interactive verification harness supplies response and child-exit deadlines, but
those are harness bounds rather than runtime service guarantees.

Bounded sliding windows and comparison against a batch reference are reserved for
the independent learner challenge and are **unimplemented**.

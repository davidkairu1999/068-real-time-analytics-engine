# Project 068 — Real-Time Analytics Engine

## Implementation scope

Built a finite event-time analytics engine that reads synthetic JSONL incrementally
and flushes a response for each input record. It assigns strict UTC timestamps to
epoch-aligned tumbling windows and computes count, sum, minimum, maximum and exact
rational averages per category. Accepted event times advance monotonic watermarks;
window closure and explicit EOF flushing produce finalized aggregates.

## Engineering decisions

Lateness is defined against the watermark before each event, with equality
accepted. ID checks precede lateness: identical normalized content is a duplicate,
while conflicting content fails. Late IDs remain remembered. Finite ID, active
bucket and total-record caps make exhaustion explicit, and a candidate event's
window closures are computed before its capacity check. Rejected events leave
engine state unchanged.

All timestamp and aggregate arithmetic avoids floating-point conversion. Reduced
fractions preserve exact averages, including negative and zero values. Strict
bounded UTF-8 JSON decoding rejects duplicate keys, invalid numbers and malformed
schemas. Responses expose counters, state sizes, current watermark and separate
running/finalized aggregates.

## Verification evidence

The captured [demonstration](demo.txt) runs the installed CLI in a separate Python
3.12.2 process on macOS. All 10 event responses are read while stdin remains open
and the child is alive. It verifies out-of-order acceptance, duplicate detection
before and after finalization, a late event and exact-watermark acceptance. Two
buckets finalize during the fifth input, before EOF; two remaining buckets flush
at EOF without advancing the watermark.

Observed counters are 10 processed records: 7 accepted, 2 duplicate and 1 late.
Four finalized buckets contain the 7 accepted events with total sum 26; the final
books bucket has count 3, sum 19 and average 19/3. A separate conflicting-ID session
exits 2 without a misleading end frame. Fixture bytes/mtime are preserved, and
owned children, pipes and temporary state are cleaned. Automated checks are
documented in [verification](verification.md); matching published CI belongs to
release evidence. CI success and benchmark results are not inferred from these
local results.

## Limits

This single-process in-memory implementation provides logical resource caps for
finite synthetic streams. It has no persistent checkpoint, restart recovery,
automatic ID eviction, external sink transaction or distributed delivery guarantee.
Waiting without input does not advance watermarks. The CLI has blocking I/O and no
idle timeout; previously emitted output is not rolled back if a later record
fails. Complete consumption requires an end frame and successful process exit.
The project makes no production throughput, OS memory-isolation or exactly-once
external-effect claim.

## Draft résumé evidence

Built an incremental event-time analytics engine with bounded JSONL input,
tumbling windows, monotonic watermarks, late-event admission, conflict-aware
deduplication and exact running/finalized aggregates, with interactive subprocess
verification of output before EOF. Use measured final verification evidence when
adapting this draft.

## Personal learning

Documentation review, personal code walkthrough and independent practice remain
**Pending**. The challenge to add bounded sliding-window aggregation and verify
its results against a batch reference is **reserved and unimplemented**.
Publication does not imply learning completion.

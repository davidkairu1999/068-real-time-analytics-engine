# Verification

## Actual authoring checks

The local Python 3.12.2/macOS authoring run passed **107 tests in 1.02 seconds**. Package coverage measured **164/170 statements (96.47%)** and **49/52 branches (94.23%)**, or **95.95% combined**. Ruff lint and formatting passed for all four test/helper files. These are measured authoring results; the release quality runner separately records complete package checks, dependency auditing, builds, clean installed-wheel verification and matching Linux CI evidence.

## Observable incremental output

The interactive test launches an actual `python -m windowlab` subprocess with binary pipes. It sends and flushes one event at a time, waits for a complete JSON response using a selector and a three-second read deadline, and asserts that stdin remains open and the child remains alive after each response. Six responses are observed before EOF: two updates, a duplicate, a watermark-advancing update, a late event and a duplicate of that late event.

The watermark-advancing response finalizes the earlier window before the stream ends. Only after observing all six responses does the test close stdin, read the explicit end frame and require exit `0`. The final counters are six records, three accepted events, two duplicates and one late event. The remaining aggregate finalizes at EOF without changing the watermark. Cleanup targets only the subprocess created by that test, with bounded wait/terminate/kill handling on failure. These checks establish actual incremental behavior rather than inferring it from source code or reading output only after process exit.

## Event time and aggregate correctness

Boundary tests place events at `00:00:59Z` and `00:01:00Z` in different 60-second windows. They require finalization when window end equals the watermark, acceptance when an event timestamp equals the pre-event watermark, and late classification for timestamps strictly below it. Out-of-order accepted events update aggregates without decreasing the maximum accepted event time or watermark. Exact duplicates remain duplicates after their original windows finalize; conflicting identifier reuse remains an error rather than becoming a late event.

Hand-calculated cases verify counts, sums, minima, maxima, category normalization, negative values, zeroes, a reduced negative fractional average and a sum larger than the per-event value bound. A seeded 92-arrival experiment independently classifies accepted, duplicate and late arrivals, groups accepted values by epoch-aligned 30-second window/category, and calculates exact reduced averages using integer arithmetic. Every finalized aggregate matches the independent batch result, every window/category is emitted as finalized once, and watermark frames are monotonic.

EOF tests require one end frame, deterministic aggregate ordering, all remaining buckets finalized with an end-of-stream reason, unchanged event-time watermark and zero active buckets. Repeated finish or processing after closure raises a controlled error without changing the closed state. Empty stdin produces one empty end frame.

## State bounds and atomic rejection

Tests exercise identifier, active bucket and total record caps separately. Late-event identifiers remain remembered, exact duplicates are allowed at identifier capacity, and duplicates still consume the total record budget. Watermark finalization frees bucket capacity before admitting a new bucket. A rejected bucket addition does not advance the watermark, consume an identifier or change counters, allowing a subsequently valid event to reuse that rejected identifier.

Complete `status()` snapshots before and after schema errors, conflicting duplicates and capacity failures must match. Mutating an input dictionary or returned frame cannot alter stored aggregates or counters. Deduplication identities are retained for the lifetime of this finite engine instance; no identity eviction or durable cross-process deduplication is claimed.

## Strict inputs and CLI exits

Validation tests reject unknown or missing fields, unsupported input types, boolean/nonnumeric/fractional event values, integer bounds violations, invalid identifiers/categories, invalid calendar dates, noncanonical UTC formats and timestamps outside years 2000–2099. Valid leap-day and supported year-edge cases are accepted. Configuration types and upper/lower bounds are tested explicitly.

JSON tests cover malformed input, duplicate keys, invalid UTF-8, unpaired surrogate fields, nonfinite values, fractional/exponent syntax and oversized integer text. Actual CLI tests accept a 4,096-byte JSON payload with LF, CRLF or EOF termination and reject an oversized line. A legal Unicode line separator inside a JSON string remains part of one record; the parser does not split it as a JSONL delimiter.

Malformed streams and conflicting duplicate IDs exit `2` with a bounded JSON error containing the input line number and no traceback. Previously emitted valid frames remain available; the CLI does not emit a misleading end frame after a fatal error. Empty and valid streams exit `0`. In-process CLI tests also verify option forwarding and configuration failure before input consumption.

## Demonstration and evidence boundaries

`scripts/demo.py` drives the installed package through real subprocess interaction; `docs/demo.txt` contains its captured synthetic transcript. Consult that transcript and final release evidence for observed outcomes rather than treating the existence of a script as verification. The implementation measures no performance improvement and requires no broker, containers, cloud account, network listener or credentials. Image scanning is not applicable; the release records Python dependency audit results separately.

This is a bounded in-memory, single-process event-time engine for a finite trusted synthetic stream. Event timestamps determine windows; local processing speed does not. Restarting creates fresh state. The watermark is derived from accepted events and configured lateness, not from an external guarantee that no earlier event can arrive. Sliding-window aggregation remains unimplemented. Documentation review, personal code walkthrough and independent practice remain **Pending**.

## Recorded authoring verification — 2026-12-03 (America/New_York)

The full quality runner passed: Ruff lint and format, pytest, dependency consistency, hash-locked dependency audit, source/wheel builds, and a clean installed-wheel demonstration.

- Tests: 107 collected, 0 failures, 0 errors, 0 skipped.
- Statements: 164/170 (96.47%).
- Branches: 49/52 (94.23%).
- Combined coverage: 95.95%.
- Dependency audit: 39 distributions, 0 known findings at audit time.
- Installed wheel: verified package import from isolated environment; real synthetic demo passed; temporary wheel environment removed.

Machine-readable measurements: [quality.json](quality.json). Actual captured demonstration: [demo.txt](demo.txt). This authoring evidence is distinct from Linux GitHub Actions; the batch release checkpoint records the matching published SHA and successful CI run. Dependency audit coverage does not constitute a complete native-library or container image security assessment. Personal documentation review, code walkthrough and independent practice remain pending.

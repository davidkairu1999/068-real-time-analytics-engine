# Learning guide — pending personal study

Documentation review, personal code walkthrough and an independently implemented change remain **Pending**. Implemented and tested behavior does not establish personal learning completion.

## Source-reading order

1. Read the event schema and command examples in `README.md`. Predict the count, sum, minimum, maximum and exact average for a small set of synthetic events.
2. Trace `validate_event`, timestamp conversion and `decode_event` in `windowlab/core.py`. Explain which fields participate in normalized event identity.
3. Follow `Engine.process` in order: closed-state check, validation, record cap, duplicate/conflict check, identifier cap, lateness classification and prospective aggregate admission.
4. Identify the pre-event watermark used for lateness and the prospective watermark used to finalize windows after accepting an event.
5. Trace integer window assignment, exact rational averages, active bucket limits and state publication. Explain why rejecting a record must leave every observable state field unchanged.
6. Follow `finish` and `status`, then read the bounded binary stdin loop and per-response flush in `windowlab/__main__.py`.
7. Inspect the actual interactive subprocess test, seeded independent batch reference and captured `docs/demo.txt`. Distinguish observing output before EOF from reading all output after a process exits.

## Prediction and debugging exercises

- With 60-second windows, assign events at `00:00:59Z` and `00:01:00Z`. Explain the half-open `[start, end)` interval and which window owns the boundary event.
- With a maximum accepted timestamp of `00:01:10Z` and ten seconds of allowed lateness, classify new events at `00:01:00Z` and `00:00:59Z`. Explain why equality with the watermark is accepted.
- Send a newer event followed by an out-of-order event still inside the allowed lateness. Predict the running aggregate and explain why the watermark does not retreat.
- Send an exact duplicate after its original window finalized. Predict duplicate versus late classification and explain why deduplication precedes lateness.
- Send a late event twice. Explain why the second arrival is a duplicate even though the first did not contribute to an aggregate.
- Fill the identifier limit, then send an exact duplicate and a new identifier. Explain the difference between identifier capacity and the total record limit.
- Fill the active bucket limit. Predict when advancing the watermark frees capacity before a new bucket is admitted, and when rejection must preserve the previous watermark and deduplication state.
- Calculate the average of `-1, 0, 0`. Explain the reduced numerator/denominator output and why no floating-point rounding is needed.
- Close stdin after several updates. Predict which windows finalize at EOF and explain why EOF does not set an artificial infinite watermark.
- Restart the program and resend an old identifier. Explain the limitation of in-memory, per-stream deduplication without claiming durable exactly-once processing.

## Interview questions

- How do event time and processing time differ, and which one defines these windows?
- What assumptions does a maximum-observed-event-time watermark encode?
- Why can an out-of-order event still be accepted, while a late event is excluded?
- What risks arise from evicting deduplication identities too early?
- Why distinguish an exact duplicate from conflicting reuse of an identifier?
- What makes an aggregate final, and what does end-of-stream finalization mean separately?
- Which state is bounded by identifiers, buckets and total records?
- What evidence proves that the CLI is incremental rather than a batch program reading stdin?
- Why compare finalized results with an independent accepted-arrival reference?

## Reserved independent learner challenge

**Unimplemented:** Add bounded sliding-window aggregation and verify its results against a batch reference. Define window width, slide, boundary membership, lateness and finalization precisely; account for one event contributing to multiple windows; preserve explicit state limits and incremental output. This implementation provides tumbling windows only. Personal learning remains pending until the user genuinely completes documentation review, code walkthrough and independent work.

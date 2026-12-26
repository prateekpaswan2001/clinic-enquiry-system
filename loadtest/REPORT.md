# Load test report, simulated local numbers

These are simulated local numbers on one machine with fake data.
They are not production traffic and not a real clinic pilot.

## Setup
- Server: Python standard library ThreadingHTTPServer on localhost
- Storage: SQLite in memory, WAL mode
- Events sent: 1000 signed webhook events, 20 client threads
- Duplicate replay: 200 of the same events sent again
- Mix: 20 percent sensitive messages needing human approval

## Results
- Enquiries created: 1000 of 1000
- Ingest throughput: 373.3 events per second
- Ingest wall time: 2.68 seconds
- HTTP latency p50: 27.65 ms
- HTTP latency p95: 62.57 ms
- First response latency p50: 1935.916 ms
- First response latency p95: 2598.613 ms
- First responses within 60 seconds: 100.0 percent
- Duplicates suppressed: 200 of 200 replayed events
- Duplicate replay wall time: 1.07 seconds
- Total enquiries after replay: 1000
- Pending human approval: 200
- Dead letter count: 0

## Honest reading
- SQLite with one writer lock is the bottleneck at higher concurrency.
  The scaling path is Postgres plus a real queue, see STUDY-NOTES.md.
- First response here is the safe auto template. Sensitive replies
  still wait for a human, by design, and are not counted as sent.
- First response latency is measured from the event timestamp in the
  payload, so it includes client side queueing in this load test.

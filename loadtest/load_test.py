#!/usr/bin/env python3
"""Simulated local load test. Fake data only, no real clinic traffic.

Starts the real HTTP server on localhost, sends signed webhook events
with a thread pool, then replays a slice of the same events to measure
duplicate suppression. Writes REPORT.md next to this file.
"""
import json
import sys
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.security import sign_body
from app.server import make_handler
from app.service import EnquiryService, percentile
from app.store import Store

SECRET = "loadtest-secret"
TOTAL = 1000
DUPLICATES = 200
WORKERS = 20


def build_payload(index):
    message = "What is the cost of treatment?" if index % 5 == 0 \
        else "Hello, I want to book a visit."
    return json.dumps({
        "event_id": "load-event-%d" % index,
        "idempotency_key": "load-key-%d" % index,
        "patient_name_fake": "Demo Patient %d" % index,
        "phone_fake": "+91-90000-00%03d" % (index % 1000),
        "message": message,
        "received_at": time.time(),
    }).encode("utf-8")


def post(base, raw):
    request = urllib.request.Request(
        base + "/webhook/whatsapp", data=raw, method="POST",
        headers={"Content-Type": "application/json",
                 "X-Signature": sign_body(SECRET, raw)})
    started = time.perf_counter()
    with urllib.request.urlopen(request, timeout=30) as resp:
        body = json.loads(resp.read())
        status = resp.status
    latency_ms = (time.perf_counter() - started) * 1000.0
    return status, body, latency_ms


def main():
    service = EnquiryService(store=Store(), webhook_secret=SECRET)
    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(service))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = "http://127.0.0.1:%d" % server.server_address[1]
    payloads = [build_payload(i) for i in range(TOTAL)]
    try:
        started = time.perf_counter()
        with ThreadPoolExecutor(max_workers=WORKERS) as pool:
            results = list(pool.map(lambda raw: post(base, raw), payloads))
        elapsed = time.perf_counter() - started
        created = sum(1 for status, _, _ in results if status == 201)
        latencies = [latency for _, _, latency in results]
        response_ms = [body["response_ms"] for _, body, _ in results
                       if body.get("response_ms") is not None]

        dup_started = time.perf_counter()
        with ThreadPoolExecutor(max_workers=WORKERS) as pool:
            dup_results = list(pool.map(
                lambda raw: post(base, raw), payloads[:DUPLICATES]))
        dup_elapsed = time.perf_counter() - dup_started
        suppressed = sum(1 for _, body, _ in dup_results if body.get("duplicate"))

        metrics = service.metrics()
        throughput = TOTAL / elapsed
        report = f"""# Load test report, simulated local numbers

These are simulated local numbers on one machine with fake data.
They are not production traffic and not a real clinic pilot.

## Setup
- Server: Python standard library ThreadingHTTPServer on localhost
- Storage: SQLite in memory, WAL mode
- Events sent: {TOTAL} signed webhook events, {WORKERS} client threads
- Duplicate replay: {DUPLICATES} of the same events sent again
- Mix: 20 percent sensitive messages needing human approval

## Results
- Enquiries created: {created} of {TOTAL}
- Ingest throughput: {throughput:.1f} events per second
- Ingest wall time: {elapsed:.2f} seconds
- HTTP latency p50: {percentile(latencies, 50):.2f} ms
- HTTP latency p95: {percentile(latencies, 95):.2f} ms
- First response latency p50: {percentile(response_ms, 50):.3f} ms
- First response latency p95: {percentile(response_ms, 95):.3f} ms
- First responses within 60 seconds: {metrics['first_response_ms']['within_60_seconds_pct']} percent
- Duplicates suppressed: {suppressed} of {DUPLICATES} replayed events
- Duplicate replay wall time: {dup_elapsed:.2f} seconds
- Total enquiries after replay: {metrics['total_enquiries']}
- Pending human approval: {metrics['pending_approval']}
- Dead letter count: {metrics['dead_letter_count']}

## Honest reading
- SQLite with one writer lock is the bottleneck at higher concurrency.
  The scaling path is Postgres plus a real queue, see STUDY-NOTES.md.
- First response here is the safe auto template. Sensitive replies
  still wait for a human, by design, and are not counted as sent.
- First response latency is measured from the event timestamp in the
  payload, so it includes client side queueing in this load test.
"""
        out = Path(__file__).resolve().parent / "REPORT.md"
        out.write_text(report, encoding="utf-8")
        print(report)
    finally:
        server.shutdown()


if __name__ == "__main__":
    main()

# 60-Second Clinic Enquiry System

Backend engineering project: a WhatsApp style clinic enquiry system
where every new enquiry gets a safe first response within 60 seconds,
sensitive replies wait for human approval, and nothing is lost when a
webhook retries or a downstream send fails.

Demo data is fake only. No real clinic, patient, or phone number is
used anywhere in this repo. Load numbers are simulated local numbers
and are labelled as such.

## What it does

1. Webhook receiver for WhatsApp style enquiry events, with HMAC
   SHA-256 signature verification over the raw request body.
2. Idempotency keys plus unique event ids, so provider retries never
   create duplicate enquiries. The guarantee sits in database unique
   indexes, not only in application checks.
3. Safe auto first response immediately on ingest, with response time
   recorded per enquiry.
4. Human approval state machine for sensitive replies: draft,
   pending_approval, approved, sent, rejected. Price, treatment,
   report, and similar topics are never auto sent.
5. Durable job queue in SQLite: follow up and reminder scheduling,
   send jobs for approved replies, retry with exponential backoff,
   dead letter queue after max attempts.
6. CRM style enquiry store with status tracking, append only audit
   log, structured JSON logging, and a metrics endpoint with first
   response p50, p95, and within 60 seconds percentage.

## Architecture

```text
WhatsApp provider
      |  signed webhook, retries possible
      v
POST /webhook/whatsapp
      |  verify HMAC, check idempotency key
      v
EnquiryService.ingest_webhook
      |-- insert enquiry (unique key, unique event id)
      |-- send safe auto first response, record response_ms
      |-- sensitive topic? create pending_approval draft
      |-- schedule follow_up and reminder jobs
      v
SQLite: clinics, enquiries, replies, jobs, audit_log
      ^
      |  worker polls due jobs
Queue worker: send_reply, follow_up, reminder
      |-- success: job done
      |-- failure: retry with backoff 2s, 4s, 8s
      |-- still failing: dead letter queue, visible at /dead-letter

Clinic staff: GET /enquiries, POST approve or reject, GET /metrics
```

## Sequence flow, one enquiry

```text
Provider -> API: POST webhook, event_id evt-1, signature header
API: verify signature, no existing key, insert enquiry
API: send auto first response template, response_ms recorded
API: message asks price, so sensitive draft created as pending_approval
API: follow_up job scheduled plus 24h, reminder job plus 48h
Provider -> API: same webhook retried after a network timeout
API: key already exists, duplicate suppressed, same enquiry_id returned
Staff -> API: POST /enquiries/1/approve
API: reply approved, send_reply job queued
Worker: picks job, marks reply sent, enquiry status reply_sent
```

## API

| Method | Path | Purpose |
| --- | --- | --- |
| GET | /health | Liveness check |
| POST | /webhook/whatsapp | Signed enquiry event ingest |
| GET | /enquiries | CRM style enquiry list |
| GET | /enquiries/{id} | Detail with replies, jobs, audit log |
| POST | /enquiries/{id}/approve | Approve pending sensitive reply |
| POST | /enquiries/{id}/reject | Reject pending sensitive reply |
| GET | /metrics | Response time and queue dashboard data |
| GET | /dead-letter | Jobs that failed after all retries |
| POST | /worker/run | Run due queue jobs once, demo trigger |
| POST | /seed | Insert fake demo data |

Webhook headers: `X-Signature: sha256=<hex hmac of raw body>` and
optional `Idempotency-Key`. Without the header, the payload
idempotency_key or event_id is used.

Example payload, fake data:

```json
{
  "event_id": "demo-event-1",
  "idempotency_key": "demo-key-1",
  "patient_name_fake": "Demo Patient One",
  "phone_fake": "+91-90000-00101",
  "message": "What is the cost of the treatment?"
}
```

## Run it

Python 3.11 or newer. No third party packages, standard library only.

```bash
python3 run.py
# in another terminal
curl -X POST localhost:8080/seed
curl localhost:8080/enquiries
curl localhost:8080/metrics
curl -X POST localhost:8080/worker/run
```

Environment: `PORT` default 8080, `WEBHOOK_SECRET` default
demo-secret-change-me, `CLINIC_DB` default clinic_demo.db.
Change the secret outside local demo use.

Docker:

```bash
docker build -t clinic-enquiry .
docker run -p 8080:8080 -e WEBHOOK_SECRET=change-me clinic-enquiry
```

## Tests and load test

```bash
python3 -m unittest discover -s tests -v
python3 loadtest/load_test.py
```

25 tests cover signature pass and fail, tampered body, duplicate
suppression, sensitive approval flow, reject never sends, invalid
state transitions, retry backoff, dead letter queue, reminder due
listing, metrics, seed idempotency, and a full HTTP flow.

Simulated local load results live in `loadtest/REPORT.md`. Across
recorded runs: 1000 of 1000 events created, about 330 to 375 events
per second ingest, HTTP p95 about 63 to 83 ms, 200 of 200 replayed
duplicates suppressed, 100 percent first responses within 60
seconds. Simulated local numbers, not production traffic.

## Privacy notes

- Fake demo data only in this repo: demo clinic names, demo patient
  names, clearly fake phone numbers in the 90000 range.
- A real deployment handles health related enquiries, so it needs
  staff authentication on approve and reject, encryption in transit,
  access control per clinic, data retention limits, and consent
  handling for messaging. None of that is claimed here.
- The audit log records who approved or rejected a reply and when,
  which is the minimum accountability a clinic needs.
- Sensitive content is never auto sent. A human approves it first.
  This is a safety rule, not a missing feature.

## Resume bullets, honest version

- Built a clinic enquiry backend in Python with HMAC verified
  webhooks and database enforced idempotency, so provider retries
  cannot create duplicate enquiries; verified 200 of 200 replayed
  duplicates suppressed in a simulated local load test.
- Implemented a human approval state machine for sensitive replies
  and a durable queue with exponential backoff retries and a dead
  letter queue for follow ups, reminders, and approved sends.
- Simulated local load test: 1000 signed events ingested at about
  330 to 375 events per second with 100 percent safe first responses within
  60 seconds, response time p50 and p95 exposed on a metrics
  endpoint. Simulated numbers, labelled as such.

## Scaling path

SQLite and a polling worker are right for one clinic demo. The
production path is Postgres for enquiries and audit log, Redis or a
managed queue for jobs, separate worker processes, and the rate
limiter gateway project in front of the webhook endpoint. Detail in
STUDY-NOTES.md.

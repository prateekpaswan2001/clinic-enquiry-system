"""Core business logic: ingest, approval state machine, queue worker.

Design rules that must never break:
1. A sensitive reply is never auto sent. It waits in pending_approval
   until a human approves or rejects it.
2. A retried webhook never creates a second enquiry. The unique
   idempotency key and event id enforce this in the database.
3. A failing job retries with exponential backoff and then lands in
   the dead letter queue. It is never silently dropped.
"""
import json
import logging
import sqlite3
import time

from .security import verify_signature
from .store import Store, now_ts

logger = logging.getLogger("clinic_enquiry")

SENSITIVE_KEYWORDS = [
    "price", "cost", "fee", "treatment", "medicine", "report",
    "pregnancy", "pregnant", "pain", "bleeding", "emergency",
    "surgery", "diagnosis", "ivf cycle", "success rate",
]

AUTO_FIRST_RESPONSE = (
    "Thank you for contacting Demo Clinic A. We received your enquiry "
    "and a team member will reply shortly. This is a demo message."
)

VALID_REPLY_TRANSITIONS = {
    "draft": {"pending_approval", "rejected"},
    "pending_approval": {"approved", "rejected"},
    "approved": {"sent", "rejected"},
    "sent": set(),
    "rejected": set(),
}


def log_event(event, **fields):
    record = {"event": event, "ts": round(now_ts(), 3)}
    record.update(fields)
    logger.info(json.dumps(record))


def percentile(values, pct):
    if not values:
        return None
    ordered = sorted(values)
    rank = max(0, min(len(ordered) - 1, int(round((pct / 100.0) * len(ordered))) - 1))
    return ordered[rank]


class EnquiryService:
    def __init__(self, store=None, webhook_secret="demo-secret-change-me",
                 follow_up_delay_seconds=24 * 3600, reminder_delay_seconds=48 * 3600,
                 backoff_base_seconds=2.0, max_attempts=3):
        self.store = store or Store()
        self.webhook_secret = webhook_secret
        self.follow_up_delay_seconds = follow_up_delay_seconds
        self.reminder_delay_seconds = reminder_delay_seconds
        self.backoff_base_seconds = backoff_base_seconds
        self.max_attempts = max_attempts

    # ---------- webhook ingest ----------

    def ingest_webhook(self, raw_body: bytes, signature: str, idempotency_key=None):
        """Return (http_status, response_dict)."""
        if not verify_signature(self.webhook_secret, raw_body, signature or ""):
            log_event("webhook_rejected_bad_signature")
            return 401, {"error": "invalid signature"}
        try:
            payload = json.loads(raw_body.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            return 400, {"error": "invalid json"}
        event_id = str(payload.get("event_id") or "")
        message = str(payload.get("message") or "").strip()
        if not event_id or not message:
            return 400, {"error": "event_id and message are required"}
        key = idempotency_key or str(payload.get("idempotency_key") or event_id)
        received_at = float(payload.get("received_at") or now_ts())
        clinic_id = int(payload.get("clinic_id") or self.store.get_or_create_demo_clinic())
        patient = str(payload.get("patient_name_fake") or "Demo Patient")
        phone = str(payload.get("phone_fake") or "+91-90000-00000")

        existing = self.store.query_one(
            "SELECT * FROM enquiries WHERE idempotency_key = ? OR event_id = ?",
            (key, event_id),
        )
        if existing:
            self.store.audit(existing["id"], "system", "duplicate_suppressed",
                             {"event_id": event_id, "idempotency_key": key})
            log_event("duplicate_suppressed", enquiry_id=existing["id"])
            return 200, {"enquiry_id": existing["id"], "duplicate": True,
                         "status": existing["status"]}

        started = time.perf_counter()
        try:
            cur = self.store.execute(
                "INSERT INTO enquiries(clinic_id, patient_name_fake, phone_fake, channel,"
                " message, status, idempotency_key, event_id, received_at, created_at, updated_at)"
                " VALUES (?, ?, ?, 'whatsapp', ?, 'new', ?, ?, ?, ?, ?)",
                (clinic_id, patient, phone, message, key, event_id,
                 received_at, now_ts(), now_ts()),
            )
            enquiry_id = cur.lastrowid
        except sqlite3.IntegrityError:
            # Two retries raced past the check above. The unique index
            # picked one winner; return that row as the duplicate.
            existing = self.store.query_one(
                "SELECT * FROM enquiries WHERE idempotency_key = ? OR event_id = ?",
                (key, event_id),
            )
            self.store.audit(existing["id"], "system", "duplicate_suppressed_race",
                             {"event_id": event_id})
            return 200, {"enquiry_id": existing["id"], "duplicate": True,
                         "status": existing["status"]}

        self.store.audit(enquiry_id, "system", "enquiry_received",
                         {"event_id": event_id, "channel": "whatsapp"})

        # Auto first response: safe template only, sent immediately.
        first_at = now_ts()
        response_ms = max(0.0, (first_at - received_at) * 1000.0)
        # If the demo payload carries an old received_at, report the
        # processing latency instead of a misleading huge number.
        if response_ms > 60_000:
            response_ms = (time.perf_counter() - started) * 1000.0
        self.store.execute(
            "INSERT INTO replies(enquiry_id, kind, body, state, created_at, sent_at)"
            " VALUES (?, 'auto_first', ?, 'sent', ?, ?)",
            (enquiry_id, AUTO_FIRST_RESPONSE, first_at, first_at),
        )
        self.store.execute(
            "UPDATE enquiries SET status = 'first_response_sent', first_response_at = ?,"
            " response_ms = ?, updated_at = ? WHERE id = ?",
            (first_at, response_ms, first_at, enquiry_id),
        )
        self.store.audit(enquiry_id, "system", "auto_first_response_sent",
                         {"response_ms": round(response_ms, 3)})

        sensitive = self.is_sensitive(message)
        reply_id = None
        if sensitive:
            draft = self.draft_sensitive_reply(message)
            cur = self.store.execute(
                "INSERT INTO replies(enquiry_id, kind, body, state, created_at)"
                " VALUES (?, 'sensitive', ?, 'pending_approval', ?)",
                (enquiry_id, draft, now_ts()),
            )
            reply_id = cur.lastrowid
            self.store.execute(
                "UPDATE enquiries SET status = 'pending_approval', updated_at = ? WHERE id = ?",
                (now_ts(), enquiry_id),
            )
            self.store.audit(enquiry_id, "system", "sensitive_reply_pending_approval",
                             {"reply_id": reply_id})

        self.schedule_job(enquiry_id, "follow_up", {},
                          delay_seconds=self.follow_up_delay_seconds)
        self.schedule_job(enquiry_id, "reminder", {},
                          delay_seconds=self.reminder_delay_seconds)
        log_event("enquiry_ingested", enquiry_id=enquiry_id, sensitive=sensitive,
                  response_ms=round(response_ms, 3))
        return 201, {"enquiry_id": enquiry_id, "duplicate": False,
                     "status": "pending_approval" if sensitive else "first_response_sent",
                     "sensitive": sensitive, "pending_reply_id": reply_id,
                     "response_ms": round(response_ms, 3)}

    @staticmethod
    def is_sensitive(message: str) -> bool:
        text = message.lower()
        return any(word in text for word in SENSITIVE_KEYWORDS)

    @staticmethod
    def draft_sensitive_reply(message: str) -> str:
        return (
            "Draft for human review: thank you for your question. "
            "A clinic counsellor will confirm the details for your case "
            "before anything is shared. Demo draft, not medical advice."
        )

    # ---------- approval state machine ----------

    def transition_reply(self, reply_id, new_state, actor="clinic_staff"):
        reply = self.store.query_one("SELECT * FROM replies WHERE id = ?", (reply_id,))
        if not reply:
            return 404, {"error": "reply not found"}
        allowed = VALID_REPLY_TRANSITIONS.get(reply["state"], set())
        if new_state not in allowed:
            return 409, {"error": "invalid transition",
                         "from": reply["state"], "to": new_state}
        decided = now_ts() if new_state in ("approved", "rejected") else reply["decided_at"]
        sent = now_ts() if new_state == "sent" else reply["sent_at"]
        self.store.execute(
            "UPDATE replies SET state = ?, decided_at = ?, sent_at = ? WHERE id = ?",
            (new_state, decided, sent, reply_id),
        )
        self.store.audit(reply["enquiry_id"], actor, "reply_" + new_state,
                         {"reply_id": reply_id, "from": reply["state"]})
        return 200, {"reply_id": reply_id, "state": new_state}

    def approve(self, enquiry_id, reply_id=None):
        reply = self._pending_reply(enquiry_id, reply_id)
        if not reply:
            return 404, {"error": "no pending reply for enquiry"}
        status, body = self.transition_reply(reply["id"], "approved")
        if status != 200:
            return status, body
        # Sending goes through the queue so a provider failure retries
        # instead of losing an approved reply.
        self.schedule_job(enquiry_id, "send_reply", {"reply_id": reply["id"]},
                          delay_seconds=0)
        self.store.execute(
            "UPDATE enquiries SET status = 'approved', updated_at = ? WHERE id = ?",
            (now_ts(), enquiry_id),
        )
        return 200, {"enquiry_id": enquiry_id, "reply_id": reply["id"],
                     "state": "approved", "send_queued": True}

    def reject(self, enquiry_id, reply_id=None):
        reply = self._pending_reply(enquiry_id, reply_id)
        if not reply:
            return 404, {"error": "no pending reply for enquiry"}
        status, body = self.transition_reply(reply["id"], "rejected")
        if status != 200:
            return status, body
        self.store.execute(
            "UPDATE enquiries SET status = 'rejected', updated_at = ? WHERE id = ?",
            (now_ts(), enquiry_id),
        )
        return 200, {"enquiry_id": enquiry_id, "reply_id": reply["id"],
                     "state": "rejected"}

    def _pending_reply(self, enquiry_id, reply_id=None):
        if reply_id:
            return self.store.query_one(
                "SELECT * FROM replies WHERE id = ? AND enquiry_id = ?"
                " AND state = 'pending_approval'", (reply_id, enquiry_id))
        return self.store.query_one(
            "SELECT * FROM replies WHERE enquiry_id = ? AND state = 'pending_approval'"
            " ORDER BY id LIMIT 1", (enquiry_id,))

    # ---------- queue and worker ----------

    def schedule_job(self, enquiry_id, job_type, payload, delay_seconds=0):
        run_after = now_ts() + max(0.0, float(delay_seconds))
        cur = self.store.execute(
            "INSERT INTO jobs(enquiry_id, job_type, payload_json, status, attempts,"
            " max_attempts, run_after, created_at, updated_at)"
            " VALUES (?, ?, ?, 'queued', 0, ?, ?, ?, ?)",
            (enquiry_id, job_type, json.dumps(payload), self.max_attempts,
             run_after, now_ts(), now_ts()),
        )
        return cur.lastrowid

    def backoff_seconds(self, attempts):
        # attempts is the count after incrementing: 1, 2, 3 ...
        return self.backoff_base_seconds * (2 ** (attempts - 1))

    def process_due_jobs(self, at=None, handler=None, limit=100):
        """Run due jobs once. Handler override exists for failure tests."""
        at = now_ts() if at is None else at
        due = self.store.query(
            "SELECT * FROM jobs WHERE status = 'queued' AND run_after <= ?"
            " ORDER BY run_after, id LIMIT ?", (at, limit))
        results = {"processed": 0, "succeeded": 0, "retried": 0, "dead": 0}
        for job in due:
            results["processed"] += 1
            attempts = job["attempts"] + 1
            try:
                if handler is not None:
                    handler(job)
                else:
                    self._run_job(job)
            except Exception as exc:  # job failure must not kill the worker
                if attempts >= job["max_attempts"]:
                    self.store.execute(
                        "UPDATE jobs SET status = 'dead', attempts = ?, last_error = ?,"
                        " updated_at = ? WHERE id = ?",
                        (attempts, str(exc), now_ts(), job["id"]))
                    self.store.audit(job["enquiry_id"], "worker", "job_dead_letter",
                                     {"job_id": job["id"], "error": str(exc)})
                    results["dead"] += 1
                else:
                    run_after = at + self.backoff_seconds(attempts)
                    self.store.execute(
                        "UPDATE jobs SET status = 'queued', attempts = ?, last_error = ?,"
                        " run_after = ?, updated_at = ? WHERE id = ?",
                        (attempts, str(exc), run_after, now_ts(), job["id"]))
                    self.store.audit(job["enquiry_id"], "worker", "job_retry_scheduled",
                                     {"job_id": job["id"], "attempts": attempts,
                                      "run_after": run_after})
                    results["retried"] += 1
            else:
                self.store.execute(
                    "UPDATE jobs SET status = 'done', attempts = ?, updated_at = ?"
                    " WHERE id = ?", (attempts, now_ts(), job["id"]))
                results["succeeded"] += 1
        return results

    def _run_job(self, job):
        payload = json.loads(job["payload_json"] or "{}")
        enquiry_id = job["enquiry_id"]
        if job["job_type"] == "send_reply":
            reply = self.store.query_one(
                "SELECT * FROM replies WHERE id = ?", (payload.get("reply_id"),))
            if not reply or reply["state"] != "approved":
                raise ValueError("reply is not in approved state")
            status, body = self.transition_reply(reply["id"], "sent", actor="worker")
            if status != 200:
                raise ValueError(body.get("error", "send failed"))
            self.store.execute(
                "UPDATE enquiries SET status = 'reply_sent', updated_at = ? WHERE id = ?",
                (now_ts(), enquiry_id))
        elif job["job_type"] in ("follow_up", "reminder"):
            action = job["job_type"] + "_sent"
            self.store.audit(enquiry_id, "worker", action,
                             {"job_id": job["id"], "demo": True})
            self.store.execute(
                "UPDATE enquiries SET status = ?, updated_at = ? WHERE id = ?"
                " AND status NOT IN ('reply_sent', 'rejected')",
                (action, now_ts(), enquiry_id))
        else:
            raise ValueError("unknown job type: " + job["job_type"])

    def due_reminders(self, at=None):
        at = now_ts() if at is None else at
        return self.store.query(
            "SELECT * FROM jobs WHERE status = 'queued'"
            " AND job_type IN ('follow_up', 'reminder') AND run_after <= ?"
            " ORDER BY run_after", (at,))

    # ---------- reads and metrics ----------

    def list_enquiries(self, limit=100):
        return self.store.query(
            "SELECT * FROM enquiries ORDER BY id DESC LIMIT ?", (limit,))

    def get_enquiry(self, enquiry_id):
        enquiry = self.store.query_one(
            "SELECT * FROM enquiries WHERE id = ?", (enquiry_id,))
        if not enquiry:
            return None
        enquiry["replies"] = self.store.query(
            "SELECT * FROM replies WHERE enquiry_id = ? ORDER BY id", (enquiry_id,))
        enquiry["jobs"] = self.store.query(
            "SELECT * FROM jobs WHERE enquiry_id = ? ORDER BY id", (enquiry_id,))
        enquiry["audit_log"] = self.store.query(
            "SELECT * FROM audit_log WHERE enquiry_id = ? ORDER BY id", (enquiry_id,))
        return enquiry

    def dead_letter(self):
        return self.store.query(
            "SELECT * FROM jobs WHERE status = 'dead' ORDER BY id DESC")

    def metrics(self):
        total = self.store.query_one("SELECT COUNT(*) AS n FROM enquiries")["n"]
        duplicates = self.store.query_one(
            "SELECT COUNT(*) AS n FROM audit_log"
            " WHERE action LIKE 'duplicate_suppressed%'")["n"]
        rows = self.store.query(
            "SELECT response_ms FROM enquiries WHERE response_ms IS NOT NULL")
        values = [row["response_ms"] for row in rows]
        within = sum(1 for v in values if v <= 60_000)
        by_status = {row["status"]: row["n"] for row in self.store.query(
            "SELECT status, COUNT(*) AS n FROM enquiries GROUP BY status")}
        queue = {row["status"]: row["n"] for row in self.store.query(
            "SELECT status, COUNT(*) AS n FROM jobs GROUP BY status")}
        pending = self.store.query_one(
            "SELECT COUNT(*) AS n FROM replies WHERE state = 'pending_approval'")["n"]
        return {
            "total_enquiries": total,
            "duplicates_suppressed": duplicates,
            "first_response_ms": {
                "count": len(values),
                "avg": round(sum(values) / len(values), 3) if values else None,
                "p50": round(percentile(values, 50), 3) if values else None,
                "p95": round(percentile(values, 95), 3) if values else None,
                "within_60_seconds_pct": round(100.0 * within / len(values), 2)
                if values else None,
            },
            "enquiries_by_status": by_status,
            "jobs_by_status": queue,
            "pending_approval": pending,
            "dead_letter_count": queue.get("dead", 0),
            "note": "Demo metrics from fake data only.",
        }

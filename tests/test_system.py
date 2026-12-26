import json
import sys
import threading
import time
import unittest
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.security import sign_body, verify_signature
from app.seed import seed
from app.server import make_handler
from app.service import EnquiryService
from app.store import Store

SECRET = "test-secret"


def make_service(**kwargs):
    kwargs.setdefault("follow_up_delay_seconds", 3600)
    kwargs.setdefault("reminder_delay_seconds", 7200)
    kwargs.setdefault("backoff_base_seconds", 2.0)
    return EnquiryService(store=Store(), webhook_secret=SECRET, **kwargs)


def payload_bytes(event_id="evt-1", message="Hello, I want to book a visit.",
                  key=None, received_at=None):
    payload = {
        "event_id": event_id,
        "idempotency_key": key or ("key-" + event_id),
        "patient_name_fake": "Demo Patient",
        "phone_fake": "+91-90000-00101",
        "message": message,
        "received_at": received_at if received_at is not None else time.time(),
    }
    return json.dumps(payload).encode("utf-8")


def ingest(service, raw):
    return service.ingest_webhook(raw, sign_body(SECRET, raw))


class SignatureTests(unittest.TestCase):
    def test_valid_signature_passes(self):
        raw = payload_bytes()
        self.assertTrue(verify_signature(SECRET, raw, sign_body(SECRET, raw)))

    def test_wrong_secret_fails(self):
        raw = payload_bytes()
        self.assertFalse(verify_signature(SECRET, raw, sign_body("other", raw)))

    def test_tampered_body_fails(self):
        raw = payload_bytes()
        signature = sign_body(SECRET, raw)
        self.assertFalse(verify_signature(SECRET, raw + b" ", signature))

    def test_bad_signature_webhook_returns_401(self):
        service = make_service()
        status, body = service.ingest_webhook(payload_bytes(), "sha256=deadbeef")
        self.assertEqual(status, 401)
        self.assertEqual(service.metrics()["total_enquiries"], 0)


class IngestTests(unittest.TestCase):
    def test_ingest_creates_enquiry_and_auto_response(self):
        service = make_service()
        status, body = ingest(service, payload_bytes())
        self.assertEqual(status, 201)
        detail = service.get_enquiry(body["enquiry_id"])
        self.assertEqual(detail["status"], "first_response_sent")
        self.assertIsNotNone(detail["first_response_at"])
        self.assertEqual(detail["replies"][0]["kind"], "auto_first")
        self.assertEqual(detail["replies"][0]["state"], "sent")

    def test_duplicate_webhook_suppressed(self):
        service = make_service()
        raw = payload_bytes()
        first_status, first = ingest(service, raw)
        second_status, second = ingest(service, raw)
        self.assertEqual(first_status, 201)
        self.assertEqual(second_status, 200)
        self.assertTrue(second["duplicate"])
        self.assertEqual(first["enquiry_id"], second["enquiry_id"])
        self.assertEqual(service.metrics()["total_enquiries"], 1)
        self.assertEqual(service.metrics()["duplicates_suppressed"], 1)

    def test_same_key_different_event_suppressed(self):
        service = make_service()
        ingest(service, payload_bytes(event_id="evt-a", key="same-key"))
        status, body = ingest(service, payload_bytes(event_id="evt-b", key="same-key"))
        self.assertEqual(status, 200)
        self.assertTrue(body["duplicate"])

    def test_missing_message_returns_400(self):
        service = make_service()
        raw = json.dumps({"event_id": "evt-x"}).encode("utf-8")
        status, _ = ingest(service, raw)
        self.assertEqual(status, 400)

    def test_sensitive_message_waits_for_approval(self):
        service = make_service()
        status, body = ingest(
            service, payload_bytes(message="What is the cost of treatment?"))
        self.assertEqual(status, 201)
        self.assertTrue(body["sensitive"])
        detail = service.get_enquiry(body["enquiry_id"])
        sensitive = [r for r in detail["replies"] if r["kind"] == "sensitive"]
        self.assertEqual(len(sensitive), 1)
        self.assertEqual(sensitive[0]["state"], "pending_approval")
        self.assertIsNone(sensitive[0]["sent_at"])

    def test_non_sensitive_has_no_pending_reply(self):
        service = make_service()
        _, body = ingest(service, payload_bytes(message="Clinic timings please"))
        self.assertFalse(body["sensitive"])
        self.assertEqual(service.metrics()["pending_approval"], 0)

    def test_follow_up_and_reminder_scheduled(self):
        service = make_service()
        _, body = ingest(service, payload_bytes())
        detail = service.get_enquiry(body["enquiry_id"])
        types = sorted(job["job_type"] for job in detail["jobs"])
        self.assertEqual(types, ["follow_up", "reminder"])

    def test_audit_log_records_flow(self):
        service = make_service()
        _, body = ingest(service, payload_bytes(message="cost please"))
        actions = [row["action"]
                   for row in service.get_enquiry(body["enquiry_id"])["audit_log"]]
        self.assertIn("enquiry_received", actions)
        self.assertIn("auto_first_response_sent", actions)
        self.assertIn("sensitive_reply_pending_approval", actions)


class ApprovalTests(unittest.TestCase):
    def sensitive_enquiry(self, service):
        _, body = ingest(service, payload_bytes(message="What is the price?"))
        return body["enquiry_id"]

    def test_approve_then_worker_sends(self):
        service = make_service()
        enquiry_id = self.sensitive_enquiry(service)
        status, body = service.approve(enquiry_id)
        self.assertEqual(status, 200)
        self.assertTrue(body["send_queued"])
        result = service.process_due_jobs()
        self.assertGreaterEqual(result["succeeded"], 1)
        detail = service.get_enquiry(enquiry_id)
        sensitive = [r for r in detail["replies"] if r["kind"] == "sensitive"][0]
        self.assertEqual(sensitive["state"], "sent")
        self.assertEqual(detail["status"], "reply_sent")

    def test_reject_never_sends(self):
        service = make_service()
        enquiry_id = self.sensitive_enquiry(service)
        status, _ = service.reject(enquiry_id)
        self.assertEqual(status, 200)
        service.process_due_jobs(at=time.time() + 100000)
        detail = service.get_enquiry(enquiry_id)
        sensitive = [r for r in detail["replies"] if r["kind"] == "sensitive"][0]
        self.assertEqual(sensitive["state"], "rejected")
        self.assertIsNone(sensitive["sent_at"])

    def test_invalid_transition_blocked(self):
        service = make_service()
        enquiry_id = self.sensitive_enquiry(service)
        service.reject(enquiry_id)
        reply = [r for r in service.get_enquiry(enquiry_id)["replies"]
                 if r["kind"] == "sensitive"][0]
        status, _ = service.transition_reply(reply["id"], "sent")
        self.assertEqual(status, 409)

    def test_approve_without_pending_returns_404(self):
        service = make_service()
        _, body = ingest(service, payload_bytes(message="hello"))
        status, _ = service.approve(body["enquiry_id"])
        self.assertEqual(status, 404)


class QueueTests(unittest.TestCase):
    def test_retry_backoff_then_success(self):
        service = make_service()
        _, body = ingest(service, payload_bytes())
        calls = {"n": 0}

        def flaky(job):
            if job["job_type"] == "follow_up":
                calls["n"] += 1
                if calls["n"] == 1:
                    raise RuntimeError("provider down")

        start = time.time() + 100000
        first = service.process_due_jobs(at=start, handler=flaky)
        self.assertEqual(first["retried"], 1)
        job = service.store.query_one(
            "SELECT * FROM jobs WHERE job_type = 'follow_up'")
        self.assertEqual(job["attempts"], 1)
        self.assertAlmostEqual(job["run_after"], start + 2.0, delta=0.01)
        second = service.process_due_jobs(at=start + 3, handler=flaky)
        self.assertGreaterEqual(second["succeeded"], 1)

    def test_dead_letter_after_max_attempts(self):
        service = make_service(max_attempts=3)
        ingest(service, payload_bytes())

        def always_fail(job):
            raise RuntimeError("still down")

        at = time.time() + 100000
        for step in range(3):
            service.process_due_jobs(at=at + step * 100, handler=always_fail)
        dead = service.dead_letter()
        self.assertEqual(len(dead), 2)
        self.assertTrue(all(job["attempts"] == 3 for job in dead))
        self.assertEqual(service.metrics()["dead_letter_count"], 2)

    def test_backoff_doubles(self):
        service = make_service()
        self.assertEqual(service.backoff_seconds(1), 2.0)
        self.assertEqual(service.backoff_seconds(2), 4.0)
        self.assertEqual(service.backoff_seconds(3), 8.0)

    def test_reminder_due_listing(self):
        service = make_service(follow_up_delay_seconds=10,
                               reminder_delay_seconds=20)
        ingest(service, payload_bytes())
        self.assertEqual(service.due_reminders(at=time.time()), [])
        due = service.due_reminders(at=time.time() + 30)
        self.assertEqual(len(due), 2)

    def test_worker_runs_follow_up(self):
        service = make_service(follow_up_delay_seconds=0,
                               reminder_delay_seconds=0)
        _, body = ingest(service, payload_bytes())
        result = service.process_due_jobs()
        self.assertEqual(result["succeeded"], 2)
        actions = [row["action"]
                   for row in service.get_enquiry(body["enquiry_id"])["audit_log"]]
        self.assertIn("follow_up_sent", actions)
        self.assertIn("reminder_sent", actions)


class MetricsAndSeedTests(unittest.TestCase):
    def test_metrics_shape(self):
        service = make_service()
        ingest(service, payload_bytes(event_id="m1", message="hello"))
        ingest(service, payload_bytes(event_id="m2", message="price?"))
        metrics = service.metrics()
        self.assertEqual(metrics["total_enquiries"], 2)
        self.assertEqual(metrics["pending_approval"], 1)
        self.assertIsNotNone(metrics["first_response_ms"]["p50"])
        self.assertEqual(metrics["first_response_ms"]["within_60_seconds_pct"], 100.0)

    def test_seed_fake_data_only(self):
        service = make_service()
        result = seed(service)
        self.assertEqual(len(result["clinics"]), 2)
        self.assertEqual(service.metrics()["total_enquiries"], 4)
        for enquiry in service.list_enquiries():
            self.assertTrue(enquiry["phone_fake"].startswith("+91-90000-"))
            self.assertIn("Demo", enquiry["patient_name_fake"])

    def test_seed_is_idempotent(self):
        service = make_service()
        seed(service)
        seed(service)
        self.assertEqual(service.metrics()["total_enquiries"], 4)


class HttpTests(unittest.TestCase):
    def test_http_flow(self):
        service = make_service()
        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(service))
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = "http://127.0.0.1:%d" % server.server_address[1]
        try:
            with urllib.request.urlopen(base + "/health", timeout=5) as resp:
                self.assertEqual(json.loads(resp.read())["status"], "ok")
            raw = payload_bytes(message="What is the cost?")
            request = urllib.request.Request(
                base + "/webhook/whatsapp", data=raw, method="POST",
                headers={"Content-Type": "application/json",
                         "X-Signature": sign_body(SECRET, raw)})
            with urllib.request.urlopen(request, timeout=5) as resp:
                body = json.loads(resp.read())
                self.assertEqual(resp.status, 201)
            enquiry_id = body["enquiry_id"]
            request = urllib.request.Request(
                base + "/enquiries/%d/approve" % enquiry_id,
                data=b"{}", method="POST",
                headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(request, timeout=5) as resp:
                self.assertEqual(json.loads(resp.read())["state"], "approved")
            request = urllib.request.Request(
                base + "/worker/run", data=b"{}", method="POST")
            with urllib.request.urlopen(request, timeout=5) as resp:
                self.assertGreaterEqual(json.loads(resp.read())["succeeded"], 1)
            with urllib.request.urlopen(base + "/metrics", timeout=5) as resp:
                self.assertEqual(json.loads(resp.read())["total_enquiries"], 1)
            with urllib.request.urlopen(base + "/dead-letter", timeout=5) as resp:
                self.assertEqual(json.loads(resp.read())["dead_letter"], [])
        finally:
            server.shutdown()


if __name__ == "__main__":
    unittest.main()

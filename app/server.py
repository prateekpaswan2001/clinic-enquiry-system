"""HTTP API on the Python standard library server.

Endpoints:
- GET  /health
- POST /webhook/whatsapp       signed WhatsApp style enquiry event
- GET  /enquiries              CRM style list
- GET  /enquiries/{id}         detail with replies, jobs, audit log
- POST /enquiries/{id}/approve approve pending sensitive reply
- POST /enquiries/{id}/reject  reject pending sensitive reply
- GET  /metrics                response time dashboard data
- GET  /dead-letter            failed jobs after all retries
- POST /worker/run             run due queue jobs once, demo trigger
- POST /seed                   insert fake demo data

Production note: approve and reject must sit behind staff auth.
This demo keeps them open on localhost so the flow is easy to study.
"""
import json
import logging
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

from .seed import seed
from .service import EnquiryService
from .store import Store


def make_service(db_path=None):
    secret = os.environ.get("WEBHOOK_SECRET", "demo-secret-change-me")
    store = Store(db_path or os.environ.get("CLINIC_DB", "clinic_demo.db"))
    return EnquiryService(store=store, webhook_secret=secret)


def make_handler(service):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            logging.getLogger("clinic_enquiry.http").info(
                json.dumps({"event": "http", "path": self.path,
                            "method": self.command}))

        def send_json(self, status, body):
            data = json.dumps(body).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def read_body(self):
            length = int(self.headers.get("Content-Length") or 0)
            return self.rfile.read(length) if length else b""

        def do_GET(self):
            path = urlparse(self.path).path.rstrip("/") or "/"
            if path == "/health":
                return self.send_json(200, {"status": "ok", "service": "clinic-enquiry"})
            if path == "/enquiries":
                return self.send_json(200, {"enquiries": service.list_enquiries()})
            if path.startswith("/enquiries/"):
                enquiry = service.get_enquiry(int(path.split("/")[-1]))
                if not enquiry:
                    return self.send_json(404, {"error": "enquiry not found"})
                return self.send_json(200, enquiry)
            if path == "/metrics":
                return self.send_json(200, service.metrics())
            if path == "/dead-letter":
                return self.send_json(200, {"dead_letter": service.dead_letter()})
            return self.send_json(404, {"error": "not found"})

        def do_POST(self):
            path = urlparse(self.path).path.rstrip("/") or "/"
            raw = self.read_body()
            if path == "/webhook/whatsapp":
                status, body = service.ingest_webhook(
                    raw,
                    self.headers.get("X-Signature", ""),
                    idempotency_key=self.headers.get("Idempotency-Key"),
                )
                return self.send_json(status, body)
            if path == "/seed":
                return self.send_json(200, seed(service))
            if path == "/worker/run":
                return self.send_json(200, service.process_due_jobs())
            parts = path.split("/")
            if len(parts) == 4 and parts[1] == "enquiries" and parts[3] in ("approve", "reject"):
                enquiry_id = int(parts[2])
                reply_id = None
                if raw:
                    try:
                        reply_id = json.loads(raw.decode("utf-8")).get("reply_id")
                    except ValueError:
                        return self.send_json(400, {"error": "invalid json"})
                if parts[3] == "approve":
                    status, body = service.approve(enquiry_id, reply_id)
                else:
                    status, body = service.reject(enquiry_id, reply_id)
                return self.send_json(status, body)
            return self.send_json(404, {"error": "not found"})

    return Handler


def main():
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    port = int(os.environ.get("PORT", "8080"))
    service = make_service()
    server = ThreadingHTTPServer(("0.0.0.0", port), make_handler(service))
    print("Clinic enquiry demo listening on port %d" % port)
    print("Fake data only. POST /seed to load demo enquiries.")
    server.serve_forever()


if __name__ == "__main__":
    main()

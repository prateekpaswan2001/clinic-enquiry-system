"""Fake demo seed data. No real clinic, patient, or phone number."""
import json
import time

from .security import sign_body

FAKE_CLINICS = [
    ("Demo Clinic A", "Demo City", "+91-90000-00001"),
    ("Demo Clinic B", "Sample Town", "+91-90000-00002"),
]

FAKE_ENQUIRIES = [
    ("Demo Patient One", "+91-90000-00101", "Hello, I want to book a first visit."),
    ("Demo Patient Two", "+91-90000-00102", "What is the cost of the treatment?"),
    ("Demo Patient Three", "+91-90000-00103", "Please share clinic timings."),
    ("Demo Patient Four", "+91-90000-00104", "I have a report, can a doctor review it?"),
]


def seed(service):
    clinic_ids = []
    for name, city, phone in FAKE_CLINICS:
        existing = service.store.query_one(
            "SELECT id FROM clinics WHERE name = ?", (name,))
        clinic_ids.append(existing["id"] if existing
                          else service.store.add_clinic(name, city, phone))
    created = []
    for index, (patient, phone, message) in enumerate(FAKE_ENQUIRIES):
        payload = {
            "event_id": "demo-event-%d" % (index + 1),
            "idempotency_key": "demo-key-%d" % (index + 1),
            "clinic_id": clinic_ids[index % len(clinic_ids)],
            "patient_name_fake": patient,
            "phone_fake": phone,
            "message": message,
            "received_at": time.time(),
        }
        raw = json.dumps(payload).encode("utf-8")
        signature = sign_body(service.webhook_secret, raw)
        status, body = service.ingest_webhook(raw, signature)
        created.append({"http_status": status, "body": body})
    return {"clinics": clinic_ids, "enquiries": created,
            "note": "Fake demo data only."}

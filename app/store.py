"""SQLite storage layer. Standard library only.

Schema notes:
- enquiries.idempotency_key and enquiries.event_id are UNIQUE. That is
  the database level guarantee behind idempotent webhook handling:
  even if two retries race, only one row can be inserted.
- jobs is a durable queue table. A job row survives process restart,
  unlike an in-memory queue. run_after plus attempts implement retry
  with exponential backoff. status dead is the dead letter queue.
- audit_log is append only. Every state change writes one row, so a
  clinic can answer who approved a reply and when.
"""
import json
import sqlite3
import threading
import time


def now_ts() -> float:
    return time.time()


SCHEMA = """
CREATE TABLE IF NOT EXISTS clinics (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    city TEXT NOT NULL,
    phone_fake TEXT NOT NULL,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS enquiries (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    clinic_id INTEGER NOT NULL REFERENCES clinics(id),
    patient_name_fake TEXT NOT NULL,
    phone_fake TEXT NOT NULL,
    channel TEXT NOT NULL DEFAULT 'whatsapp',
    message TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'new',
    idempotency_key TEXT NOT NULL UNIQUE,
    event_id TEXT NOT NULL UNIQUE,
    received_at REAL NOT NULL,
    first_response_at REAL,
    response_ms REAL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS replies (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    enquiry_id INTEGER NOT NULL REFERENCES enquiries(id),
    kind TEXT NOT NULL,
    body TEXT NOT NULL,
    state TEXT NOT NULL,
    created_at REAL NOT NULL,
    decided_at REAL,
    sent_at REAL
);
CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    enquiry_id INTEGER REFERENCES enquiries(id),
    job_type TEXT NOT NULL,
    payload_json TEXT NOT NULL DEFAULT '{}',
    status TEXT NOT NULL DEFAULT 'queued',
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    run_after REAL NOT NULL,
    last_error TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS audit_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    enquiry_id INTEGER,
    actor TEXT NOT NULL,
    action TEXT NOT NULL,
    detail_json TEXT NOT NULL DEFAULT '{}',
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jobs_due ON jobs(status, run_after);
CREATE INDEX IF NOT EXISTS idx_enquiries_status ON enquiries(status);
CREATE INDEX IF NOT EXISTS idx_replies_state ON replies(state);
CREATE INDEX IF NOT EXISTS idx_audit_enquiry ON audit_log(enquiry_id);
"""


class Store:
    def __init__(self, db_path: str = ":memory:"):
        self.db_path = db_path
        self.lock = threading.RLock()
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        with self.lock:
            self.conn.execute("PRAGMA journal_mode=WAL")
            self.conn.execute("PRAGMA foreign_keys=ON")
            self.conn.executescript(SCHEMA)
            self.conn.commit()

    def close(self):
        with self.lock:
            self.conn.close()

    def execute(self, sql, params=()):
        with self.lock:
            cur = self.conn.execute(sql, params)
            self.conn.commit()
            return cur

    def query(self, sql, params=()):
        with self.lock:
            return [dict(row) for row in self.conn.execute(sql, params).fetchall()]

    def query_one(self, sql, params=()):
        rows = self.query(sql, params)
        return rows[0] if rows else None

    def audit(self, enquiry_id, actor, action, detail=None):
        self.execute(
            "INSERT INTO audit_log(enquiry_id, actor, action, detail_json, created_at)"
            " VALUES (?, ?, ?, ?, ?)",
            (enquiry_id, actor, action, json.dumps(detail or {}), now_ts()),
        )

    def add_clinic(self, name, city, phone_fake):
        cur = self.execute(
            "INSERT INTO clinics(name, city, phone_fake, created_at) VALUES (?, ?, ?, ?)",
            (name, city, phone_fake, now_ts()),
        )
        return cur.lastrowid

    def get_or_create_demo_clinic(self):
        row = self.query_one("SELECT * FROM clinics ORDER BY id LIMIT 1")
        if row:
            return row["id"]
        return self.add_clinic("Demo Clinic A", "Demo City", "+91-90000-00001")

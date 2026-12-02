"""SQLite job store with an explicit state machine.

One row per *client* request ID (the caller's idempotency key). One row in
``attempts`` per model call made for it, so fallbacks are visible.

States::

    queued ──▶ submitting ──▶ submitted ──▶ running ──▶ succeeded
                   │              │            │
                   │              └────────────┴──────▶ failed | canceled
                   └──▶ (crash) stays "submitting": the submit may or may not
                        have reached fal; recovery must reconcile, not resubmit

The rule that prevents duplicate paid jobs: a job moves to ``submitting``
and that write is committed *before* the HTTP submit is sent. After a crash, a
job found in ``submitting`` is never submitted again blindly; the gateway
first asks fal whether a request with that input already exists.

All writes are single SQL statements guarded by the expected current state
(compare-and-set), so two workers cannot both advance the same job.
"""
from __future__ import annotations

import json
import sqlite3
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator

STATES = ("queued", "submitting", "submitted", "running", "succeeded", "failed", "canceled")
TERMINAL = {"succeeded", "failed", "canceled"}
ALLOWED = {
    "queued": {"submitting", "canceled", "failed"},
    "submitting": {"submitted", "failed", "queued", "canceled"},  # queued: reconciled as never sent
    "submitted": {"running", "succeeded", "failed", "canceled", "queued"},  # queued: fallback to next model
    "running": {"succeeded", "failed", "canceled", "queued"},
    "succeeded": set(), "failed": set(), "canceled": set(),
}

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    client_request_id TEXT PRIMARY KEY,
    state             TEXT NOT NULL,
    request_json      TEXT NOT NULL,   -- normalized request
    chain_json        TEXT NOT NULL,   -- ordered model chain
    chain_index       INTEGER NOT NULL DEFAULT 0,
    created_at        REAL NOT NULL,
    updated_at        REAL NOT NULL,
    result_json       TEXT,
    error             TEXT,
    error_kind        TEXT
);
CREATE TABLE IF NOT EXISTS attempts (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    client_request_id TEXT NOT NULL REFERENCES jobs(client_request_id),
    endpoint_id       TEXT NOT NULL,
    model_input_json  TEXT NOT NULL,
    state             TEXT NOT NULL,   -- submitting|submitted|running|succeeded|failed|canceled|abandoned
    fal_request_id    TEXT,
    status_url        TEXT,
    response_url      TEXT,
    cancel_url        TEXT,
    submit_started_at REAL,
    submitted_at      REAL,
    started_at        REAL,            -- first IN_PROGRESS seen
    completed_at      REAL,
    queue_s           REAL,
    run_s             REAL,
    inference_s       REAL,            -- metrics.inference_time reported by fal
    cost_usd          REAL,
    cost_basis        TEXT,
    outcome_reason    TEXT,            -- why it ended / why we moved on
    fal_queue_s       REAL,            -- started_at - sent_at from fal's request history
    fal_run_s         REAL,            -- ended_at - started_at from fal's request history
    UNIQUE (client_request_id, endpoint_id, id)
);
CREATE INDEX IF NOT EXISTS attempts_job ON attempts(client_request_id);
CREATE TABLE IF NOT EXISTS files (
    client_request_id TEXT NOT NULL,
    source_url        TEXT NOT NULL,
    local_path        TEXT NOT NULL,
    sha256            TEXT NOT NULL,
    bytes             INTEGER NOT NULL,
    content_type      TEXT,
    saved_at          REAL NOT NULL,
    PRIMARY KEY (client_request_id, source_url)
);
CREATE TABLE IF NOT EXISTS events (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    ts                REAL NOT NULL,
    client_request_id TEXT NOT NULL,
    kind              TEXT NOT NULL,
    detail_json       TEXT
);
"""


class TransitionError(RuntimeError):
    pass


@dataclass
class Job:
    client_request_id: str
    state: str
    request: dict
    chain: list[str]
    chain_index: int
    created_at: float
    updated_at: float
    result: dict | None
    error: str | None
    error_kind: str | None

    @property
    def endpoint_id(self) -> str | None:
        return self.chain[self.chain_index] if self.chain_index < len(self.chain) else None


class JobStore:
    def __init__(self, path: str | Path) -> None:
        self.path = str(path)
        if self.path != ":memory:":
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._db = sqlite3.connect(self.path, isolation_level=None, check_same_thread=False, timeout=30)
        self._db.row_factory = sqlite3.Row
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=FULL")  # a committed transition survives a crash
        self._db.executescript(SCHEMA)
        cols = {r["name"] for r in self._db.execute("PRAGMA table_info(attempts)")}
        for col in ("fal_queue_s", "fal_run_s"):  # migrate stores created before these columns
            if col not in cols:
                self._db.execute(f"ALTER TABLE attempts ADD COLUMN {col} REAL")
        self._lock = threading.Lock()

    def close(self) -> None:
        self._db.close()

    @contextmanager
    def _tx(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                yield self._db
                self._db.execute("COMMIT")
            except BaseException:
                self._db.execute("ROLLBACK")
                raise

    # ------------------------------------------------------------------ jobs
    def create(self, client_request_id: str, request: dict, chain: list[str]) -> tuple[Job, bool]:
        """Insert if new. Returns (job, created). A repeat with the same ID returns
        the existing job untouched, which is what makes retries free."""
        now = time.time()
        with self._tx() as db:
            cur = db.execute(
                "INSERT OR IGNORE INTO jobs (client_request_id, state, request_json, chain_json, created_at, updated_at)"
                " VALUES (?, 'queued', ?, ?, ?, ?)",
                (client_request_id, json.dumps(request, sort_keys=True), json.dumps(chain), now, now))
            created = cur.rowcount == 1
            if created:
                self._event(db, client_request_id, "created", {"chain": chain})
        return self.get(client_request_id), created  # type: ignore[return-value]

    def get(self, client_request_id: str) -> Job | None:
        row = self._db.execute("SELECT * FROM jobs WHERE client_request_id = ?", (client_request_id,)).fetchone()
        return self._job(row) if row else None

    def list(self, states: set[str] | None = None) -> list[Job]:
        rows = self._db.execute("SELECT * FROM jobs ORDER BY created_at").fetchall()
        jobs = [self._job(r) for r in rows]
        return [j for j in jobs if states is None or j.state in states]

    def transition(self, client_request_id: str, expect: str, to: str, **fields: Any) -> Job:
        if to not in ALLOWED[expect]:
            raise TransitionError(f"{expect} -> {to} is not allowed")
        sets = {"state": to, "updated_at": time.time()}
        for k in ("result", "error", "error_kind", "chain_index"):
            if k in fields:
                v = fields.pop(k)
                sets[f"{k}_json" if k == "result" else k] = json.dumps(v) if k == "result" else v
        if fields:
            raise TypeError(f"unknown fields {sorted(fields)}")
        cols = ", ".join(f"{k} = ?" for k in sets)
        with self._tx() as db:
            cur = db.execute(f"UPDATE jobs SET {cols} WHERE client_request_id = ? AND state = ?",
                             (*sets.values(), client_request_id, expect))
            if cur.rowcount != 1:
                actual = db.execute("SELECT state FROM jobs WHERE client_request_id = ?",
                                    (client_request_id,)).fetchone()
                raise TransitionError(f"{client_request_id}: expected {expect}, found "
                                      f"{actual['state'] if actual else 'missing'}")
            self._event(db, client_request_id, f"{expect}->{to}",
                        {k: v for k, v in sets.items() if k not in ("state", "updated_at")})
        return self.get(client_request_id)  # type: ignore[return-value]

    # ------------------------------------------------------------------ attempts
    def open_attempt(self, client_request_id: str, endpoint_id: str, model_input: dict) -> int:
        with self._tx() as db:
            cur = db.execute(
                "INSERT INTO attempts (client_request_id, endpoint_id, model_input_json, state, submit_started_at)"
                " VALUES (?, ?, ?, 'submitting', ?)",
                (client_request_id, endpoint_id, json.dumps(model_input, sort_keys=True), time.time()))
            return int(cur.lastrowid)

    def update_attempt(self, attempt_id: int, **fields: Any) -> None:
        if not fields:
            return
        cols = ", ".join(f"{k} = ?" for k in fields)
        with self._tx() as db:
            db.execute(f"UPDATE attempts SET {cols} WHERE id = ?", (*fields.values(), attempt_id))

    def attempts(self, client_request_id: str | None = None) -> list[dict]:
        if client_request_id:
            rows = self._db.execute("SELECT * FROM attempts WHERE client_request_id = ? ORDER BY id",
                                    (client_request_id,)).fetchall()
        else:
            rows = self._db.execute("SELECT * FROM attempts ORDER BY id").fetchall()
        return [dict(r) for r in rows]

    def current_attempt(self, client_request_id: str) -> dict | None:
        rows = self.attempts(client_request_id)
        return rows[-1] if rows else None

    # ------------------------------------------------------------------ files and events
    def record_file(self, client_request_id: str, source_url: str, local_path: str, sha256: str,
                    size: int, content_type: str | None) -> None:
        with self._tx() as db:
            db.execute("INSERT OR IGNORE INTO files VALUES (?, ?, ?, ?, ?, ?, ?)",
                       (client_request_id, source_url, local_path, sha256, size, content_type, time.time()))

    def files(self, client_request_id: str) -> list[dict]:
        return [dict(r) for r in self._db.execute(
            "SELECT * FROM files WHERE client_request_id = ? ORDER BY source_url", (client_request_id,))]

    def event(self, client_request_id: str, kind: str, detail: dict | None = None) -> None:
        with self._tx() as db:
            self._event(db, client_request_id, kind, detail)

    def events(self, client_request_id: str) -> list[dict]:
        return [dict(r) for r in self._db.execute(
            "SELECT * FROM events WHERE client_request_id = ? ORDER BY id", (client_request_id,))]

    @staticmethod
    def _event(db: sqlite3.Connection, crid: str, kind: str, detail: dict | None) -> None:
        db.execute("INSERT INTO events (ts, client_request_id, kind, detail_json) VALUES (?, ?, ?, ?)",
                   (time.time(), crid, kind, json.dumps(detail, default=str) if detail else None))

    @staticmethod
    def _job(row: sqlite3.Row) -> Job:
        return Job(row["client_request_id"], row["state"], json.loads(row["request_json"]),
                   json.loads(row["chain_json"]), row["chain_index"], row["created_at"], row["updated_at"],
                   json.loads(row["result_json"]) if row["result_json"] else None, row["error"], row["error_kind"])

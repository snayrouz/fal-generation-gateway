"""Budget guard for paid or slow external calls.

Every paid call asks the guard first with an estimate. The guard refuses when
``spent + reserved + estimate`` would exceed the cap, and appends each
reservation and settlement to a JSONL ledger so cumulative spend survives
restarts.

Cap: ``MAX_SPEND_USD`` from the environment, default 5.0.

Approval: a non-zero estimate is refused until the run has been approved,
either by passing ``approved=True`` (the CLI's ``--approve-spend`` flag) or
by setting ``SPEND_APPROVED=1``. Zero-cost calls (fakes, free endpoints)
always pass.
"""
from __future__ import annotations

import json
import logging
import os
import threading
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator

log = logging.getLogger(__name__)

DEFAULT_CAP_USD = 5.0


class BudgetExceeded(RuntimeError):
    pass


class SpendNotApproved(RuntimeError):
    pass


@dataclass
class Reservation:
    id: str
    label: str
    estimate: float


def cap_from_env() -> float:
    raw = os.environ.get("MAX_SPEND_USD", "").strip()
    if not raw:
        return DEFAULT_CAP_USD
    try:
        value = float(raw)
    except ValueError as exc:
        raise ValueError(f"MAX_SPEND_USD is not a number: {raw!r}") from exc
    if value < 0:
        raise ValueError("MAX_SPEND_USD must be non-negative")
    return value


class BudgetGuard:
    def __init__(self, cap_usd: float | None = None,
                 ledger_path: str | os.PathLike | None = None,
                 approved: bool | None = None) -> None:
        self.cap = cap_from_env() if cap_usd is None else float(cap_usd)
        self.ledger_path = Path(ledger_path) if ledger_path else None
        if approved is None:
            approved = os.environ.get("SPEND_APPROVED", "") == "1"
        self.approved = approved
        self.spent = 0.0
        self.reserved = 0.0
        self._open: dict[str, Reservation] = {}
        self._lock = threading.Lock()
        if self.ledger_path and self.ledger_path.exists():
            self.spent = self._load_spent()

    # -- ledger -------------------------------------------------------------
    def _load_spent(self) -> float:
        total = 0.0
        assert self.ledger_path is not None
        with open(self.ledger_path, encoding="utf-8") as fh:
            for line in fh:
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if rec.get("event") == "settle":
                    total += float(rec.get("actual_usd", 0.0))
        return total

    def _write(self, rec: dict) -> None:
        if not self.ledger_path:
            return
        self.ledger_path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.ledger_path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps({"ts": time.time(), **rec}) + "\n")

    # -- API ----------------------------------------------------------------
    @property
    def remaining(self) -> float:
        return max(0.0, self.cap - self.spent - self.reserved)

    def reserve(self, estimate_usd: float, label: str = "") -> Reservation:
        if estimate_usd < 0:
            raise ValueError("estimate must be non-negative")
        with self._lock:
            if estimate_usd > 0 and not self.approved:
                raise SpendNotApproved(
                    f"paid call '{label}' (est ${estimate_usd:.4f}) needs approval: "
                    "pass --approve-spend or set SPEND_APPROVED=1")
            if self.spent + self.reserved + estimate_usd > self.cap + 1e-12:
                raise BudgetExceeded(
                    f"'{label}' est ${estimate_usd:.4f} would exceed cap ${self.cap:.2f} "
                    f"(spent ${self.spent:.4f}, reserved ${self.reserved:.4f})")
            r = Reservation(uuid.uuid4().hex[:12], label, float(estimate_usd))
            self.reserved += r.estimate
            self._open[r.id] = r
            self._write({"event": "reserve", "id": r.id, "label": label,
                         "estimate_usd": r.estimate})
            return r

    def settle(self, reservation: Reservation, actual_usd: float | None = None) -> float:
        """Record the real cost (defaults to the estimate, the conservative choice)."""
        cost = reservation.estimate if actual_usd is None else float(actual_usd)
        with self._lock:
            if self._open.pop(reservation.id, None) is None:
                raise ValueError("reservation already settled")
            self.reserved -= reservation.estimate
            self.spent += cost
            self._write({"event": "settle", "id": reservation.id,
                         "label": reservation.label, "estimate_usd": reservation.estimate,
                         "actual_usd": cost, "cumulative_usd": self.spent})
        if cost > 0:
            log.info("spend +$%.4f (%s); cumulative $%.4f of $%.2f",
                     cost, reservation.label, self.spent, self.cap)
        return self.spent

    @contextmanager
    def guard(self, estimate_usd: float, label: str = "") -> Iterator[dict]:
        """Reserve, run the block, settle. Set ``ctx['actual_usd']`` inside to
        record the real cost; otherwise the estimate is charged, even on error,
        because a failed paid call may still have been billed."""
        r = self.reserve(estimate_usd, label)
        ctx: dict = {"actual_usd": None}
        try:
            yield ctx
        finally:
            self.settle(r, ctx["actual_usd"])

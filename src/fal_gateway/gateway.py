"""Durable generation gateway: idempotent jobs, polling with backoff, fallback
across a model chain, immediate persistence of outputs, and a cost ledger.

Exactly-once rule
-----------------
A paid submit happens only on the path ``queued -> submitting``, and the
``submitting`` state (with the exact model input) is committed *before* the
HTTP call. On restart:

- ``submitted`` / ``running``: resume polling the stored status URL.
- ``submitting``: the process died around the submit, so fal may or may not
  have the request. ``reconcile`` lists recent requests for that endpoint and
  matches the stored model input. Found: adopt that request ID. Not found
  after ``reconcile_checks`` attempts spaced out to allow for listing lag:
  treat as never sent and requeue. Only then can a second submit happen.
- ``queued``: submit normally.

Errors are labelled ``timeout`` (our own deadline), ``canceled``,
``fal_error:<error_type>`` (fal reported a failed run), ``http_<status>``,
``network`` or ``adapter_error``.
"""
from __future__ import annotations

import asyncio
import datetime as dt
import hashlib
import json
import os
import random
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from . import adapters
from .adapters import AdapterError, NormalizedRequest
from .client import FalClient, FalHTTPError
from .jobstore import TERMINAL, Job, JobStore

CRASH_HOOK_ENV = "FAL_GATEWAY_TEST_CRASH_AT"  # test-only: os._exit at a named point


def _crash_point(name: str) -> None:
    if os.environ.get(CRASH_HOOK_ENV) == name:
        os._exit(17)


@dataclass
class GatewayConfig:
    poll_initial_s: float = 0.25
    poll_max_s: float = 4.0
    poll_jitter: float = 0.2
    latency_budget_s: float = 120.0      # per attempt, submit to completion; exceeded -> fallback
    # fal only removes a request cleanly while it is IN_QUEUE; a running request
    # usually completes (and bills) after CANCELLATION_REQUESTED. By default the
    # budget therefore only triggers fallback while queued; once running, wait.
    cancel_running_on_budget: bool = False
    job_deadline_s: float = 600.0        # whole job across fallbacks
    max_transient_retries: int = 3       # per HTTP call
    reconcile_checks: int = 3
    reconcile_wait_s: float = 2.0
    files_dir: str = "results/files"
    price_overrides: dict[str, dict] = field(default_factory=dict)  # endpoint -> {unit_price, unit, source}


class JobFailed(RuntimeError):
    def __init__(self, kind: str, message: str, fallback_ok: bool = True) -> None:
        super().__init__(message)
        self.kind, self.fallback_ok = kind, fallback_ok


def _iso(t: float) -> str:
    return dt.datetime.fromtimestamp(t, dt.timezone.utc).isoformat().replace("+00:00", "Z")


class Gateway:
    def __init__(self, store: JobStore, client: FalClient, config: GatewayConfig | None = None,
                 webhook_inbox: dict[str, dict] | None = None, log: Callable[[str], None] = lambda m: None) -> None:
        self.store, self.client = store, client
        self.cfg = config or GatewayConfig()
        self.webhook_inbox = webhook_inbox  # request_id -> webhook payload, if a receiver is running
        self.log = log
        self._prices: dict[str, dict] = {}

    # ------------------------------------------------------------------ public API
    def submit(self, client_request_id: str, request: NormalizedRequest, chain: list[str]) -> tuple[Job, bool]:
        for e in chain:
            adapters.get(e)  # fail fast on unknown models, before any state exists
        return self.store.create(client_request_id, request.to_dict(), chain)

    async def run(self, client_request_id: str) -> Job:
        """Drive one job to a terminal state. Safe to call again after a crash."""
        job = self.store.get(client_request_id)
        if job is None:
            raise KeyError(client_request_id)
        deadline = job.created_at + self.cfg.job_deadline_s
        while job.state not in TERMINAL:
            if time.time() > deadline:
                job = await self._give_up(job, "timeout", f"job deadline {self.cfg.job_deadline_s:.0f}s exceeded")
                break
            try:
                if job.state == "queued":
                    await self._submit(job)
                elif job.state == "submitting":
                    await self._reconcile(job)
                elif job.state in ("submitted", "running"):
                    await self._follow(job, deadline)
            except FalHTTPError as exc:  # persistent HTTP failure while following: a labelled failure, not a crash
                job = self.store.get(client_request_id)  # type: ignore[assignment]
                kind = "network" if exc.status is None else f"http_{exc.status}"
                att = self.store.current_attempt(client_request_id)
                if att and att["state"] in ("submitted", "running"):
                    outcome = await self._cancel(att)
                    self.store.update_attempt(att["id"], state="failed", completed_at=time.time(),
                                              outcome_reason=f"{kind}; cancel={outcome}")
                await self._fallback_or_fail(job, JobFailed(kind, str(exc)))
            except JobFailed as exc:
                job = self.store.get(client_request_id)  # type: ignore[assignment]
                await self._fallback_or_fail(job, exc)
            job = self.store.get(client_request_id)  # type: ignore[assignment]
        return job

    async def recover_and_run(self, concurrency: int = 8) -> list[Job]:
        """Finish every non-terminal job in the store (startup path)."""
        pending = self.store.list({"queued", "submitting", "submitted", "running"})
        sem = asyncio.Semaphore(concurrency)

        async def one(j: Job) -> Job:
            async with sem:
                return await self.run(j.client_request_id)
        return list(await asyncio.gather(*(one(j) for j in pending)))

    # ------------------------------------------------------------------ submit
    async def _submit(self, job: Job) -> None:
        adapter = adapters.get(job.endpoint_id)  # type: ignore[arg-type]
        try:
            model_input, dropped = adapter.to_input(NormalizedRequest.from_dict(job.request))
        except AdapterError as exc:
            raise JobFailed("adapter_error", str(exc)) from exc
        attempt = self.store.open_attempt(job.client_request_id, adapter.endpoint_id, model_input)
        self.store.transition(job.client_request_id, "queued", "submitting")   # committed before paying
        if dropped:
            self.store.event(job.client_request_id, "fields_dropped", {"endpoint": adapter.endpoint_id, "fields": dropped})
        _crash_point("before_submit")
        try:
            sub = await self._retry(lambda: self.client.submit(adapter.endpoint_id, model_input))
        except FalHTTPError as exc:
            # A refused submit (4xx) never ran; a network error is ambiguous and is
            # left in "submitting" for reconciliation rather than resubmitted.
            if exc.status is not None and exc.status < 500 and exc.status != 429:
                self.store.update_attempt(attempt, state="failed", outcome_reason=f"http_{exc.status}",
                                          completed_at=time.time())
                raise JobFailed(f"http_{exc.status}", str(exc), fallback_ok=exc.status not in (401, 403)) from exc
            self.store.event(job.client_request_id, "submit_ambiguous", {"error": str(exc)[:300]})
            return
        _crash_point("after_submit")
        self.store.update_attempt(attempt, state="submitted", fal_request_id=sub.request_id,
                                  status_url=sub.status_url, response_url=sub.response_url,
                                  cancel_url=sub.cancel_url, submitted_at=time.time())
        self.store.transition(job.client_request_id, "submitting", "submitted")
        self.log(f"{job.client_request_id}: submitted to {adapter.endpoint_id} as {sub.request_id}")

    async def _reconcile(self, job: Job) -> None:
        att = self.store.current_attempt(job.client_request_id)
        if att is None or att["state"] != "submitting":
            self.store.transition(job.client_request_id, "submitting", "queued")
            return
        want = json.loads(att["model_input_json"])
        start = _iso((att["submit_started_at"] or time.time()) - 5)
        for i in range(self.cfg.reconcile_checks):
            items = await self._retry(lambda: self.client.requests_by_endpoint(att["endpoint_id"], start))
            match = [it for it in items if it.get("json_input") == want]
            if match:
                rid = sorted(match, key=lambda it: it.get("sent_at") or "")[0]["request_id"]
                app = "/".join(att["endpoint_id"].split("/")[:2])
                base = f"{self.client.queue_base}/{app}/requests/{rid}"
                self.store.update_attempt(att["id"], state="submitted", fal_request_id=rid,
                                          status_url=f"{base}/status", response_url=base,
                                          cancel_url=f"{base}/cancel", submitted_at=time.time(),
                                          outcome_reason="adopted_after_crash")
                self.store.transition(job.client_request_id, "submitting", "submitted")
                self.store.event(job.client_request_id, "reconciled_found", {"request_id": rid, "matches": len(match)})
                return
            if i + 1 < self.cfg.reconcile_checks:
                await asyncio.sleep(self.cfg.reconcile_wait_s)
        self.store.update_attempt(att["id"], state="abandoned", outcome_reason="reconciled_not_found",
                                  completed_at=time.time())
        self.store.transition(job.client_request_id, "submitting", "queued")
        self.store.event(job.client_request_id, "reconciled_not_found", {})

    # ------------------------------------------------------------------ follow
    async def _follow(self, job: Job, deadline: float) -> None:
        att = self.store.current_attempt(job.client_request_id)
        assert att is not None and att["status_url"]
        delay = self.cfg.poll_initial_s
        attempt_deadline = min(deadline, (att["submitted_at"] or time.time()) + self.cfg.latency_budget_s)
        while True:
            hook = (self.webhook_inbox or {}).get(att["fal_request_id"])
            st = {"status": "COMPLETED", "via": "webhook", **({"error": "webhook ERROR"} if hook["status"] != "OK" else {})} \
                if hook else await self._retry(lambda: self.client.status(att["status_url"]))
            status = st.get("status")
            now = time.time()
            if status == "IN_PROGRESS" and att["started_at"] is None:
                att["started_at"] = now
                self.store.update_attempt(att["id"], started_at=now, state="running",
                                          queue_s=now - (att["submitted_at"] or now))
                if job.state == "submitted":
                    job = self.store.transition(job.client_request_id, "submitted", "running")
            if status == "COMPLETED":
                await self._complete(job, att, st, hook)
                return
            running = status == "IN_PROGRESS" or att["started_at"] is not None
            if now > attempt_deadline and running and not self.cfg.cancel_running_on_budget and now <= deadline:
                if att.get("over_budget_noted") is None:
                    att["over_budget_noted"] = True
                    self.store.event(job.client_request_id, "over_budget_running",
                                     {"endpoint": att["endpoint_id"], "budget_s": self.cfg.latency_budget_s})
            elif now > attempt_deadline:
                outcome = await self._cancel(att)
                self.store.update_attempt(att["id"], state="canceled", completed_at=now,
                                          outcome_reason=f"latency_budget_exceeded; cancel={outcome}")
                raise JobFailed("timeout", f"{att['endpoint_id']} exceeded {self.cfg.latency_budget_s:.0f}s "
                                           f"(cancel: {outcome})")
            await asyncio.sleep(delay * (1 + random.uniform(-self.cfg.poll_jitter, self.cfg.poll_jitter)))
            delay = min(self.cfg.poll_max_s, delay * 1.6)

    async def _complete(self, job: Job, att: dict, st: dict, hook: dict | None) -> None:
        now = time.time()
        started = att["started_at"] or att["submitted_at"] or now
        timing = {"completed_at": now, "run_s": now - started,
                  "inference_s": (st.get("metrics") or {}).get("inference_time")}
        if att["started_at"] is None:
            timing["queue_s"] = None  # finished between polls; queue/run split unknown
        if st.get("error"):
            kind = f"fal_error:{st.get('error_type') or 'unknown'}"
            self.store.update_attempt(att["id"], state="failed", outcome_reason=kind, **timing)
            raise JobFailed(kind, str(st["error"])[:300], fallback_ok=st.get("error_type") != "request_cancelled")
        try:
            output = hook["payload"] if hook else await self._retry(lambda: self.client.result(att["response_url"]))
            adapter = adapters.get(att["endpoint_id"])
            result = adapter.from_output(output)
        except AdapterError as exc:
            self.store.update_attempt(att["id"], state="failed", outcome_reason="adapter_error", **timing)
            raise JobFailed("adapter_error", str(exc)) from exc
        except FalHTTPError as exc:
            self.store.update_attempt(att["id"], state="failed", outcome_reason=f"http_{exc.status}", **timing)
            raise JobFailed(f"http_{exc.status}", str(exc)) from exc
        await self._persist_files(job.client_request_id, result)   # before success: URLs can expire
        cost, basis = await self._cost(adapter, NormalizedRequest.from_dict(job.request), result)
        self.store.update_attempt(att["id"], state="succeeded", cost_usd=cost, cost_basis=basis,
                                  outcome_reason="ok", **timing)
        await self._fal_timing(att)
        _crash_point("before_success_commit")
        self.store.transition(job.client_request_id, job.state, "succeeded", result=result.to_dict())
        self.log(f"{job.client_request_id}: succeeded on {att['endpoint_id']}")

    async def _persist_files(self, crid: str, result) -> None:
        saved = {f["source_url"] for f in self.store.files(crid)}
        out = Path(self.cfg.files_dir) / crid
        for i, f in enumerate(result.files):
            if f.url in saved:
                continue
            data, ctype = await self._retry(lambda: self.client.download(f.url))
            ext = {"image/png": ".png", "image/jpeg": ".jpg", "image/webp": ".webp",
                   "video/mp4": ".mp4"}.get((ctype or f.content_type or "").split(";")[0], ".bin")
            out.mkdir(parents=True, exist_ok=True)
            path = out / f"{i}{ext}"
            tmp = path.with_suffix(path.suffix + ".part")
            tmp.write_bytes(data)
            os.replace(tmp, path)  # atomic: a crash never leaves a half file under the final name
            self.store.record_file(crid, f.url, str(path), hashlib.sha256(data).hexdigest(), len(data), ctype)

    async def _fal_timing(self, att: dict) -> None:
        """Queue and run time from fal's request history: correct even when this
        process was restarted mid-job. Best effort; client-side times remain."""
        try:
            items = await self.client.requests_by_endpoint(att["endpoint_id"], request_id=att["fal_request_id"],
                                                           payloads=False, limit=1)
        except FalHTTPError:
            return
        if not items:
            return
        it = items[0]
        ts = {k: dt.datetime.fromisoformat(it[k].replace("Z", "+00:00")).timestamp()
              for k in ("sent_at", "started_at", "ended_at") if it.get(k)}
        fields = {}
        if "sent_at" in ts and "started_at" in ts:
            fields["fal_queue_s"] = max(0.0, ts["started_at"] - ts["sent_at"])
        if "started_at" in ts and "ended_at" in ts:
            fields["fal_run_s"] = max(0.0, ts["ended_at"] - ts["started_at"])
        self.store.update_attempt(att["id"], **fields)

    async def backfill_timing(self, wait_s: float = 3.0, tries: int = 3) -> int:
        """fal's request history lags completion by a few seconds; fill in any
        succeeded attempt still missing fal-side timing. Returns how many remain."""
        for i in range(tries):
            missing = [a for a in self.store.attempts() if a["state"] == "succeeded" and a["fal_run_s"] is None]
            if not missing:
                return 0
            if i:
                await asyncio.sleep(wait_s)
            for a in missing:
                await self._fal_timing(a)
        return sum(1 for a in self.store.attempts() if a["state"] == "succeeded" and a["fal_run_s"] is None)

    async def settle_canceled(self) -> list[dict]:
        """A cancel acknowledged as CANCELLATION_REQUESTED may still complete and
        bill. Look up how each such attempt really ended and charge it in the
        ledger if it produced output. Returns the attempts it changed."""
        changed = []
        for a in self.store.attempts():
            if a["state"] != "canceled" or "CANCELLATION_REQUESTED" not in (a["outcome_reason"] or "") \
                    or (a["cost_basis"] or "").startswith("settled"):
                continue
            try:
                st = await self.client.status(a["status_url"])
            except FalHTTPError:
                continue
            if st.get("status") != "COMPLETED":
                continue  # still running; settle later
            if st.get("error"):
                self.store.update_attempt(a["id"], cost_usd=0.0, cost_basis=f"settled: ended with {st.get('error_type')}")
                continue
            try:
                result = adapters.get(a["endpoint_id"]).from_output(await self.client.result(a["response_url"]))
            except (FalHTTPError, AdapterError):
                continue
            job = self.store.get(a["client_request_id"])
            cost, basis = await self._cost(adapters.get(a["endpoint_id"]), NormalizedRequest.from_dict(job.request), result)
            self.store.update_attempt(a["id"], cost_usd=cost,
                                      cost_basis=f"settled: completed after cancel request, assumed billed; {basis}",
                                      outcome_reason=a["outcome_reason"] + "; completed anyway")
            await self._fal_timing(a)
            changed.append({**a, "cost_usd": cost})
        return changed

    # ------------------------------------------------------------------ cost
    async def _price(self, endpoint_id: str) -> dict:
        if endpoint_id in self.cfg.price_overrides:
            return self.cfg.price_overrides[endpoint_id]
        if endpoint_id not in self._prices:
            try:
                p = (await self.client.pricing([endpoint_id])).get(endpoint_id)
                self._prices[endpoint_id] = {**p, "source": "platform_api"} if p else {}
            except FalHTTPError:
                self._prices[endpoint_id] = {}
        return self._prices[endpoint_id]

    async def _cost(self, adapter, req: NormalizedRequest, result) -> tuple[float | None, str]:
        p = await self._price(adapter.endpoint_id)
        if not p:
            return None, "unknown: no price from platform API or config"
        units = adapter.billable_units(p.get("unit") or "", req, result)
        if units is None:
            return None, f"unknown: adapter cannot count price unit {p.get('unit')!r}"
        return p["unit_price"] * units, f"{units:g} {p.get('unit')} x ${p['unit_price']} ({p.get('source')})"

    # ------------------------------------------------------------------ failure paths
    async def _cancel(self, att: dict) -> str:
        if not att.get("cancel_url"):
            return "no_url"
        try:
            return await self.client.cancel(att["cancel_url"])
        except FalHTTPError as exc:
            return f"error:{exc.status}"

    async def _fallback_or_fail(self, job: Job, exc: JobFailed) -> None:
        nxt = job.chain_index + 1
        self.store.event(job.client_request_id, "attempt_failed",
                         {"endpoint": job.endpoint_id, "kind": exc.kind, "error": str(exc)[:300]})
        if exc.fallback_ok and nxt < len(job.chain) and job.state in ("submitting", "submitted", "running", "queued"):
            frm = job.state
            if frm == "queued":
                self.store.transition(job.client_request_id, "queued", "submitting")
                frm = "submitting"
            self.store.transition(job.client_request_id, frm, "queued", chain_index=nxt)
            self.store.event(job.client_request_id, "fallback",
                             {"from": job.endpoint_id, "to": job.chain[nxt], "reason": exc.kind})
            self.log(f"{job.client_request_id}: {exc.kind} on {job.endpoint_id}; falling back to {job.chain[nxt]}")
            return
        await self._give_up(job, exc.kind, str(exc))

    async def _give_up(self, job: Job, kind: str, message: str) -> Job:
        to = "canceled" if kind == "canceled" else "failed"
        if job.state in ("submitted", "running"):
            att = self.store.current_attempt(job.client_request_id)
            if att and att["state"] in ("submitted", "running"):
                outcome = await self._cancel(att)
                self.store.update_attempt(att["id"], state="canceled", completed_at=time.time(),
                                          outcome_reason=f"{kind}; cancel={outcome}")
        return self.store.transition(job.client_request_id, job.state, to, error=message[:500], error_kind=kind)

    async def _retry(self, fn):
        """Retry transient HTTP failures (network, 429, 5xx) with backoff."""
        delay = 0.5
        for i in range(self.cfg.max_transient_retries + 1):
            try:
                return await fn()
            except FalHTTPError as exc:
                if not exc.retryable or i == self.cfg.max_transient_retries:
                    raise
                await asyncio.sleep(delay * (1 + random.random() * 0.2))
                delay = min(8.0, delay * 2)

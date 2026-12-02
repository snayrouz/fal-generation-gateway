"""Fake fal queue + platform API for offline tests.

Mirrors the documented shapes (https://fal.ai/docs/model-endpoints/queue):

- ``POST /{owner}/{app}[/{path}]``  -> ``request_id``, ``status_url``,
  ``response_url``, ``cancel_url``, ``queue_position``. ``fal_webhook`` query
  parameter is recorded and called on completion.
- ``GET  /{owner}/{app}/requests/{id}/status`` -> ``IN_QUEUE`` (with
  ``queue_position``), ``IN_PROGRESS``, ``COMPLETED`` (with
  ``metrics.inference_time``, and ``error``/``error_type`` on failure).
  Status URLs that include the endpoint path return 405, as documented.
- ``GET  /{owner}/{app}/requests/{id}`` -> model output
- ``PUT  /{owner}/{app}/requests/{id}/cancel`` -> 200 OK / 202
  CANCELLATION_REQUESTED / 400 ALREADY_COMPLETED / 404 NOT_FOUND
- ``GET  /v1/models/pricing?endpoint_id=...`` and
  ``GET  /v1/models/requests/by-endpoint?endpoint_id=...&start=...``
- ``GET  /files/{name}`` -> bytes of a generated file

Per-endpoint behaviour (``EndpointBehavior``) sets queue time, run time,
failure and slow rates. ``submissions`` counts every accepted submit per
endpoint: that is what a real provider would bill for.
"""
from __future__ import annotations

import asyncio
import json
import random
import time
import uuid
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import parse_qs, urlsplit

from ._http import BaseServer, Request, head, send_json

PNG_1x1 = bytes.fromhex(
    "89504e470d0a1a0a0000000d4948445200000001000000010806000000"
    "1f15c4890000000d49444154789c6360f8cfc0f01f0005000201e2f0cba70000000049454e44ae426082")


@dataclass
class EndpointBehavior:
    queue_s: float = 0.05
    run_s: float = 0.1
    fail_rate: float = 0.0
    slow_rate: float = 0.0
    slow_factor: float = 20.0
    unit_price: float = 0.003
    unit: str = "image"
    error_type: str = "internal_error"
    cancel_stops_running: bool = False  # real fal: a running request usually completes after a cancel


@dataclass
class FakeRequest:
    id: str
    endpoint_id: str
    app: str
    input: dict
    submitted: float
    queue_s: float
    run_s: float
    will_fail: bool
    webhook: str | None = None
    canceled_at: float | None = None
    cancel_requested: bool = False

    def status(self, now: float) -> str:
        if self.canceled_at is not None:
            return "CANCELED"
        t = now - self.submitted
        if t < self.queue_s:
            return "IN_QUEUE"
        if t < self.queue_s + self.run_s:
            return "IN_PROGRESS"
        return "COMPLETED"


class FakeFal(BaseServer):
    def __init__(self, behaviors: dict[str, EndpointBehavior] | None = None, seed: int = 0,
                 host: str = "127.0.0.1", port: int = 0) -> None:
        super().__init__(host, port)
        self.behaviors = behaviors or {}
        self._rng = random.Random(seed)
        self.requests: dict[str, FakeRequest] = {}
        self.submissions: dict[str, int] = {}
        self.result_fetches: dict[str, int] = {}
        self.webhooks_sent: list[dict] = []

    def behavior(self, endpoint_id: str) -> EndpointBehavior:
        return self.behaviors.get(endpoint_id, EndpointBehavior())

    # ------------------------------------------------------------------ routing
    async def handle(self, req: Request, writer: asyncio.StreamWriter) -> None:
        parts = urlsplit(req.path)
        path = [p for p in parts.path.split("/") if p]
        q = parse_qs(parts.query)
        if path[:1] == ["redirect"] and req.method == "GET":  # CDN-style redirect to the real file
            writer.write(head(302, "text/plain", 0, {"Location": "/files/" + "/".join(path[1:])}))
            await writer.drain()
            return
        if path[:1] == ["files"] and req.method == "GET":
            writer.write(head(200, "image/png", len(PNG_1x1)) + PNG_1x1)
            await writer.drain()
            return
        if path[:2] == ["v1", "models"]:
            return await self._platform(req, writer, path[2:], q)
        if len(path) >= 4 and path[2] == "requests":
            return await self._request_route(req, writer, path)
        if len(path) >= 4 and "requests" in path[3:]:
            await send_json(writer, 405, {"detail": "use the owner/app status URL"})
            return
        if req.method == "POST" and len(path) >= 2:
            return await self._submit(req, writer, "/".join(path), "/".join(path[:2]), q)
        await send_json(writer, 404, {"detail": "not found"})

    async def _submit(self, req: Request, writer, endpoint_id: str, app: str, q: dict) -> None:
        if not req.headers.get("authorization", "").startswith("Key "):
            await send_json(writer, 401, {"detail": "missing Key auth"})
            return
        b = self.behavior(endpoint_id)
        slow = self._rng.random() < b.slow_rate
        r = FakeRequest(str(uuid.uuid4()), endpoint_id, app, req.json() or {}, time.time(), b.queue_s,
                        b.run_s * (b.slow_factor if slow else 1), self._rng.random() < b.fail_rate,
                        (q.get("fal_webhook") or [None])[0])
        self.requests[r.id] = r
        self.submissions[endpoint_id] = self.submissions.get(endpoint_id, 0) + 1
        base = f"{self.url}/{app}/requests/{r.id}"
        if r.webhook:
            asyncio.get_running_loop().create_task(self._deliver_webhook(r))
        await send_json(writer, 200, {"request_id": r.id, "status_url": f"{base}/status",
                                      "response_url": base, "cancel_url": f"{base}/cancel",
                                      "queue_position": sum(1 for x in self.requests.values()
                                                            if x.status(time.time()) == "IN_QUEUE") - 1})

    async def _request_route(self, req: Request, writer, path: list[str]) -> None:
        rid = path[3]
        r = self.requests.get(rid)
        if r is None or "/".join(path[:2]) != r.app:
            await send_json(writer, 404, {"status": "NOT_FOUND"} if path[-1] == "cancel" else {"detail": "not found"})
            return
        now = time.time()
        st = r.status(now)
        action = path[4] if len(path) > 4 else ""
        if req.method == "GET" and action == "status":
            body: dict[str, Any] = {"status": "COMPLETED" if st == "CANCELED" else st, "request_id": rid}
            if st == "IN_QUEUE":
                body["queue_position"] = 0
            if st == "IN_PROGRESS":
                body["logs"] = []
            if st in ("COMPLETED", "CANCELED"):
                body["logs"] = []
                body["metrics"] = {"inference_time": r.run_s}
                if st == "CANCELED":
                    body.update(error="Request was cancelled", error_type="request_cancelled")
                elif r.will_fail:
                    body.update(error="injected failure", error_type=self.behavior(r.endpoint_id).error_type)
            await send_json(writer, 200 if body["status"] == "COMPLETED" else 202, body)  # as fal does
        elif req.method == "GET" and action == "":
            self.result_fetches[rid] = self.result_fetches.get(rid, 0) + 1
            if st != "COMPLETED":
                await send_json(writer, 400, {"detail": f"request is {st}"})
            elif r.will_fail:
                await send_json(writer, 500, {"detail": "injected failure"})
            else:
                await send_json(writer, 200, self._output(r))
        elif req.method == "PUT" and action == "cancel":
            if st == "IN_QUEUE":
                r.canceled_at = now
                await send_json(writer, 200, {"status": "OK"})
            elif st == "IN_PROGRESS":
                r.cancel_requested = True
                if self.behavior(r.endpoint_id).cancel_stops_running:
                    r.canceled_at = now
                await send_json(writer, 202, {"status": "CANCELLATION_REQUESTED"})
            else:
                await send_json(writer, 400, {"status": "ALREADY_COMPLETED"})
        else:
            await send_json(writer, 405, {"detail": "method not allowed"})

    def _output(self, r: FakeRequest) -> dict:
        size = r.input.get("image_size")
        w, h = (size["width"], size["height"]) if isinstance(size, dict) else (1024, 1024)
        return {"images": [{"url": f"{self.url}/files/{r.id}.png", "width": w, "height": h,
                            "content_type": "image/png"}],
                "seed": r.input.get("seed", 42), "timings": {"inference": r.run_s},
                "has_nsfw_concepts": [False], "prompt": r.input.get("prompt", "")}

    async def _platform(self, req: Request, writer, path: list[str], q: dict) -> None:
        ids = [x for v in q.get("endpoint_id", []) for x in v.split(",")]
        if path == ["pricing"]:
            await send_json(writer, 200, {"prices": [{"endpoint_id": e, "unit_price": self.behavior(e).unit_price,
                                                      "unit": self.behavior(e).unit, "currency": "USD"} for e in ids],
                                          "next_cursor": None, "has_more": False})
        elif path == ["requests", "by-endpoint"]:
            start = q.get("start", [None])[0]
            rid = q.get("request_id", [None])[0]
            t0 = _parse_ts(start) if start else time.time() - (90 * 86400 if rid else 86400)
            items = [{"request_id": r.id, "endpoint_id": r.endpoint_id,
                      "sent_at": _iso(r.submitted), "started_at": _iso(r.submitted + r.queue_s),
                      "ended_at": _iso(r.submitted + r.queue_s + r.run_s), "status_code": 200,
                      "duration": r.run_s, "json_input": r.input}
                     for r in self.requests.values()
                     if r.endpoint_id in ids and r.submitted >= t0 and (rid is None or r.id == rid)]
            await send_json(writer, 200, {"items": items, "next_cursor": None, "has_more": False})
        else:
            await send_json(writer, 404, {"error": {"type": "not_found", "message": "unknown"}})

    async def _deliver_webhook(self, r: FakeRequest) -> None:
        from fal_gateway.common.http_stream import request as http
        await asyncio.sleep(r.queue_s + r.run_s + 0.01)
        ok = not r.will_fail and r.canceled_at is None
        payload = {"request_id": r.id, "gateway_request_id": r.id, "status": "OK" if ok else "ERROR",
                   "payload": self._output(r) if ok else {"detail": "injected failure"}}
        try:
            async with http("POST", r.webhook, json_body=payload) as resp:
                await resp.read()
            self.webhooks_sent.append(payload)
        except Exception:
            pass


def _iso(t: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(t)) + f".{int((t % 1) * 1e6):06d}Z"


def _parse_ts(s: str) -> float:
    import datetime as dt
    return dt.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def main() -> None:
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8003)
    ap.add_argument("--config", default=None, help="JSON {endpoint_id: EndpointBehavior fields}")
    a = ap.parse_args()
    behaviors = {k: EndpointBehavior(**v) for k, v in json.loads(open(a.config).read()).items()} if a.config else {}

    async def run() -> None:
        srv = await FakeFal(behaviors, port=a.port).start()
        print(f"fake fal on {srv.url}", flush=True)
        await asyncio.Event().wait()

    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()

"""Thin async client for fal's queue and platform REST APIs.

Endpoints and headers are those documented at
https://fal.ai/docs/model-endpoints/queue and
https://fal.ai/docs/platform-apis/v1/models/pricing. Auth is
``Authorization: Key $FAL_KEY``. Status, result and cancel calls use the URLs
returned by submit, as the docs recommend.
"""
from __future__ import annotations

import json
import os
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote, urlencode

from .common.http_stream import request

QUEUE_BASE = os.environ.get("FAL_QUEUE_BASE", "https://queue.fal.run")
API_BASE = os.environ.get("FAL_API_BASE", "https://api.fal.ai")


class FalHTTPError(RuntimeError):
    def __init__(self, status: int | None, body: str, url: str) -> None:
        super().__init__(f"HTTP {status} from {url.split('?')[0]}: {body[:300]}")
        self.status, self.body = status, body

    @property
    def retryable(self) -> bool:
        return self.status is None or self.status == 429 or self.status >= 500


@dataclass
class Submitted:
    request_id: str
    status_url: str
    response_url: str
    cancel_url: str
    queue_position: int | None


class FalClient:
    def __init__(self, key: str | None = None, queue_base: str = QUEUE_BASE, api_base: str = API_BASE,
                 timeout_s: float = 60.0) -> None:
        self._key = key if key is not None else os.environ.get("FAL_KEY", "")
        if not self._key:
            raise RuntimeError("FalClient needs $FAL_KEY")
        self.queue_base, self.api_base, self.timeout_s = queue_base.rstrip("/"), api_base.rstrip("/"), timeout_s

    def _headers(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        return {"Authorization": f"Key {self._key}", "Accept": "application/json", **(extra or {})}

    async def _call(self, method: str, url: str, body: Any = None, ok: tuple[int, ...] = (200,),
                    headers: dict[str, str] | None = None) -> tuple[int, Any]:
        try:
            async with request(method, url, headers=self._headers(headers), json_body=body,
                               read_timeout=self.timeout_s) as r:
                raw = await r.read()
                status = r.status
        except Exception as exc:  # network error: no status, retryable
            raise FalHTTPError(None, f"{type(exc).__name__}: {exc}", url) from exc
        try:
            data = json.loads(raw) if raw else None
        except json.JSONDecodeError:
            data = raw.decode("utf-8", "replace")
        if status not in ok:
            raise FalHTTPError(status, data if isinstance(data, str) else json.dumps(data), url)
        return status, data

    async def submit(self, endpoint_id: str, model_input: dict, webhook_url: str | None = None,
                     headers: dict[str, str] | None = None) -> Submitted:
        url = f"{self.queue_base}/{endpoint_id}"
        if webhook_url:
            url += "?" + urlencode({"fal_webhook": webhook_url})
        _, d = await self._call("POST", url, model_input, headers=headers)
        return Submitted(d["request_id"], d["status_url"], d["response_url"], d["cancel_url"],
                         d.get("queue_position"))

    async def status(self, status_url: str) -> dict:
        # fal answers 202 while the request is queued or running, 200 once completed (observed 2026-12-02)
        return (await self._call("GET", status_url, ok=(200, 202)))[1]

    async def result(self, response_url: str) -> dict:
        return (await self._call("GET", response_url))[1]

    async def cancel(self, cancel_url: str) -> str:
        """Returns OK, CANCELLATION_REQUESTED, ALREADY_COMPLETED or NOT_FOUND."""
        status, d = await self._call("PUT", cancel_url, ok=(200, 202, 400, 404))
        return (d or {}).get("status", str(status)) if isinstance(d, dict) else str(status)

    async def pricing(self, endpoint_ids: list[str]) -> dict[str, dict]:
        q = "&".join(f"endpoint_id={quote(e, safe='/')}" for e in endpoint_ids)
        _, d = await self._call("GET", f"{self.api_base}/v1/models/pricing?{q}")
        return {p["endpoint_id"]: p for p in d.get("prices", [])}

    async def requests_by_endpoint(self, endpoint_id: str, start_iso: str | None = None, limit: int = 100,
                                   request_id: str | None = None, payloads: bool = True) -> list[dict]:
        params: dict[str, Any] = {"endpoint_id": endpoint_id, "limit": limit}
        if start_iso:
            params["start"] = start_iso
        if request_id:
            params["request_id"] = request_id
        if payloads:
            params["expand"] = "payloads"
        q = urlencode(params)
        _, d = await self._call("GET", f"{self.api_base}/v1/models/requests/by-endpoint?{q}")
        return d.get("items", [])

    async def download(self, url: str) -> tuple[bytes, str | None]:
        """Fetch a generated file. No auth header: output URLs are public, and
        a key must never be sent to a third-party host."""
        from urllib.parse import urljoin
        try:
            for _ in range(4):  # follow up to 3 redirects
                async with request("GET", url, read_timeout=self.timeout_s) as r:
                    data = await r.read()
                    if r.status in (301, 302, 303, 307, 308) and r.headers.get("location"):
                        url = urljoin(url, r.headers["location"])
                        continue
                    if r.status != 200:
                        raise FalHTTPError(r.status, data[:200].decode("utf-8", "replace"), url)
                    return data, r.headers.get("content-type")
            raise FalHTTPError(None, "too many redirects", url)
        except FalHTTPError:
            raise
        except Exception as exc:
            raise FalHTTPError(None, f"{type(exc).__name__}: {exc}", url) from exc

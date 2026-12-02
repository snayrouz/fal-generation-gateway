"""LTX-Video text-to-video on fal (``fal-ai/ltx-video``).

Fields per https://fal.ai/models/fal-ai/ltx-video/api: input ``prompt``,
``negative_prompt``, ``seed``, ``num_inference_steps``, ``guidance_scale``;
output ``video`` (``url``, ``content_type``, ``file_name``, ``file_size``) and
``seed``. The endpoint takes no size or duration, so the normalized ``size``
and ``duration_s`` are reported as dropped.
"""
from __future__ import annotations

from typing import Any

from .base import Adapter, AdapterError, MediaFile, NormalizedRequest, NormalizedResult


class LtxVideo(Adapter):
    endpoint_id = "fal-ai/ltx-video"
    kind = "video"

    def to_input(self, req: NormalizedRequest) -> tuple[dict[str, Any], list[str]]:
        if req.kind != "video":
            raise AdapterError(f"{self.endpoint_id} only makes video")
        body: dict[str, Any] = {"prompt": req.prompt}
        if req.seed is not None:
            body["seed"] = req.seed
        dropped = ["size"] + (["duration_s"] if req.duration_s is not None else [])
        return body, dropped

    def from_output(self, output: dict[str, Any]) -> NormalizedResult:
        v = output.get("video")
        if not isinstance(v, dict) or not v.get("url"):
            raise AdapterError(f"{self.endpoint_id}: output has no video url")
        ctype = v.get("content_type")
        if not ctype or not ctype.startswith("video/"):
            ctype = "video/mp4"  # the documented example shows an image type; trust the extension we save
        return NormalizedResult(self.endpoint_id, [MediaFile(v["url"], ctype)], output.get("seed"),
                                {"file_size": v.get("file_size")})

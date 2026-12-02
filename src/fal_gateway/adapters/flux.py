"""FLUX text-to-image endpoints on fal.

Input and output fields follow the model's API page
(https://fal.ai/models/fal-ai/flux/schnell/api): ``prompt``, ``image_size``
as an enum or ``{width, height}``, ``seed``, ``num_images``,
``output_format``; output ``images[].url/width/height/content_type`` and
``seed``. ``sync_mode`` stays off so outputs are hosted URLs with request
history, which the gateway downloads right away.
"""
from __future__ import annotations

from typing import Any

from .base import ASPECTS, Adapter, AdapterError, MediaFile, NormalizedRequest, NormalizedResult

_ENUM = {"square": "square_hd", "landscape": "landscape_16_9", "portrait": "portrait_16_9"}


class _Flux(Adapter):
    kind = "image"
    billing_unit = "image"
    steps: int | None = None

    def to_input(self, req: NormalizedRequest) -> tuple[dict[str, Any], list[str]]:
        if req.kind != "image":
            raise AdapterError(f"{self.endpoint_id} only makes images")
        if req.size not in ASPECTS:
            raise AdapterError(f"unknown size {req.size!r}")
        body: dict[str, Any] = {"prompt": req.prompt, "image_size": _ENUM[req.size], "num_images": 1,
                                "output_format": "png"}
        if req.seed is not None:
            body["seed"] = req.seed
        if self.steps is not None:
            body["num_inference_steps"] = self.steps
        dropped = ["duration_s"] if req.duration_s is not None else []
        return body, dropped

    def from_output(self, output: dict[str, Any]) -> NormalizedResult:
        images = output.get("images")
        if not isinstance(images, list) or not images:
            raise AdapterError(f"{self.endpoint_id}: output has no images")
        files = []
        for im in images:
            if not isinstance(im, dict) or not im.get("url"):
                raise AdapterError(f"{self.endpoint_id}: image without url")
            files.append(MediaFile(im["url"], im.get("content_type"), im.get("width"), im.get("height")))
        extra = {k: output[k] for k in ("timings", "has_nsfw_concepts") if k in output}
        return NormalizedResult(self.endpoint_id, files, output.get("seed"), extra)


class FluxSchnell(_Flux):
    endpoint_id = "fal-ai/flux/schnell"
    steps = 4


class FluxDev(_Flux):
    endpoint_id = "fal-ai/flux/dev"
    steps = 28

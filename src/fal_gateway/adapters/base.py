"""Model adapters: normalized request in, model input out; model output in,
normalized result out. One small module per model.

The normalized request is deliberately small. Fields a model does not support
are dropped and listed in ``dropped`` so callers can see what was ignored.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
import math
from typing import Any

ASPECTS = {  # (width, height) for the normalized "size" values
    "square": (1024, 1024),
    "landscape": (1344, 768),
    "portrait": (768, 1344),
}


@dataclass
class NormalizedRequest:
    prompt: str
    kind: str = "image"          # image | video
    size: str = "square"         # square | landscape | portrait
    seed: int | None = None
    duration_s: float | None = None  # video only

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "NormalizedRequest":
        return cls(**{k: d[k] for k in cls.__dataclass_fields__ if k in d})


@dataclass
class MediaFile:
    url: str
    content_type: str | None = None
    width: int | None = None
    height: int | None = None
    duration_s: float | None = None


@dataclass
class NormalizedResult:
    endpoint_id: str
    files: list[MediaFile]
    seed: int | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class AdapterError(ValueError):
    """The model returned something the adapter cannot interpret."""


MP_ROUNDING = "ceil"  # fal bills images per megapixel "rounding up" (TODO: confirm granularity on a real invoice)


def megapixels(width: int | None, height: int | None) -> float | None:
    if not width or not height:
        return None
    mp = width * height / 1_000_000
    return float(math.ceil(mp)) if MP_ROUNDING == "ceil" else mp


class Adapter:
    endpoint_id: str = ""
    kind: str = "image"
    billing_units: tuple[str, ...] = ("image", "images", "megapixel", "megapixels")

    def to_input(self, req: NormalizedRequest) -> tuple[dict[str, Any], list[str]]:
        raise NotImplementedError

    def from_output(self, output: dict[str, Any]) -> NormalizedResult:
        raise NotImplementedError

    def billable_units(self, unit: str, req: NormalizedRequest, result: NormalizedResult) -> float | None:
        """Units to multiply by fal's unit price, for the unit fal reports.
        Returns None when the unit is not one this adapter can count."""
        unit = unit.lower()
        if unit in ("image", "images", "video", "videos"):
            return float(len(result.files))
        if unit in ("megapixel", "megapixels"):
            mps = [megapixels(f.width, f.height) for f in result.files]
            return None if any(m is None for m in mps) else float(sum(mps))  # type: ignore[arg-type]
        return None

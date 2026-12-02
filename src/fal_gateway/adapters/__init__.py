"""Adapter registry. Add a model by adding a module and one line here."""
from .base import Adapter, AdapterError, MediaFile, NormalizedRequest, NormalizedResult
from .flux import FluxDev, FluxSchnell
from .ltx_video import LtxVideo

REGISTRY: dict[str, Adapter] = {a.endpoint_id: a for a in (FluxSchnell(), FluxDev(), LtxVideo())}


def get(endpoint_id: str) -> Adapter:
    try:
        return REGISTRY[endpoint_id]
    except KeyError:
        raise KeyError(f"no adapter for {endpoint_id!r}; known: {sorted(REGISTRY)}") from None


__all__ = ["Adapter", "AdapterError", "MediaFile", "NormalizedRequest", "NormalizedResult", "REGISTRY", "get"]

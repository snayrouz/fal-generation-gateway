import json
from pathlib import Path

import pytest

from fal_gateway import adapters
from fal_gateway.adapters import AdapterError, NormalizedRequest
from fal_gateway.jobstore import JobStore, TransitionError

FIX = Path(__file__).parent / "fixtures"


# ------------------------------------------------------------------ adapters
IMAGE_MODELS = sorted(e for e, a in adapters.REGISTRY.items() if a.kind == "image")


@pytest.mark.parametrize("endpoint", IMAGE_MODELS)
def test_every_image_adapter_maps_request_and_output(endpoint):
    a = adapters.get(endpoint)
    body, dropped = a.to_input(NormalizedRequest("p", size="landscape", seed=7, duration_s=3))
    assert body["prompt"] == "p" and body["seed"] == 7 and body["image_size"] == "landscape_16_9"
    assert dropped == ["duration_s"]
    fixture = {"fal-ai/flux/schnell": "flux_schnell_recorded.json", "fal-ai/flux/dev": "flux_dev_recorded.json"}[endpoint]
    out = json.loads((FIX / fixture).read_text())  # recorded from a real run, sanitized
    res = a.from_output(out)
    assert res.files[0].url.startswith("https://example.invalid/") and res.files[0].width == 1024 and res.seed == 7
    assert a.billable_units("image", NormalizedRequest("p"), res) == 1
    assert a.billable_units("megapixels", NormalizedRequest("p"), res) == 2  # 1024x1024 = 1.05 MP, rounded up
    assert a.billable_units("gpu_second", NormalizedRequest("p"), res) is None


def test_adapter_rejects_bad_output_and_video_requests():
    a = adapters.get("fal-ai/flux/schnell")
    with pytest.raises(AdapterError):
        a.from_output({"images": []})
    with pytest.raises(AdapterError):
        a.from_output({"images": [{"width": 1}]})
    with pytest.raises(AdapterError):
        a.to_input(NormalizedRequest("p", kind="video"))
    with pytest.raises(KeyError):
        adapters.get("nope/model")


# ------------------------------------------------------------------ job store
def test_create_is_idempotent_by_client_request_id(tmp_path):
    s = JobStore(tmp_path / "db.sqlite")
    j1, new1 = s.create("k1", {"prompt": "a"}, ["m1", "m2"])
    j2, new2 = s.create("k1", {"prompt": "DIFFERENT"}, ["x"])
    assert new1 and not new2
    assert j2.request == {"prompt": "a"} and j2.chain == ["m1", "m2"]  # first write wins
    assert len(s.list()) == 1


def test_transitions_are_guarded_and_compare_and_set(tmp_path):
    s = JobStore(tmp_path / "db.sqlite")
    s.create("k", {}, ["m"])
    with pytest.raises(TransitionError):
        s.transition("k", "queued", "succeeded")          # not an allowed edge
    s.transition("k", "queued", "submitting")
    with pytest.raises(TransitionError):
        s.transition("k", "queued", "submitting")          # stale expectation: someone else moved it
    s.transition("k", "submitting", "submitted")
    j = s.transition("k", "submitted", "succeeded", result={"ok": 1})
    assert j.state == "succeeded" and j.result == {"ok": 1}
    with pytest.raises(TransitionError):
        s.transition("k", "succeeded", "failed")           # terminal
    kinds = [e["kind"] for e in s.events("k")]
    assert kinds == ["created", "queued->submitting", "submitting->submitted", "submitted->succeeded"]


def test_state_survives_reopen(tmp_path):
    p = tmp_path / "db.sqlite"
    s = JobStore(p)
    s.create("k", {"prompt": "a"}, ["m"])
    s.transition("k", "queued", "submitting")
    aid = s.open_attempt("k", "m", {"prompt": "a"})
    s.update_attempt(aid, fal_request_id="r1")
    s.close()
    s2 = JobStore(p)
    assert s2.get("k").state == "submitting" and s2.current_attempt("k")["fal_request_id"] == "r1"


def test_video_adapter_with_recorded_response():
    a = adapters.get("fal-ai/ltx-video")
    body, dropped = a.to_input(NormalizedRequest("waves", kind="video", seed=5, duration_s=5))
    assert body == {"prompt": "waves", "seed": 5} and dropped == ["size", "duration_s"]
    res = a.from_output(json.loads((FIX / "ltx_video_recorded.json").read_text()))
    assert res.files[0].url.startswith("https://example.invalid/") and res.files[0].content_type.startswith("video/")
    assert a.billable_units("videos", NormalizedRequest("w", kind="video"), res) == 1
    assert a.billable_units("seconds", NormalizedRequest("w", kind="video"), res) is None  # no duration to count
    with pytest.raises(AdapterError):
        a.to_input(NormalizedRequest("p"))  # image request

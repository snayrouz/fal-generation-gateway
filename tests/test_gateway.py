import asyncio
import hashlib
from pathlib import Path

import pytest

from fal_gateway.adapters import NormalizedRequest
from fal_gateway.client import FalClient
from fal_gateway.gateway import Gateway, GatewayConfig
from fal_gateway.jobstore import JobStore

S, D = "fal-ai/flux/schnell", "fal-ai/flux/dev"
FAST = dict(poll_initial_s=0.02, poll_max_s=0.05, reconcile_wait_s=0.05)


def make(fake, tmp_path, **cfg):
    client = FalClient(key="test-key", queue_base=fake.url, api_base=fake.url)
    store = JobStore(tmp_path / "gw.sqlite")
    return Gateway(store, client, GatewayConfig(files_dir=str(tmp_path / "files"), **{**FAST, **cfg}))


def run(coro):
    return asyncio.run(coro)


def test_happy_path_persists_file_and_prices_from_platform_api(fake_fal, tmp_path, B):
    fake = fake_fal({S: B(unit_price=0.003)})
    gw = make(fake, tmp_path)
    gw.submit("k1", NormalizedRequest("a lighthouse", seed=3), [S, D])
    job = run(gw.run("k1"))
    assert job.state == "succeeded" and job.result["endpoint_id"] == S
    files = gw.store.files("k1")
    assert len(files) == 1 and Path(files[0]["local_path"]).read_bytes()[:4] == b"\x89PNG"
    assert files[0]["sha256"] == hashlib.sha256(Path(files[0]["local_path"]).read_bytes()).hexdigest()
    (att,) = gw.store.attempts("k1")
    assert att["state"] == "succeeded" and att["cost_usd"] == pytest.approx(0.003)
    assert "platform_api" in att["cost_basis"] and att["queue_s"] is not None and att["run_s"] > 0
    assert att["fal_queue_s"] == pytest.approx(0.05, abs=0.01) and att["fal_run_s"] == pytest.approx(0.1, abs=0.01)
    assert fake.server.submissions == {S: 1}


def test_retrying_the_same_request_id_never_pays_twice(fake_fal, tmp_path):
    fake = fake_fal()
    gw = make(fake, tmp_path)
    gw.submit("k", NormalizedRequest("x"), [S])
    run(gw.run("k"))
    _, created = gw.submit("k", NormalizedRequest("x"), [S])
    job = run(gw.run("k"))
    assert not created and job.state == "succeeded" and fake.server.submissions == {S: 1}


def test_model_failure_falls_back_and_records_why(fake_fal, tmp_path, B):
    fake = fake_fal({S: B(fail_rate=1.0, error_type="internal_error"), D: B(unit_price=0.025)})
    gw = make(fake, tmp_path)
    gw.submit("k", NormalizedRequest("x"), [S, D])
    job = run(gw.run("k"))
    assert job.state == "succeeded" and job.result["endpoint_id"] == D
    a1, a2 = gw.store.attempts("k")
    assert a1["state"] == "failed" and a1["outcome_reason"] == "fal_error:internal_error"
    assert a2["state"] == "succeeded" and a2["cost_usd"] == pytest.approx(0.025)
    fb = [e for e in gw.store.events("k") if e["kind"] == "fallback"]
    assert len(fb) == 1 and "fal_error:internal_error" in fb[0]["detail_json"]


def test_budget_while_queued_cancels_cleanly_and_falls_back(fake_fal, tmp_path, B):
    fake = fake_fal({S: B(queue_s=5.0, run_s=0.1)})
    gw = make(fake, tmp_path, latency_budget_s=0.3)
    gw.submit("k", NormalizedRequest("x"), [S, D])
    job = run(gw.run("k"))
    assert job.state == "succeeded" and job.result["endpoint_id"] == D
    a1 = gw.store.attempts("k")[0]
    assert a1["state"] == "canceled" and "cancel=OK" in a1["outcome_reason"]


def test_budget_while_running_waits_by_default(fake_fal, tmp_path, B):
    fake = fake_fal({S: B(queue_s=0.0, run_s=0.6)})
    gw = make(fake, tmp_path, latency_budget_s=0.2)
    gw.submit("k", NormalizedRequest("x"), [S, D])
    job = run(gw.run("k"))
    assert job.state == "succeeded" and job.result["endpoint_id"] == S  # no second paid request
    assert fake.server.submissions == {S: 1}
    assert any(e["kind"] == "over_budget_running" for e in gw.store.events("k"))


def test_cancel_running_then_settle_charges_the_request_that_completed_anyway(fake_fal, tmp_path, B):
    fake = fake_fal({S: B(queue_s=0.0, run_s=0.5, unit_price=0.05, unit="images"), D: B(unit_price=0.003, unit="images")})
    gw = make(fake, tmp_path, latency_budget_s=0.2, cancel_running_on_budget=True)
    gw.submit("k", NormalizedRequest("x"), [S, D])
    job = run(gw.run("k"))
    assert job.state == "succeeded" and job.result["endpoint_id"] == D
    a1 = gw.store.attempts("k")[0]
    assert "CANCELLATION_REQUESTED" in a1["outcome_reason"] and a1["cost_usd"] is None
    import time as _t
    _t.sleep(0.6)  # let the "cancelled" request finish, as real fal does
    changed = run(gw.settle_canceled())
    a1 = gw.store.attempts("k")[0]
    assert len(changed) == 1 and a1["cost_usd"] == pytest.approx(0.05) and "completed anyway" in a1["outcome_reason"]
    assert run(gw.settle_canceled()) == []  # settling twice never double-charges


def test_chain_exhausted_fails_with_last_reason(fake_fal, tmp_path, B):
    fake = fake_fal({S: B(fail_rate=1.0), D: B(fail_rate=1.0, error_type="user_error")})
    gw = make(fake, tmp_path)
    gw.submit("k", NormalizedRequest("x"), [S, D])
    job = run(gw.run("k"))
    assert job.state == "failed" and job.error_kind == "fal_error:user_error"
    assert [a["state"] for a in gw.store.attempts("k")] == ["failed", "failed"]


def test_job_deadline_is_a_timeout_not_a_model_error(fake_fal, tmp_path, B):
    fake = fake_fal({S: B(queue_s=5.0)})
    gw = make(fake, tmp_path, job_deadline_s=0.3, latency_budget_s=10)
    gw.submit("k", NormalizedRequest("x"), [S])
    job = run(gw.run("k"))
    assert job.state == "failed" and job.error_kind == "timeout"
    assert gw.store.attempts("k")[0]["state"] == "canceled"


def test_rejected_submit_is_not_retried_and_never_billed(fake_fal, tmp_path):
    fake = fake_fal()
    client = FalClient(key="x", queue_base=fake.url, api_base=fake.url)
    client._key = ""  # missing auth -> 401 from the fake
    gw = Gateway(JobStore(tmp_path / "db.sqlite"), client, GatewayConfig(files_dir=str(tmp_path), **FAST))
    gw.submit("k", NormalizedRequest("x"), [S, D])
    job = run(gw.run("k"))
    assert job.state == "failed" and job.error_kind == "http_401"  # auth errors do not fall back
    assert fake.server.submissions == {}


def test_megapixel_pricing_counts_rounded_megapixels(fake_fal, tmp_path, B):
    fake = fake_fal({S: B(unit="megapixels", unit_price=0.003)})
    gw = make(fake, tmp_path)
    gw.submit("k", NormalizedRequest("x"), [S])
    run(gw.run("k"))
    att = gw.store.attempts("k")[0]
    assert att["cost_usd"] == pytest.approx(0.006) and "2 megapixels" in att["cost_basis"]


def test_unknown_price_is_recorded_not_guessed(fake_fal, tmp_path, B):
    fake = fake_fal({S: B(unit="gpu_second")})
    gw = make(fake, tmp_path)
    gw.submit("k", NormalizedRequest("x"), [S])
    run(gw.run("k"))
    att = gw.store.attempts("k")[0]
    assert att["cost_usd"] is None and "gpu_second" in att["cost_basis"]


def test_webhook_path_completes_without_polling_result(fake_fal, tmp_path, B):
    fake = fake_fal({S: B(queue_s=0.05, run_s=0.05)})
    inbox: dict = {}
    gw = make(fake, tmp_path, poll_initial_s=0.5, poll_max_s=0.5)
    gw.webhook_inbox = inbox
    gw.submit("k", NormalizedRequest("x"), [S])

    async def go():
        task = asyncio.create_task(gw.run("k"))
        await asyncio.sleep(0.2)
        rid = gw.store.current_attempt("k")["fal_request_id"]
        r = fake.server.requests[rid]
        inbox[rid] = {"request_id": rid, "status": "OK", "payload": fake.server._output(r)}
        return await task
    job = run(go())
    assert job.state == "succeeded"
    assert fake.server.result_fetches == {}  # result came from the webhook payload


def test_concurrent_jobs_each_submit_once(fake_fal, tmp_path, B):
    fake = fake_fal({S: B(fail_rate=0.3, slow_rate=0.2, slow_factor=4), D: B()})
    gw = make(fake, tmp_path, latency_budget_s=0.6)
    for i in range(30):
        gw.submit(f"k{i}", NormalizedRequest(f"p{i}", seed=i), [S, D])
    jobs = run(gw.recover_and_run(concurrency=10))
    assert all(j.state == "succeeded" for j in jobs)
    atts = gw.store.attempts()
    for i in range(30):
        per = [a for a in atts if a["client_request_id"] == f"k{i}"]
        assert sum(a["state"] == "succeeded" for a in per) == 1
        assert len({a["endpoint_id"] for a in per}) == len(per)  # never the same model twice
    assert sum(fake.server.submissions.values()) == len(atts)


def test_download_follows_cdn_redirects(fake_fal, tmp_path):
    fake = fake_fal()
    client = FalClient(key="k", queue_base=fake.url, api_base=fake.url)
    data, ctype = run(client.download(f"{fake.url}/redirect/x.png"))
    assert data[:4] == b"\x89PNG" and ctype == "image/png"


def test_persistent_http_error_while_following_is_a_labelled_failure(fake_fal, tmp_path, B):
    fake = fake_fal({S: B(queue_s=0.0, run_s=5.0)})
    gw = make(fake, tmp_path, max_transient_retries=0)
    gw.submit("k", NormalizedRequest("x"), [S, D])

    async def go():
        task = asyncio.create_task(gw.run("k"))
        await asyncio.sleep(0.15)
        fake.server.requests.clear()  # status URL now 404s
        return await task
    job = run(go())
    assert job.state == "succeeded" and job.result["endpoint_id"] == D
    assert gw.store.attempts("k")[0]["outcome_reason"].startswith("http_404")

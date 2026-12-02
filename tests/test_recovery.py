"""Crash recovery: kill the gateway mid-run, restart, and prove every job
completes exactly once with no duplicate paid requests.

"Exactly once" is checked against the fake provider's own records: every
request the provider accepted (i.e. would bill) must be referenced by exactly
one attempt in the store, and every job must have exactly one succeeded
attempt.
"""
import asyncio
import os
import random
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

from fal_gateway.adapters import NormalizedRequest
from fal_gateway.client import FalClient
from fal_gateway.gateway import Gateway, GatewayConfig
from fal_gateway.jobstore import JobStore

S, D = "fal-ai/flux/schnell", "fal-ai/flux/dev"
ROOT = Path(__file__).resolve().parents[1]
N = 12


def check_exactly_once(db: Path, fake) -> dict:
    store = JobStore(db)
    jobs = store.list()
    atts = store.attempts()
    referenced = [a["fal_request_id"] for a in atts if a["fal_request_id"]]
    provider = list(fake.server.requests)
    assert len(jobs) == N
    assert all(j.state == "succeeded" for j in jobs), [(j.client_request_id, j.state, j.error) for j in jobs]
    for j in jobs:
        assert sum(a["state"] == "succeeded" for a in atts if a["client_request_id"] == j.client_request_id) == 1
    assert sorted(referenced) == sorted(provider), "provider has a request no attempt owns (or vice versa)"
    assert len(set(referenced)) == len(referenced), "two attempts claim the same provider request"
    paid = [a["cost_usd"] for a in atts if a["state"] == "succeeded"]
    assert len(paid) == N and all(c is not None for c in paid)
    return {"submissions": sum(fake.server.submissions.values()), "attempts": len(atts)}


def gw_cmd(tmp_path: Path, fake, *args: str, crash_at: str | None = None, wait: bool = True):
    env = {**os.environ, "PYTHONPATH": f"{ROOT / 'src'}:{ROOT}", "FAL_KEY": "test-key",
           "FAL_QUEUE_BASE": fake.url, "FAL_API_BASE": fake.url, "SPEND_APPROVED": "1"}
    env.pop("FAL_GATEWAY_TEST_CRASH_AT", None)
    if crash_at:
        env["FAL_GATEWAY_TEST_CRASH_AT"] = crash_at
    cmd = [sys.executable, "-m", "fal_gateway.cli", "--db", str(tmp_path / "gw.sqlite"), *args]
    p = subprocess.Popen(cmd, cwd=tmp_path, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    if wait:
        out, _ = p.communicate(timeout=120)
        return p.returncode, out
    return p


def write_prompts(tmp_path: Path) -> Path:
    f = tmp_path / "prompts.txt"
    f.write_text("\n".join(f"test prompt number {i}" for i in range(N)) + "\n")
    return f


@pytest.mark.parametrize("crash_at", ["before_submit", "after_submit", "before_success_commit"])
def test_crash_at_each_point_then_resume(fake_fal, tmp_path, B, crash_at):
    fake = fake_fal({S: B(queue_s=0.05, run_s=0.1)})
    prompts = write_prompts(tmp_path)
    code, out = gw_cmd(tmp_path, fake, "batch", "--prompts", str(prompts), "--chain", S,
                       "--concurrency", "4", crash_at=crash_at)
    assert code == 17, out  # the test hook killed the process
    store = JobStore(tmp_path / "gw.sqlite")
    assert any(j.state != "succeeded" for j in store.list())
    store.close()
    code, out = gw_cmd(tmp_path, fake, "resume")
    assert code == 0, out
    counts = check_exactly_once(tmp_path / "gw.sqlite", fake)
    assert counts["submissions"] == N  # no job was paid for twice
    # rerunning the whole batch afterwards is free
    code, _ = gw_cmd(tmp_path, fake, "batch", "--prompts", str(prompts), "--chain", S)
    assert code == 0 and sum(fake.server.submissions.values()) == N


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_sigkill_at_a_random_moment_then_resume(fake_fal, tmp_path, B, seed):
    rng = random.Random(seed)
    fake = fake_fal({S: B(queue_s=0.1, run_s=0.3, fail_rate=0.2), D: B(queue_s=0.05, run_s=0.2)})
    prompts = write_prompts(tmp_path)
    p = gw_cmd(tmp_path, fake, "batch", "--prompts", str(prompts), "--concurrency", "6", wait=False)
    time.sleep(rng.uniform(0.4, 1.5))
    p.send_signal(signal.SIGKILL)
    p.wait(10)
    store = JobStore(tmp_path / "gw.sqlite")
    at_kill = sorted(j.state for j in store.list())
    store.close()
    print(f"seed {seed}: states at kill {at_kill}")
    assert len(at_kill) == N and any(s != "succeeded" for s in at_kill), "kill landed after the batch finished"
    code, out = gw_cmd(tmp_path, fake, "resume")
    assert code == 0, out
    check_exactly_once(tmp_path / "gw.sqlite", fake)


def _gateway(fake, tmp_path):
    client = FalClient(key="test-key", queue_base=fake.url, api_base=fake.url)
    return Gateway(JobStore(tmp_path / "gw.sqlite"), client,
                   GatewayConfig(files_dir=str(tmp_path / "files"), poll_initial_s=0.02, poll_max_s=0.05,
                                 reconcile_wait_s=0.05))


def test_reconcile_adopts_a_request_that_reached_the_provider(fake_fal, tmp_path):
    fake = fake_fal()
    gw = _gateway(fake, tmp_path)
    gw.submit("k", NormalizedRequest("x", seed=1), [S])
    body, _ = __import__("fal_gateway.adapters", fromlist=["get"]).get(S).to_input(NormalizedRequest("x", seed=1))
    gw.store.open_attempt("k", S, body)
    gw.store.transition("k", "queued", "submitting")
    asyncio.run(gw.client.submit(S, body))          # reached fal, then "crashed" before recording
    job = asyncio.run(gw.run("k"))
    assert job.state == "succeeded" and fake.server.submissions == {S: 1}
    assert gw.store.attempts("k")[0]["outcome_reason"] == "ok"
    assert any(e["kind"] == "reconciled_found" for e in gw.store.events("k"))


def test_reconcile_requeues_a_request_that_never_left(fake_fal, tmp_path):
    fake = fake_fal()
    gw = _gateway(fake, tmp_path)
    gw.submit("k", NormalizedRequest("x"), [S])
    body, _ = __import__("fal_gateway.adapters", fromlist=["get"]).get(S).to_input(NormalizedRequest("x"))
    gw.store.open_attempt("k", S, body)
    gw.store.transition("k", "queued", "submitting")
    job = asyncio.run(gw.run("k"))
    assert job.state == "succeeded" and fake.server.submissions == {S: 1}
    states = [a["state"] for a in gw.store.attempts("k")]
    assert states == ["abandoned", "succeeded"]

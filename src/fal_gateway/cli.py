"""Command line.

    gw estimate --chain fal-ai/flux/schnell,fal-ai/flux/dev --n 4      # price lookup + spend plan
    gw generate --prompt "..." --chain ... [--id my-key] --approve-spend
    gw batch    --prompts prompts.txt --chain ... --approve-spend    # one job per line, IDs from content
    gw resume                                                         # finish every unfinished job
    gw status   [--id my-key]
    gw ledger                                                         # cost and latency per attempt

State lives in ``results/gateway.sqlite``; outputs in ``results/files/``.
"""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import sys
from pathlib import Path

from . import adapters
from .adapters import NormalizedRequest
from .client import FalClient
from .common.budget import BudgetGuard, cap_from_env
from .common.report import markdown_table
from .gateway import Gateway, GatewayConfig
from .jobstore import JobStore

DB = "results/gateway.sqlite"
LEDGER = Path("results/spend_ledger.jsonl")


def stable_id(prompt: str, size: str, seed: int | None, chain: list[str], kind: str = "image") -> str:
    """Content-derived ID: rerunning the same batch reuses the same jobs."""
    raw = json.dumps([prompt, size, seed, chain] + ([kind] if kind != "image" else []), sort_keys=True)
    return "req-" + hashlib.sha256(raw.encode()).hexdigest()[:20]


def _gateway(a) -> Gateway:
    cfg = GatewayConfig(latency_budget_s=a.latency_budget, files_dir=str(Path(a.db).parent / "files"),
                        cancel_running_on_budget=getattr(a, "cancel_running", False))
    return Gateway(JobStore(a.db), FalClient(), cfg, log=lambda m: print(" ", m, flush=True))


async def _estimate(chain: list[str], n: int) -> tuple[float, list[dict]]:
    prices = await FalClient().pricing(chain)
    rows, worst = [], 0.0
    for e in chain:
        p = prices.get(e) or {}
        per_job = (p.get("unit_price") or 0) * (2 if "megapixel" in (p.get("unit") or "") else 1)
        rows.append({"endpoint": e, "unit_price": p.get("unit_price"), "unit": p.get("unit"),
                     "worst_per_job": per_job})
        worst += per_job * n   # worst case: every job tries every model; 1024px rounds up to 2 MP
    return worst, rows


def cmd_estimate(a) -> int:
    chain = a.chain.split(",")
    worst, rows = asyncio.run(_estimate(chain, a.n))
    print(markdown_table(rows))
    print(f"{a.n} jobs; worst case (every job falls through the whole chain): ${worst:.4f}; "
          f"cap ${cap_from_env():.2f}")
    return 0


async def _run_jobs(a, reqs: list[tuple[str, NormalizedRequest]]) -> int:
    chain = a.chain.split(",")
    gw = _gateway(a)
    worst, _ = await _estimate(chain, len(reqs))
    guard = BudgetGuard(ledger_path=LEDGER, approved=a.approve_spend or None)
    created = 0
    for crid, req in reqs:
        _, new = gw.submit(crid, req, chain)
        created += new
    print(f"{len(reqs)} jobs ({created} new, {len(reqs) - created} already known); "
          f"worst-case spend ${worst:.4f}")
    with guard.guard(worst, f"generate:{len(reqs)}") as ctx:
        sem = asyncio.Semaphore(a.concurrency)

        async def one(crid: str):
            async with sem:
                return await gw.run(crid)
        jobs = await asyncio.gather(*(one(c) for c, _ in reqs))
        ids = {c for c, _ in reqs}
        ctx["actual_usd"] = sum(x["cost_usd"] or 0 for x in gw.store.attempts() if x["client_request_id"] in ids)
    await gw.backfill_timing()
    settled = await gw.settle_canceled()
    if settled:
        extra = sum(x["cost_usd"] or 0 for x in settled)
        print(f"{len(settled)} cancelled request(s) completed anyway; ledger charged ${extra:.4f}")
    for j in jobs:
        files = gw.store.files(j.client_request_id)
        print(f"{j.client_request_id}: {j.state}" + (f" ({j.error_kind})" if j.error_kind else "")
              + "".join(f"\n    {f['local_path']}" for f in files))
    print(f"ledger cost for these jobs ${ctx['actual_usd']:.4f}; cumulative ${guard.spent:.4f}")
    return 0 if all(j.state == "succeeded" for j in jobs) else 1


def cmd_generate(a) -> int:
    req = NormalizedRequest(a.prompt, kind=a.kind, size=a.size, seed=a.seed)
    crid = a.id or stable_id(a.prompt, a.size, a.seed, a.chain.split(","), a.kind)
    return asyncio.run(_run_jobs(a, [(crid, req)]))


def cmd_batch(a) -> int:
    chain = a.chain.split(",")
    lines = [l.strip() for l in Path(a.prompts).read_text().splitlines() if l.strip()]
    reqs = [(stable_id(p, a.size, a.seed, chain, a.kind), NormalizedRequest(p, kind=a.kind, size=a.size, seed=a.seed)) for p in lines]
    return asyncio.run(_run_jobs(a, reqs))


def cmd_resume(a) -> int:
    gw = _gateway(a)
    jobs = asyncio.run(gw.recover_and_run(a.concurrency))
    print(f"resumed {len(jobs)} job(s): " + ", ".join(f"{j.client_request_id}={j.state}" for j in jobs))
    return 0


async def _compare(a) -> int:
    from .compare import render, requests_for
    models = a.models.split(",")
    gw = _gateway(a)
    worst, _ = await _estimate(models, 1)
    guard = BudgetGuard(ledger_path=LEDGER, approved=a.approve_spend or None)
    reqs = requests_for(a.prompt, a.seed, models)
    for crid, req, chain in reqs:
        gw.submit(crid, req, chain)
    print(f"compare: {len(models)} models, estimated ${worst:.4f}")
    with guard.guard(worst, f"compare:{len(models)}") as ctx:
        jobs = await asyncio.gather(*(gw.run(crid) for crid, _, _ in reqs))
        ids = {c for c, _, _ in reqs}
        ctx["actual_usd"] = sum(x["cost_usd"] or 0 for x in gw.store.attempts() if x["client_request_id"] in ids)
    await gw.backfill_timing()
    page, md = render(gw.store, a.prompt, a.seed, models, Path(a.out))
    print(f"{sum(j.state == 'succeeded' for j in jobs)}/{len(jobs)} succeeded; ${ctx['actual_usd']:.4f}; page -> {page}")
    return 0


def cmd_compare(a) -> int:
    return asyncio.run(_compare(a))


def cmd_compare_page(a) -> int:
    from .compare import render
    page, _ = render(JobStore(a.db), a.prompt, a.seed, a.models.split(","), Path(a.out))
    print(f"page -> {page} (rebuilt from the job store, no API calls)")
    return 0


def cmd_status(a) -> int:
    store = JobStore(a.db)
    jobs = [store.get(a.id)] if a.id else store.list()
    print(markdown_table([{"id": j.client_request_id, "state": j.state, "model": j.endpoint_id,
                           "error": j.error_kind} for j in jobs if j]))
    return 0


def cmd_settle(a) -> int:
    gw = _gateway(a)
    changed = asyncio.run(gw.settle_canceled())
    asyncio.run(gw.backfill_timing())
    print(f"settled {len(changed)} cancelled attempt(s), ${sum(x['cost_usd'] or 0 for x in changed):.4f} added")
    return 0


def cmd_ledger(a) -> int:
    rows = [{k: r[k] for k in ("client_request_id", "endpoint_id", "state", "fal_queue_s", "fal_run_s",
                               "inference_s", "cost_usd", "outcome_reason")} for r in JobStore(a.db).attempts()]
    print(markdown_table(rows))
    print(f"total ${sum(r['cost_usd'] or 0 for r in rows):.4f} over {len(rows)} attempts")
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="gw", description="Durable generation gateway for fal")
    ap.add_argument("--db", default=DB)
    sub = ap.add_subparsers(dest="cmd", required=True)
    default_chain = "fal-ai/flux/schnell,fal-ai/flux/dev"

    def gen(p):
        p.add_argument("--chain", default=default_chain)
        p.add_argument("--size", default="square", choices=["square", "landscape", "portrait"])
        p.add_argument("--kind", default="image", choices=["image", "video"])
        p.add_argument("--seed", type=int, default=None)
        p.add_argument("--concurrency", type=int, default=4)
        p.add_argument("--latency-budget", type=float, default=120.0)
        p.add_argument("--cancel-running", action="store_true",
                       help="also cancel and fall back when a running request exceeds the budget (may pay twice)")
        p.add_argument("--approve-spend", action="store_true")

    p = sub.add_parser("estimate"); p.add_argument("--chain", default=default_chain); p.add_argument("--n", type=int, default=1)
    p.set_defaults(fn=cmd_estimate)
    p = sub.add_parser("generate"); gen(p); p.add_argument("--prompt", required=True); p.add_argument("--id")
    p.set_defaults(fn=cmd_generate)
    p = sub.add_parser("batch"); gen(p); p.add_argument("--prompts", required=True); p.set_defaults(fn=cmd_batch)
    p = sub.add_parser("resume"); p.add_argument("--concurrency", type=int, default=4)
    p.add_argument("--latency-budget", type=float, default=120.0); p.set_defaults(fn=cmd_resume)
    p = sub.add_parser("compare", help="one prompt across several models, then a comparison page")
    p.add_argument("--prompt", required=True); p.add_argument("--models", required=True)
    p.add_argument("--seed", type=int, default=None); p.add_argument("--out", default="results/published/compare")
    p.add_argument("--latency-budget", type=float, default=600.0); p.add_argument("--approve-spend", action="store_true")
    p.set_defaults(fn=cmd_compare)
    p = sub.add_parser("compare-page", help="rebuild the comparison page from stored jobs")
    p.add_argument("--prompt", required=True); p.add_argument("--models", required=True)
    p.add_argument("--seed", type=int, default=None); p.add_argument("--out", default="results/published/compare")
    p.set_defaults(fn=cmd_compare_page)
    p = sub.add_parser("status"); p.add_argument("--id"); p.set_defaults(fn=cmd_status)
    p = sub.add_parser("ledger"); p.set_defaults(fn=cmd_ledger)
    p = sub.add_parser("settle", help="charge cancelled requests that completed anyway")
    p.add_argument("--latency-budget", type=float, default=120.0); p.set_defaults(fn=cmd_settle)
    a = ap.parse_args(argv)
    return a.fn(a)


if __name__ == "__main__":
    sys.exit(main())

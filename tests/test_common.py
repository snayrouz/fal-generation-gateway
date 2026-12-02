import json
import math

import pytest

from fal_gateway.common import cost, metrics
from fal_gateway.common.budget import BudgetExceeded, BudgetGuard, SpendNotApproved, cap_from_env
from fal_gateway.common.report import fmt, line_chart, markdown_table
from fal_gateway.common.store import JsonlStore, read_jsonl


# ---------------------------------------------------------------- metrics
class TestPercentile:
    def test_empty_is_none(self):
        assert metrics.percentile([], 50) is None
        assert metrics.summarize([])["p99"] is None
        assert metrics.summarize([])["n"] == 0

    def test_one_sample(self):
        for q in (0, 50, 95, 99, 100):
            assert metrics.percentile([7.0], q) == 7.0

    def test_ties(self):
        assert metrics.percentile([2, 2, 2, 2], 99) == 2
        assert metrics.percentile([1, 2, 2, 2, 3], 50) == 2

    def test_linear_interpolation_matches_numpy_default(self):
        v = [1, 2, 3, 4]
        assert metrics.percentile(v, 50) == 2.5
        assert metrics.percentile(v, 0) == 1 and metrics.percentile(v, 100) == 4
        assert math.isclose(metrics.percentile(range(1, 101), 95), 95.05)
        assert math.isclose(metrics.percentile(range(1, 101), 99), 99.01)

    def test_unsorted_and_none_ignored(self):
        assert metrics.percentile([5, None, 1, 3], 50) == 3

    def test_bad_q(self):
        with pytest.raises(ValueError):
            metrics.percentile([1], 101)


def test_throughput_and_error_rate():
    assert metrics.throughput(10, 2) == 5
    assert metrics.throughput(10, 0) == 0
    assert metrics.throughput(0, 5) == 0
    assert metrics.error_rate(0, 0) is None
    assert metrics.error_rate(1, 4) == 0.25
    with pytest.raises(ValueError):
        metrics.error_rate(5, 4)


def test_goodput():
    lat = [0.1, 0.2, 0.5, None]
    ok = [True, False, True, True]
    assert metrics.goodput(lat, ok, target_s=0.3, duration_s=1.0) == 1.0


# ---------------------------------------------------------------- cost
def test_cost_per_million_tokens_formula():
    # $3.60/h at 1000 tok/s: 3.6 / 3.6e6 * 1e6 = $1.00 per million
    assert math.isclose(cost.cost_per_million_tokens(3.6, 1000), 1.0)
    assert cost.cost_per_million_tokens(3.6, 0) == float("inf")
    with pytest.raises(ValueError):
        cost.cost_per_million_tokens(-1, 10)


def test_token_and_aggregate_costs():
    assert math.isclose(cost.token_cost(1_000_000, 500_000, 0.5, 2.0), 1.5)
    assert cost.cost_per_1k_requests(2.0, 500) == 4.0
    assert cost.cost_per_1k_requests(1.0, 0) is None
    assert cost.cost_per_generation(1.0, 4) == 0.25
    assert cost.cost_per_generation(1.0, 0) is None
    assert math.isclose(cost.gpu_time_cost(3.6, 60), 0.06)


# ---------------------------------------------------------------- budget
def test_cap_from_env(monkeypatch):
    monkeypatch.delenv("MAX_SPEND_USD", raising=False)
    assert cap_from_env() == 5.0
    monkeypatch.setenv("MAX_SPEND_USD", "2.5")
    assert cap_from_env() == 2.5
    monkeypatch.setenv("MAX_SPEND_USD", "abc")
    with pytest.raises(ValueError):
        cap_from_env()


def test_budget_refuses_over_cap(tmp_path):
    g = BudgetGuard(cap_usd=1.0, ledger_path=tmp_path / "ledger.jsonl", approved=True)
    r = g.reserve(0.6, "a")
    with pytest.raises(BudgetExceeded):
        g.reserve(0.5, "b")  # 0.6 reserved + 0.5 > 1.0
    g.settle(r, 0.3)
    g.reserve(0.5, "b")  # 0.3 spent + 0.5 fits
    assert math.isclose(g.spent, 0.3)


def test_budget_requires_approval_for_paid_calls(monkeypatch):
    monkeypatch.delenv("SPEND_APPROVED", raising=False)
    g = BudgetGuard(cap_usd=1.0)
    g.settle(g.reserve(0.0, "free"))  # zero-cost always allowed
    with pytest.raises(SpendNotApproved):
        g.reserve(0.01, "paid")


def test_budget_persists_and_charges_estimate_on_error(tmp_path):
    ledger = tmp_path / "l.jsonl"
    g = BudgetGuard(cap_usd=1.0, ledger_path=ledger, approved=True)
    with pytest.raises(RuntimeError):
        with g.guard(0.4, "fails"):
            raise RuntimeError("boom")
    with g.guard(0.4, "ok") as ctx:
        ctx["actual_usd"] = 0.1
    g2 = BudgetGuard(cap_usd=1.0, ledger_path=ledger, approved=True)
    assert math.isclose(g2.spent, 0.5)
    with pytest.raises(BudgetExceeded):
        g2.reserve(0.6, "too much")


def test_double_settle_rejected():
    g = BudgetGuard(cap_usd=1.0, approved=True)
    r = g.reserve(0.1)
    g.settle(r)
    with pytest.raises(ValueError):
        g.settle(r)


# ---------------------------------------------------------------- store
def test_jsonl_store_appends_and_tolerates_truncated_line(tmp_path):
    p = tmp_path / "raw" / "r.jsonl"
    s = JsonlStore(p, run_id="run-x", target="t1")
    s.append({"a": 1})
    s.append({"a": 2}, target="t2")
    with open(p, "a") as fh:
        fh.write('{"a": 3, "trunc')  # simulated crash mid-write
    recs = list(read_jsonl(p))
    assert [r["a"] for r in recs] == [1, 2]
    assert recs[0]["run_id"] == "run-x" and recs[0]["target"] == "t1"
    assert recs[1]["target"] == "t2"
    assert "ts" in recs[0] and "git_commit" in recs[0]
    with pytest.raises(ValueError):
        list(read_jsonl(p, strict=True))
    s2 = JsonlStore(p, run_id="run-y")
    s2.append({"a": 4})
    assert len(list(read_jsonl(str(tmp_path / "raw" / "*.jsonl")))) == 3


# ---------------------------------------------------------------- report
def test_markdown_table_and_fmt():
    t = markdown_table([{"a": 1.23456, "b": None, "c": "x|y"}], ["a", "b", "c"], {"a": "A"})
    assert t.splitlines()[0] == "| A | b | c |"
    assert "1.235" in t and "–" in t and "x\\|y" in t
    assert markdown_table([]) == "_no data_\n"
    assert fmt(float("inf")) == "∞"
    assert fmt(True) == "yes"


def test_line_chart_writes_png(tmp_path):
    out = line_chart({"s": [(1, 1.0), (2, None), (4, 3.0)]}, tmp_path / "c.png", "t", "x", "y", logx=True)
    assert out is not None and out.stat().st_size > 1000

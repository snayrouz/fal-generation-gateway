import asyncio
import json

from fal_gateway.client import FalClient
from fal_gateway.compare import render, requests_for
from fal_gateway.gateway import Gateway, GatewayConfig
from fal_gateway.jobstore import JobStore

S, D = "fal-ai/flux/schnell", "fal-ai/flux/dev"


def test_compare_runs_each_model_once_and_renders_from_store(fake_fal, tmp_path, B):
    fake = fake_fal({S: B(unit_price=0.003, unit="images"), D: B(fail_rate=1.0)})
    client = FalClient(key="k", queue_base=fake.url, api_base=fake.url)
    gw = Gateway(JobStore(tmp_path / "db.sqlite"), client,
                 GatewayConfig(files_dir=str(tmp_path / "files"), poll_initial_s=0.02, poll_max_s=0.05))
    reqs = requests_for("a cat", 3, [S, D])
    for crid, req, chain in reqs:
        gw.submit(crid, req, chain)
    async def go():
        return await asyncio.gather(*(gw.run(c) for c, _, _ in reqs))
    asyncio.run(go())
    html_path, md_path = render(gw.store, "a cat", 3, [S, D], tmp_path / "out")
    page = html_path.read_text()
    assert S in page and "media/fal-ai_flux_schnell.jpg" in page and "failed" in page  # dev failed, shown not hidden
    assert (tmp_path / "out" / "media" / "fal-ai_flux_schnell.jpg").stat().st_size > 0
    rows = json.loads((tmp_path / "out" / "compare.json").read_text())["rows"]
    assert [r["state"] for r in rows] == ["succeeded", "failed"]
    assert fake.server.submissions == {S: 1, D: 1}  # no fallback inside compare mode
    assert "| `fal-ai/flux/schnell` | ![" in md_path.read_text()

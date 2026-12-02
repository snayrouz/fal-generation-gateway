"""Compare mode: one prompt across N models, then a static comparison page.

    gw compare --prompt "..." --models fal-ai/flux/schnell,fal-ai/flux/dev,fal-ai/ltx-video --approve-spend

Each model gets its own single-model job (no fallback, so the comparison is
of that model), run concurrently through the same durable gateway. The page
is rebuilt from the job store alone (``gw compare-page``), so it can be
regenerated without spend. Media are written as small web copies next to the
page: 512 px JPEGs for images, a GIF preview plus the MP4 for video.
"""
from __future__ import annotations

import html
import json
import shutil
import subprocess
from pathlib import Path

from . import adapters
from .adapters import NormalizedRequest
from .jobstore import JobStore


def compare_id(prompt: str, seed: int | None, endpoint: str) -> str:
    import hashlib
    return "cmp-" + hashlib.sha256(json.dumps([prompt, seed, endpoint]).encode()).hexdigest()[:20]


def web_copy(src: Path, dest_dir: Path, stem: str) -> dict[str, str]:
    """Small copies for a README or page. Returns {"image": ..., "video": ...} relative names."""
    dest_dir.mkdir(parents=True, exist_ok=True)
    out: dict[str, str] = {}
    if src.suffix.lower() in (".png", ".jpg", ".jpeg", ".webp"):
        from PIL import Image
        im = Image.open(src).convert("RGB")
        im.thumbnail((512, 512))
        name = f"{stem}.jpg"
        im.save(dest_dir / name, quality=82, optimize=True)
        out["image"] = name
    elif src.suffix.lower() == ".mp4":
        mp4 = f"{stem}.mp4"
        shutil.copyfile(src, dest_dir / mp4)
        gif = f"{stem}.gif"
        if shutil.which("ffmpeg"):
            # two-pass palette keeps a 5 s clip at 320 px wide and 8 fps under about 1 MB
            subprocess.run(["ffmpeg", "-v", "error", "-y", "-i", str(src), "-vf",
                            "fps=8,scale=320:-1:flags=lanczos,split[a][b];[a]palettegen=max_colors=64:stats_mode=diff[p];[b][p]paletteuse=dither=bayer:bayer_scale=4:diff_mode=rectangle",
                            str(dest_dir / gif)], check=True)
            out["image"] = gif
        out["video"] = mp4
    return out


def rows_for(store: JobStore, prompt: str, seed: int | None, models: list[str]) -> list[dict]:
    rows = []
    for m in models:
        crid = compare_id(prompt, seed, m)
        job = store.get(crid)
        att = next((a for a in reversed(store.attempts(crid)) if a["state"] == "succeeded"), None) if job else None
        files = store.files(crid) if job else []
        rows.append({"model": m, "kind": adapters.get(m).kind, "state": job.state if job else "missing",
                     "error": job.error_kind if job else None,
                     "queue_s": att["fal_queue_s"] if att else None, "run_s": att["fal_run_s"] if att else None,
                     "cost_usd": att["cost_usd"] if att else None, "cost_basis": att["cost_basis"] if att else None,
                     "file": files[0]["local_path"] if files else None, "crid": crid})
    return rows


def render(store: JobStore, prompt: str, seed: int | None, models: list[str], out_dir: Path) -> tuple[Path, Path]:
    """Write compare.html and compare.md (with web-sized media) into out_dir."""
    rows = rows_for(store, prompt, seed, models)
    media = out_dir / "media"
    for r in rows:
        r["media"] = web_copy(Path(r["file"]), media, r["model"].replace("/", "_")) if r["file"] else {}

    def f(x, d=2):
        return "–" if x is None else f"{x:.{d}f}"
    cards = []
    for r in rows:
        m = r["media"]
        if "video" in m:
            body = f'<video src="media/{m["video"]}" controls loop muted playsinline></video>'
        elif "image" in m:
            body = f'<img src="media/{m["image"]}" alt="{html.escape(r["model"])} output">'
        else:
            body = f'<div class="missing">{html.escape(r["state"])} {html.escape(r["error"] or "")}</div>'
        cards.append(f'''<figure>{body}<figcaption><b>{html.escape(r["model"])}</b><br>
queue {f(r["queue_s"])} s · run {f(r["run_s"])} s · ${f(r["cost_usd"], 3)}</figcaption></figure>''')
    page = f'''<!DOCTYPE html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>Model comparison</title>
<style>
body{{font:15px/1.5 system-ui,sans-serif;margin:2rem auto;max-width:1100px;padding:0 1rem;color:#1d1d1f}}
.grid{{display:grid;grid-template-columns:repeat(auto-fit,minmax(300px,1fr));gap:1.25rem}}
figure{{margin:0;border:1px solid #e3e3e3;border-radius:10px;overflow:hidden;background:#fafafa}}
img,video{{width:100%;display:block;aspect-ratio:1/1;object-fit:cover;background:#000}}
figcaption{{padding:.6rem .8rem;font-size:13px;color:#444}} .missing{{padding:3rem;text-align:center}}
code{{background:#f2f2f2;padding:.1rem .3rem;border-radius:4px}}
</style></head><body>
<h1>One prompt, {len(rows)} models</h1>
<p>Prompt: <code>{html.escape(prompt)}</code>{f" · seed {seed}" if seed is not None else ""}.
Queue and run times are from fal's request history; cost is the pricing API's unit price times billed units.</p>
<div class="grid">{"".join(cards)}</div></body></html>'''
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "compare.html").write_text(page)

    md = [f"Prompt: `{prompt}`" + (f", seed {seed}" if seed is not None else ""), "",
          "| model | output | queue s | run s | cost |", "|---|---|---|---|---|"]
    for r in rows:
        m = r["media"]
        cell = (f'[![{r["model"]}](media/{m["image"]})](media/{m["video"]})' if "video" in m and "image" in m
                else f'![{r["model"]}](media/{m["image"]})' if "image" in m else r["state"])
        md.append(f'| `{r["model"]}` | {cell} | {f(r["queue_s"])} | {f(r["run_s"])} | ${f(r["cost_usd"], 3)} |')
    (out_dir / "compare.md").write_text("\n".join(md) + "\n")
    (out_dir / "compare.json").write_text(json.dumps(
        {"prompt": prompt, "seed": seed, "rows": [{k: v for k, v in r.items() if k not in ("file", "crid")} for r in rows]},
        indent=2))
    return out_dir / "compare.html", out_dir / "compare.md"


def requests_for(prompt: str, seed: int | None, models: list[str]) -> list[tuple[str, NormalizedRequest, list[str]]]:
    return [(compare_id(prompt, seed, m), NormalizedRequest(prompt, kind=adapters.get(m).kind, seed=seed), [m])
            for m in models]

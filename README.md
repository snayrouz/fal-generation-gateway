# fal-generation-gateway

A durable gateway in front of [fal](https://fal.ai/docs/documentation)'s
queue API for generative media. Callers send a normalized request (prompt,
size, seed, duration) with their own request ID. The gateway maps it to a
model's input schema, submits it to fal's queue, follows it to completion,
falls back to another model when one fails or stalls, saves the output before
its URL can expire, and records queue time, run time and cost for every
attempt. If the process is killed at any point, restarting it finishes every
job exactly once, without paying twice.

An independent personal project. It is not affiliated with or endorsed by
fal; the name is used only to say what the code works with.

| FLUX schnell | FLUX dev | LTX-Video |
|---|---|---|
| ![FLUX schnell output](results/published/compare/media/fal-ai_flux_schnell.jpg) | ![FLUX dev output](results/published/compare/media/fal-ai_flux_dev.jpg) | [![LTX-Video output (click for MP4)](results/published/compare/media/fal-ai_ltx-video.gif)](results/published/compare/media/fal-ai_ltx-video.mp4) |
| 1.1 s · $0.006 | 3.5 s · $0.050 | 18.3 s run + 83 s queue · $0.020 |

*One prompt through three models with compare mode: "a small sailboat on a
calm lake at golden hour, mountains behind", seed 9. Times are fal-side run
times from request history. Full page: [`compare.html`](results/published/compare/compare.html).*

## The problem

Teams building on generative media call many models behind one product, and
a single generation can take seconds (images) to minutes (video). fal's
customer stories describe this from the platform side: [Layer bringing new
models to game studios within a day](https://fal.ai/case-studies/layer),
[VEED serving its own models through fal](https://fal.ai/case-studies/veed),
[Hedra running third-party image and video models in its
studio](https://fal.ai/customer-case/hedra-and-fal), and
[Pimento's faster feature cadence](https://fal.ai/customer-case/pimento).

What an application still has to build on top: a request has to survive the
app restarting halfway through; a retry must never create a second paid
generation; slow or failing models need a fallback that doesn't double the
bill; output URLs are public and expire, so files must be saved; and finance
wants cost per generation, not a monthly total. This project is that layer,
measured against real fal requests.

## How it works

```
client request ID ──▶ SQLite job store ──▶ adapter ──▶ fal queue ──▶ poll / webhook ──▶ save files ──▶ ledger
(idempotency key)     state machine        per model    submit        with backoff        hash + atomic   cost, queue,
                                                                                         write            run time
queued → submitting → submitted → running → succeeded | failed | canceled
              │
              └─ committed BEFORE the paid HTTP call; on restart, reconciled
                 against fal's request history before anything is resubmitted
```

- **Adapters.** One small module per model maps the normalized request to
  that model's input and its output back to a normalized result, and reports
  fields it had to drop. Adding a model is one module and one line.
  Adapters exist for `fal-ai/flux/schnell`, `fal-ai/flux/dev` and
  `fal-ai/ltx-video`; each is tested against a recorded, sanitized response.
- **Idempotency.** Jobs are keyed by the caller's request ID. Sending the
  same ID again returns the existing job and costs nothing. fal's queue has no
  idempotency header, so the gateway commits a `submitting` state with the
  exact model input before it submits. After a crash, a job found in
  `submitting` is matched against fal's request history by input; it is only
  resubmitted if fal never received it.
- **Queue client.** Submit, then status with exponential backoff and jitter,
  then result, all through the URLs fal returns. A webhook receipt can
  complete a job instead of polling. Errors are labelled `timeout` (our own
  deadline), `canceled`, `fal_error:<error_type>`, `http_<status>`,
  `network` or `adapter_error`.
- **Fallback.** A job carries a model chain. A model error, or a request
  that is still queued past its latency budget, moves the job to the next
  model and records why.
- **Ledger.** Unit prices come from fal's pricing API and are multiplied by
  the units the adapter counts (images, megapixels rounded up, or videos).
  Queue and run time come from fal's own request history, so they stay
  correct across restarts. A price unit the adapter can't count is recorded as
  unknown, never guessed.
- **Files.** Outputs are downloaded, hashed and written atomically before a
  job is marked succeeded, since fal's media URLs are public and expire.

## Results

Measured 2026-12-02 against fal, 23 attempts, 19 jobs, $0.468 in the ledger.
Times are fal-side (request history). Region not selectable.

| Model | Attempts | Queue | Run | Cost per output |
|---|---|---|---|---|
| `fal-ai/flux/schnell` (1024×1024) | 13 succeeded | 0.02–0.78 s | 0.81–1.24 s | $0.006 (2 MP × $0.003) |
| `fal-ai/flux/dev` (1024×1024) | 4 succeeded, 3 cancelled | 0.02–0.07 s | 3.53–3.85 s | $0.050 (2 MP × $0.025) |
| `fal-ai/ltx-video` (5 s, 768×512, 24 fps) | 2 succeeded | 42.8 s, 83.5 s | 14.0 s, 18.3 s | $0.020 per video |

**Same prompt and seed, schnell vs dev:**

| prompt | `fal-ai/flux/schnell` | `fal-ai/flux/dev` |
|---|---|---|
| a bowl of lemons on a wooden table, soft window light | <img src="results/published/gallery/633d744c-schnell.jpg" width="256"><br>0.9 s · $0.006 | <img src="results/published/gallery/a1a89f44-dev.jpg" width="256"><br>3.8 s · $0.050 |
| a lighthouse on a rocky coast at dawn, watercolor | <img src="results/published/gallery/96df95e0-schnell.jpg" width="256"><br>1.2 s · $0.006 | <img src="results/published/gallery/dbf63efa-dev.jpg" width="256"><br>3.8 s · $0.050 |
| an isometric illustration of a small mountain cabin in snow | <img src="results/published/gallery/9edbdd31-schnell.jpg" width="256"><br>0.8 s · $0.006 | <img src="results/published/gallery/32571ddc-dev.jpg" width="256"><br>3.7 s · $0.050 |

[![LTX-Video: waves rolling onto a sandy beach at sunset (click for MP4)](results/published/gallery/2b8c9c98-ltx-video.gif)](results/published/gallery/2b8c9c98-ltx-video.mp4)

*LTX-Video, "waves rolling onto a sandy beach at sunset, slow camera pan".
Click for the MP4.*

What these show:

- **Dev costs about 8× schnell per image and takes about 3.5× as long.** The
  pairs above let you judge whether the quality difference is worth it for a
  given use.
- **Queue time is negligible for images and dominant for video.** Image
  requests waited under 0.1 s in almost every case. Both video requests
  waited longer in the queue (43 s and 83 s) than they took to run, which
  points to cold starts; two samples, so treat it as a signal, not a rate.
- **Megapixel billing doubles the cost of 1024×1024.** The pricing API bills
  these FLUX endpoints per megapixel, rounded up; 1024×1024 is 1.05 MP, so
  it bills as 2. Sizes at or under 1,000,000 pixels halve the cost. (Rounding
  was not confirmed against an invoice; the usage API needs a billing-scoped
  key.)

## What real runs caught

1. **Cancelling a running request does not stop it.** With a 2 s budget on
   `flux/dev`, the gateway cancelled three running requests and fell back to
   schnell. fal answered `CANCELLATION_REQUESTED`, and its request history
   then showed all three had finished and produced images: paid for,
   discarded. The gateway now (a) only cancels and falls back while a request
   is still queued, where a cancel cleanly removes it, and waits once it is
   running, and (b) runs `settle`, which checks how each cancelled request
   ended and charges the ledger if it completed. The ledger above includes
   those $0.15.
2. **Status is HTTP 202 until completion.** The first real run treated 202
   as an error and crashed with one job in `submitting`. On restart the
   gateway checked fal's history, found the request had never been sent and
   submitted it once. fal's history confirmed one request per prompt.
3. **Exactly once under SIGKILL, on real requests.** A 6-image batch was
   killed 1.6 s in with all six running on fal. `resume` finished all six;
   fal's history shows exactly 6 requests for the 6 prompts, each owned by
   one attempt.

The offline suite (53 tests) proves the same property against a fake fal
that mirrors the documented API: the process is killed at each dangerous
point and at random moments, and every request the fake accepted must belong
to exactly one attempt.

## Which fal option for which workload

| Workload | Fit | Evidence from this project |
|---|---|---|
| Interactive image generation | **Queue API with polling**, or sync calls for the fastest models | Images ran in about 1 s (schnell) or 3.5 s (dev) with negligible queue time; the queue adds durability for almost no latency. |
| Video and other long jobs | **Queue API with webhooks**, saving outputs on completion | Queue waits of 43–83 s plus 14–18 s of running; polling a minute-long job wastes calls, and a webhook delivers the payload directly. |
| A product that must not fail on one model | **Model chain with fallback, cancel only while queued** | Cancelling a running request still paid for it; falling back from the queue is clean. |
| Cost-sensitive image volume | **Size under 1 MP and the cheapest model that passes review** | 1024×1024 bills as 2 MP; schnell is 1/8 the price of dev. |
| Your own model behind the same API | **fal Serverless (`fal.App`)** | Not exercised here; deploying needs approval from fal. |

## Run it

```bash
pip install -e '.[dev]'           # the gateway is standard library only; dev adds pytest
make test                         # 53 tests against a local fake of fal's API, no network, no spend
make test-offline                 # same, with only loopback networking (Linux)

export FAL_KEY=...                # never committed; see .env.example
gw estimate --chain fal-ai/flux/schnell,fal-ai/flux/dev --n 3        # live prices, worst-case spend
gw generate --prompt "..." --chain fal-ai/flux/schnell,fal-ai/flux/dev --approve-spend
gw batch    --prompts prompts.txt --chain fal-ai/flux/schnell --approve-spend
gw resume                         # after a crash: finish every unfinished job
gw settle                         # charge cancelled requests that completed anyway
gw ledger                         # cost, queue and run time per attempt
gw compare  --prompt "..." --models fal-ai/flux/schnell,fal-ai/flux/dev,fal-ai/ltx-video --approve-spend
gw compare-page --prompt "..." --models ...   # rebuild the page from stored jobs, no spend
```

(`PYTHONPATH=src` and `python -m fal_gateway.cli` if not installed.) Paid
calls are refused without `--approve-spend` or `SPEND_APPROVED=1` and stop
at `MAX_SPEND_USD` (default $5). Behind an HTTP proxy, allow
`queue.fal.run`, `api.fal.ai` and `*.fal.media`.

**Expected cost:** a schnell image $0.006, a dev image $0.05, an LTX video
$0.02 at the sizes above. Everything in this README cost $0.468.

## What I would change at larger scale

- **Worker pool on a shared database.** SQLite and one process are enough to
  prove the state machine; many workers need Postgres with
  `SELECT ... FOR UPDATE SKIP LOCKED` leases so two workers never follow the
  same job.
- **Webhooks by default for video,** with signature verification and
  deduplication on `request_id`, and polling only as a sweeper for missed
  deliveries.
- **Hedging instead of cancelling.** For latency-critical images, start a
  second, cheaper model after a short delay and keep whichever finishes
  first, budgeting the extra cost explicitly rather than paying for it by
  accident.
- **Output lifecycle control.** Set `X-Fal-Object-Lifecycle-Preference` to a
  short expiry once files are saved, and store outputs in the application's
  own bucket.
- **Reconcile with billing data.** Compare the ledger with fal's usage API
  per day to catch pricing changes and billing-unit surprises like the
  megapixel rounding above.

## Layout

```
src/fal_gateway/
  jobstore.py        SQLite state machine, attempts, files, events
  gateway.py         submit, follow, fallback, reconcile, settle, ledger
  client.py          fal queue and platform API client (standard library HTTP)
  adapters/          base types, FLUX schnell/dev, LTX-Video
  compare.py, cli.py
  common/            budget guard, cost, metrics, report helpers, HTTP client
fakes/fal_queue.py   fake of fal's queue, cancel, pricing and request-history APIs
tests/               state machine, adapters (recorded responses), gateway, crash recovery, compare
results/published/   comparison page, gallery images and video previews
NOTES.md             documentation review, open questions, findings per milestone
```

## Reproducing and publishing

All numbers are measurements of these runs on 2026-12-02, not general claims
about fal. Prompts and seeds are in this README; prices are from fal's
pricing API on that date. fal's terms (updated 2026-09-08) have no
benchmarking clause, but Section 7(a) treats non-public information about the
service's performance as confidential; review before publishing new results.

## License

MIT

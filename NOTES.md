# Engineering notes

Open questions, assumptions and differences between the platform docs and the
original plan. Unconfirmed facts are marked **TODO** and kept as config.

## Platform documentation review (read 2026-12-02)

Sources: [queue API](https://fal.ai/docs/model-endpoints/queue),
[platform APIs](https://fal.ai/docs/api-reference/platform-apis),
[model pricing](https://fal.ai/docs/platform-apis/v1/models/pricing),
[requests by endpoint](https://fal.ai/docs/platform-apis/v1/models/requests/by-endpoint),
[media expiration](https://fal.ai/docs/documentation/model-apis/media-expiration),
[FLUX schnell API](https://fal.ai/models/fal-ai/flux/schnell/api).

### Confirmed

| Topic | What the docs say | Where it lives in code |
|---|---|---|
| Submit | `POST https://queue.fal.run/{endpoint_id}`, model input as JSON body, `Authorization: Key $FAL_KEY`; returns `request_id`, `status_url`, `response_url`, `cancel_url`, `queue_position` | `client.submit` |
| Status | `GET .../requests/{id}/status`: `IN_QUEUE` (with `queue_position`), `IN_PROGRESS`, `COMPLETED` (with `metrics.inference_time`, and `error` / `error_type` on failure) | `gateway._follow` |
| URLs | Status/result/cancel URLs use only `owner/app`, not the endpoint path; the endpoint-path form returns 405. Use the URLs from the submit response | stored per attempt; the fake enforces the 405 |
| Cancel | `PUT .../cancel`: 200 `OK` (removed from queue), 202 `CANCELLATION_REQUESTED` (running; may still complete), 400 `ALREADY_COMPLETED`, 404 `NOT_FOUND` | `client.cancel`; outcome recorded on the attempt |
| Webhooks | `?fal_webhook=<url>` on submit; POST with `request_id`, `gateway_request_id`, `status` (`OK`/`ERROR`), `payload`; may be retried, so dedupe on `request_id` | `webhook_inbox` keyed by request ID |
| Pricing | `GET https://api.fal.ai/v1/models/pricing?endpoint_id=...` → `unit_price`, `unit`, `currency` | `gateway._price`; cost only when `unit` matches the adapter's unit |
| Request listing | `GET https://api.fal.ai/v1/models/requests/by-endpoint?endpoint_id=&start=&expand=payloads` → `request_id`, `sent_at`, `started_at`, `ended_at`, `duration`, `json_input` | crash reconciliation |
| Output retention | Generated media is on the fal CDN, public by URL, kept at least 7 days by default; per-request control with `X-Fal-Object-Lifecycle-Preference` | outputs downloaded and hashed before a job is marked succeeded |

### Mismatches with the original plan

- **No idempotency key on submit.** The queue API has no client-supplied
  idempotency header. Duplicate-free retries are therefore the gateway's job:
  the `submitting` state is committed before the HTTP call, and after a crash
  a `submitting` job is reconciled against the request-listing API (matching
  the exact model input) before anything is resubmitted.
- **Reconciliation depends on the listing being current.** If a just-sent
  request is not yet visible in the listing, the gateway would wrongly
  requeue it. Mitigation: `reconcile_checks` (3) spaced `reconcile_wait_s`
  apart. **TODO** measure listing lag in M2/M3.
- **Request listing has no cost per request.** Cost comes from unit price ×
  units counted by the adapter. **TODO** confirm whether failed or cancelled
  runs are billed; the ledger records them with no cost and says so.
- **Billing unit.** FLUX schnell and dev are listed per megapixel, rounded
  up (third-party price trackers and fal model pages, checked 2026-12-02),
  while the pricing API example shows `image`. Adapters count either unit.
  **TODO** confirm the rounding granularity against a real invoice; a
  1024x1024 image is 1.05 MP and may bill as 2.
- The pricing API's `unit` can be a compute unit for some models; the
  gateway records "unknown" rather than guess if the unit does not match.

## Hosts a cloud runner needs

`queue.fal.run`, `api.fal.ai` (pricing and request listing), and the CDN
hosts that serve outputs (`*.fal.media`). As of 2026-12-02 the workspace
proxy allowed `queue.fal.run` but not `api.fal.ai` or `*.fal.media`.

## Test double

`fakes/fal_queue.py` implements the documented queue, cancel, pricing and
request-listing shapes with per-endpoint queue time, run time, failure and
slow rates, and counts accepted submissions (what a provider would bill).
`tests/fixtures/flux_*_recorded.json` are real responses recorded on
2026-12-02 from test prompts, with URLs replaced; they hold no account or
request identifiers.

## M2 results (2026-12-02)

- **Status endpoint returns 202** while a request is queued or running and
  200 once completed. The first real run treated 202 as an error and the
  process crashed with one job in `submitting`. On resume, reconciliation
  found no matching request and resubmitted it; fal's request history
  confirmed exactly 3 schnell requests, all owned by attempts. Fixed: 202 is
  accepted, and persistent HTTP errors while following a job become a
  labelled failure instead of a crash.
- **Pricing API**: `fal-ai/flux/schnell` $0.003 and `fal-ai/flux/dev` $0.025
  per `megapixels`. 1024x1024 (1.05 MP) is counted as 2 MP under the
  round-up rule, so the ledger shows $0.006 and $0.05 per image. **TODO**
  confirm against billed usage: `GET /v1/models/usage` needs a key with the
  BILLING preset (this key returned 403).
- **fal-side timing** from request history: schnell queue 0.03–0.04 s, run
  0.81–1.17 s; dev queue about 0.04 s, run 3.7–3.8 s. History lags completion
  by a few seconds, so timing is backfilled after each batch.
- Spend: $0.168 by the ledger (6 images).

## M3 results (2026-12-02)

- **Cancelling a running request does not stop it.** Three `fal-ai/flux/dev`
  requests were cancelled at a 2 s budget while `IN_PROGRESS`; fal answered
  `CANCELLATION_REQUESTED`, and request history shows all three completed
  (HTTP 200, about 3.6 s, images produced). They are assumed billed. Two
  changes followed: `settle` looks up how each cancelled attempt ended and
  charges the ledger if it completed ($0.15 here); and by default the latency
  budget now triggers fallback only while a request is still `IN_QUEUE`,
  where a cancel is clean (`OK`). `--cancel-running` restores the old
  behaviour, knowing it may pay twice.
- **Crash recovery on real requests.** A 6-job batch was SIGKILLed 1.6 s in,
  with all six `running` on fal. `resume` finished all six. fal's request
  history shows exactly 6 requests for the 6 prompts, each owned by one
  attempt.
- **Video.** `fal-ai/ltx-video` ($0.02 per video, unit `videos`): 42.8 s in
  queue, 14.0 s running; output a 5.04 s, 768x512, 24 fps H.264 MP4
  (831 KB). Queue time dominated, likely a cold start; one sample.
- Ledger total after M3: $0.392 over 20 attempts (13 images delivered, 3
  images paid for but discarded after cancel, 1 video).

## M4 (2026-12-02)

- Compare mode, one prompt across three models: schnell 1.08 s run,
  $0.006; dev 3.53 s, $0.05; LTX-Video 83.5 s queue + 18.3 s run, $0.02.
  The page is rebuilt from the job store with `gw compare-page`.
- README media are web copies: 512 px JPEGs and a 320 px, 8 fps GIF that
  links to the MP4 (GitHub does not play repository MP4s inline).
- fal terms (updated 2026-09-08): no benchmarking clause. Section 7(a)
  counts non-public information about the service's performance as
  confidential; the README frames results as measurements of these runs.
  Review before making the repository public.
- Serverless `fal.App` deploy skipped (needs approval from fal).
- Final ledger: $0.468 over 23 attempts, 19 jobs succeeded.

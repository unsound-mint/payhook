# payhook

A payments service in Go that takes payment requests from merchants, receives signed status webhooks from payment providers, and notifies merchants reliably. It is built around the failure cases that make payment integrations hard: retries, duplicates, out-of-order events and crashes between steps.

![ci](https://github.com/unsound-mint/payhook/actions/workflows/ci.yml/badge.svg)

```mermaid
flowchart LR
    M[Merchant] -- "POST /v1/payments<br/>Idempotency-Key" --> API
    P[Payment provider] -- "signed webhook" --> API
    API -- "one transaction:<br/>status + outbox row" --> PG[(PostgreSQL)]
    R[relay] -- "poll outbox<br/>FOR UPDATE SKIP LOCKED" --> PG
    R -- "publish, Nats-Msg-Id" --> N[[NATS JetStream]]
    N --> W[worker]
    W -- "dedupe, retry with backoff,<br/>dead letters" --> PG
    W -- "signed callback" --> M
```

Three binaries from one codebase: **api** (REST + webhooks), **relay** (outbox → NATS), **worker** (NATS → merchant callbacks). Each exposes Prometheus metrics on its own port (`METRICS_ADDR`, default `:9100` / `:9101` / `:9102`), separate from the public API. Runs with Docker Compose, on Kubernetes (Helm chart), and on AWS ([payhook-infra](https://github.com/unsound-mint/payhook-infra), Terraform).

## What it handles

| Problem | How |
|---|---|
| Merchant retries `POST /payments` after a timeout | `Idempotency-Key` + unique `(merchant_id, idempotency_key)`. Same key and body → the original payment (200). Same key, different body → 422. |
| Provider delivers the same webhook twice, or 30 times at once | Primary key on `(provider, event_id)` inside the same transaction as the status change; the payment row is locked `FOR UPDATE`. Tested with 30 concurrent deliveries, duplicates of one `succeeded` event racing `failed` events → exactly one status change, one outbox row. |
| Webhooks arrive out of order (`failed` after `succeeded`) | Explicit state machine (`pending → succeeded/failed/canceled`, `succeeded → refunded`). Invalid transitions are recorded and acknowledged with 200, so the provider stops retrying, but never applied. |
| Forged or replayed webhooks | HMAC-SHA256 over `timestamp.body`, constant-time comparison, 5-minute tolerance window. |
| Crash between "update DB" and "publish event" | Transactional outbox: the event is written in the same transaction as the change; the relay publishes it afterwards. Several relays can run in parallel (`SKIP LOCKED`). |
| Relay publishes but crashes before marking the row | JetStream dedupe window keyed on the outbox id (`Nats-Msg-Id`), plus consumer-side dedupe. |
| Merchant endpoint is down | Retries with growing delays (1s, 5s, 30s, 2m, 10m) via `NakWithDelay`; after the last attempt the message goes to `dead_letters` with the merchant's last error instead of retrying forever. Attempts are counted in PostgreSQL, so redeliveries caused by our own failures (database down, shutdown) don't use them up. Callbacks are signed so merchants can verify them. |
| One merchant's server hangs | A worker handles up to 256 events at once but sends at most 10 callbacks at a time to one merchant. Events over that go back to the broker without using up an attempt, spaced at the rate the merchant is answering. Events waiting for a retry don't count against a broker limit, so a large backlog for one merchant doesn't stop the others. |
| Merchant points `callback_url` at our internal network (SSRF) | `https` only, no literal internal IPs or `localhost` at creation; at connect time the resolved IP is checked again (loopback, private, link-local/metadata, CGNAT are refused), redirects are not followed, no proxy from the environment. `PAYHOOK_ALLOW_PRIVATE_CALLBACKS=true` lifts this for local runs and tests. |
| Deploys | Graceful shutdown: the API lets in-flight requests finish (up to 15 s); the worker stops fetching and finishes the callbacks in progress (up to 12 s, within the 30 s grace period), and anything left unacknowledged is redelivered and deduplicated. `/healthz` and `/readyz`, migrations guarded by an advisory lock so replicas can start together. |

## Run it

```sh
docker compose up -d --build          # postgres, nats, api, relay, worker, prometheus
make demo                             # create a payment, send a signed webhook, read it back
```

If port 8080 is taken: `API_PORT=18080 docker compose up -d` and `make demo API_PORT=18080`.

```sh
# create a payment (amount in minor units)
curl -X POST localhost:8080/v1/payments \
  -H 'Idempotency-Key: order-42' \
  -d '{"merchant_id":"shop-1","amount":1500000,"currency":"KZT","callback_url":"https://example.com/hook"}'

# simulate the provider
go run ./cmd/sendwebhook -payment <id> -type payment.succeeded
```

Prometheus is on `localhost:9090`; useful series: `payhook_webhooks_total` by outcome, `payhook_outbox_backlog`, `payhook_notifier_deliveries_total` by result, `payhook_http_request_duration_seconds` per route.

## Kubernetes

`deploy/helm/payhook` is a Helm chart with one Deployment per component (same image, different command):

- readiness and liveness probes, `preStop` sleep and graceful shutdown, `maxUnavailable: 0` rolling updates;
- HPA for the API, PodDisruptionBudget, topology spread across nodes;
- non-root, read-only root filesystem, all capabilities dropped, seccomp `RuntimeDefault`;
- secrets from the chart or an `existingSecret` (e.g. synced from AWS Secrets Manager); pods roll automatically when the chart-managed secret changes, while changes to an `existingSecret` need a restart (or a reloader);
- optional Ingress and Prometheus Operator `ServiceMonitor`;
- `helm test` smoke test.

```sh
deploy/kind/up.sh            # kind cluster + NATS (official chart) + Postgres + payhook, then helm test
deploy/kind/rollout-load.sh  # rolling restart of the API under load, prints total/failed requests
deploy/kind/down.sh
```

CI runs `up.sh` (install + `helm test`) on every push. `rollout-load.sh` is not part of CI: it runs a client pod that creates payments (a new idempotency key per request, 4 parallel loops) for 45 s while `kubectl rollout restart` replaces every API pod. A manual run on a laptop kind cluster (2026-10-29): **15,064 requests, 0 failed**.

## Tests

```sh
make test     # unit + end-to-end, race detector on
```

The end-to-end tests start real PostgreSQL and NATS with testcontainers and run the API, relay and worker together:

- full lifecycle: idempotent create, webhook applied, redelivery ignored, out-of-order event rejected, merchant callback that fails once and then succeeds, with exactly one accepted callback;
- 30 concurrent webhooks for one payment, redeliveries of one `succeeded` event racing distinct `failed` events → exactly one status change, the payment ends in the winner's status, one outbox row;
- 20 concurrent creates with the same idempotency key → one payment, one 201;
- a merchant that never accepts → one dead letter with the merchant's error after the last attempt, also when the first dead-letter writes fail, and no callbacks after the last attempt;
- a database outage longer than all retries together → no attempt is used up, the callback goes out once the database is back;
- shutdown during callbacks → all of them complete and are recorded before the worker exits, no new ones start, and the next worker delivers the rest once;
- 300 events for a merchant whose server hangs, queued ahead of 10 for a healthy one → the healthy callbacks arrive within 3 s;
- 1,100 failed callbacks waiting for their next attempt → another merchant's callback still goes out;
- 200 events for one merchant → at most 10 callbacks at once, each event delivered once, no attempt used up by waiting;
- a success and a refund of the same payment queued back to back → delivered in that order;
- an outbox row that isn't a valid event is set aside without blocking the rows behind it;
- bad signature → 401.

## Load test

`loadtest/payments.js` (k6): 200 iterations/s for 30 seconds, each a payment creation with a new idempotency key plus a read of it; ~2% of iterations instead resend the VU's last request and must get the original payment back (200).

```sh
k6 run loadtest/payments.js
# without k6 installed:
docker run --rm -i --network host grafana/k6:1.3.0 run - < loadtest/payments.js
```

On a laptop with everything in Docker Compose (2026-10-29): 12,002 requests, 0 errors, 139 replays (2.3%), p95 3.3 ms for creates.

## Layout

```
cmd/api, cmd/relay, cmd/worker   entry points
cmd/sendwebhook                  signed test webhooks
internal/payment                 domain, state machine, PostgreSQL store
internal/webhook                 HMAC signing and verification
internal/outbox                  outbox relay
internal/notifier                consumer, retries, dead letters
internal/broker                  JetStream setup and publishing
internal/httpapi                 routes, handlers, metrics middleware
internal/db                      pool and embedded migrations
e2e                              testcontainers end-to-end tests
deploy/helm/payhook              Helm chart
deploy/kind                      local Kubernetes setup (also used in CI)
```

## Known limitations

- Event order is not guaranteed end to end. The relay publishes in outbox order, but parallel relays, broker redeliveries callback retries and waiting for a free callback slot can deliver a later event before an earlier one. (One worker does keep the events of a payment in order as long as none of these happens.) Merchants should compare event `id`s (numeric strings) per payment (status changes of one payment are serialised, so its ids increase in order) or `occurred_at`, and treat the payment's current status as the source of truth.

- The limit is per merchant, not per misbehaviour: about 25 merchants hanging at the same time can fill one worker, and the others then wait for callbacks to time out (5 s each). More worker replicas raise that number. The limit also applies per worker, so a merchant can see up to 10 callbacks at once from each replica.

- Upgrading workers from a version without the per-merchant limit: old workers set the NATS consumer's `MaxAckPending` to 1000 when they start, new ones set it to unlimited, and the last one to start wins. Restart the workers once after the rollout, as below, if an old pod restarted during it.

- Upgrading workers from a version before `delivery_attempts` (migration 0003): old workers set the NATS consumer's `MaxDeliver` to 6 when they start, new ones set it to unlimited, and the last one to start wins. With `MaxDeliver` 6 a message that hits database errors on its 6th delivery is never redelivered. After the rollout, if an old worker pod restarted during it, restart the workers once (`kubectl rollout restart deploy/<release>-worker`).

## Trade-offs and next steps

- The relay polls every 200 ms. `LISTEN/NOTIFY` or logical replication (Debezium) would cut latency; polling is simpler and good enough here.
- Delivery to merchants is at least once; merchants dedupe on the event `id`.
- One shared callback secret; per-merchant secrets and a merchants table are the obvious next step.
- No authentication on the merchant API yet (would be API keys per merchant).

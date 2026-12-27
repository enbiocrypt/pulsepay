# Architecture

One image, three containers: `api` (HTTP, dashboard, mock receiver), `worker` (transfers, batches) and `webhooks` (sender). PostgreSQL holds the data **and** the queues; Redis is only a cache. Connections: 10 + 3 + 3 of 25. Diagrams: [README](README.md#how-it-works).

## Key decisions

- **Postgres is the queue.** Each payment is one row. A job takes up to 1,000 waiting rows (`SKIP LOCKED`), moves the money and updates their status in one commit.
- **Money.** Whole cents. Accounts are locked in id order, so opposing transfers cannot deadlock. A `CHECK` stops negative balances. Payments the wallet cannot cover become `FAILED`.
- **Transfers are async**: 202, then `GET /transfers/:id`. Requests within 10 ms share an insert; with 2,000 waiting, the API replies 503.
- **Batches.** The CSV is streamed to disk, saved in 64 KB chunks, then paid once the whole file is saved, so the newest row wins. A newer row for a settled payment is reported as `ALREADY_SETTLED`. Batches take turns, one per tenant at a time.
- **Idempotency.** Unique keys plus a payload hash; `(tenant_id, external_ref)` identifies a payment.
- **Webhooks.** Events are saved in the same commit as the change. Each tenant has 25 slots. After 3 attempts (5s timeout) the event is stored for replay. Five failures in a row pause the tenant for 30s. Delivery is at least once: events carry a `version`, so receivers ignore old ones.
- **Reads.** Payouts page by id, so new rows cannot shift pages. Analytics is cached for 5s and refreshed by one request.

## Assumptions

One wallet per tenant pays its batches. The recipient bears the 1% fee, rounded to the cent. Transfers are free and can go between any two accounts except escrow. Analytics counts payouts only. Our transfer target is 1,000/s.

## Measured under the container limits

500k rows saved and paid in 2–2.5 minutes, transfers settling in about 0.1s meanwhile. 1,000 transfers/s accepted (median reply 20 ms, or 220 ms while webhooks drain). Webhooks: about 400/s for one tenant, so a full batch's 1M events take 40 minutes.

## If a worker is force-killed

Its open transaction is undone and its locks released. The rows are still waiting, and a half-saved CSV resumes from `byte_offset`, which moves in the same commit as the rows. Webhooks being sent become due again after 30s and may arrive twice.

## What breaks first at 100×

1. Webhook sending: add senders, then a broker such as Kafka.
2. Postgres writes: partition `webhook_events` and `payouts`, then shard by tenant.
3. The single escrow row: split it into several accounts.
4. Analytics: totals per minute instead of a 24-hour scan.
5. The upload volume, tied to one machine: use S3.

## Missing for now

- **Authentication.** Any caller can act as any tenant. Before production: an API key per tenant, and transfers only from accounts the caller owns.
- No ledger table; `transfers` and `payouts` are the history. Old events and keys are never deleted. Webhook URLs come from the seed data.

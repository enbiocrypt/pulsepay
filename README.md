# PulsePay

Multi-tenant bulk payouts with signed webhooks. TypeScript on Node 24, PostgreSQL, Redis, React.

```sh
docker compose up --build     # then open http://localhost:3000
docker compose down -v        # stop and delete all data
```

Design decisions, assumptions and trade-offs: [ARCHITECTURE.md](ARCHITECTURE.md).

## How it works

![Architecture: containers and how data moves between them](docs/architecture.png)

The "signed POST" arrow goes to the mock receiver, which stands in for the tenants' own servers.

What happens to an uploaded CSV:

![What happens to an uploaded CSV, from upload to webhook](docs/batch-flow.png)

(Diagram sources: `docs/*.mmd`, in Mermaid.)

Each step in a loop is one commit. If a container is killed, its open commit is undone and the work is picked up again, so nothing is paid twice.

## Usage

These commands are for bash. On Windows, use Git Bash, the dashboard, or a client such as Postman.

**Demo accounts.** Recipients are accounts 1001–2000 and start with $0.

| Tenant | Wallet account | Starts with |
| --- | --- | --- |
| 1 Acme | 101 | $100,000,000 |
| 2 Globex | 102 | $100,000,000 |
| 3 Initech | 103 | $1,000, so it is easy to run out of funds |

**1. Send a transfer.** It replies `PENDING`; a moment later the result is ready. Transfers have no fee.

```sh
curl localhost:3000/transfers -H "Idempotency-Key: transfer-1" -H "Content-Type: application/json" \
  -d '{"from_account_id":101,"to_account_id":102,"amount_cents":500}'

curl localhost:3000/transfers/1
```

**2. Pay in bulk.** Use *Batch upload* in the dashboard, or:

```sh
cat > small.csv <<'EOF'
external_ref,recipient_account_id,amount_cents,updated_at
INV-001,1001,2000,2026-01-01T00:00:00Z
INV-002,1002,4000,2026-01-01T00:00:00Z
INV-003,1003,-5,2026-01-01T00:00:00Z
EOF

curl localhost:3000/tenants/1/payout-batches -H "Idempotency-Key: batch-1" -F file=@small.csv
curl localhost:3000/tenants/1/payout-batches               # progress
curl localhost:3000/tenants/1/payout-batches/1/errors.csv  # INV-003 is rejected
curl localhost:3000/tenants/1/payments                     # fee_cents and received_cents per payment
```

`external_ref` is the tenant's own ID for a payment. Upload it again with a newer `updated_at` to correct a payment that has not been settled.

**3. Watch webhooks fail and recover.** In the dashboard, set the mock endpoint to **500 Error** and upload a CSV with a new `external_ref`. After 3 attempts the event is listed under *Failed events*. Set the endpoint back to **200 OK** and click **Replay**.

**4. Kill a worker mid-job.** Docker restarts it and it carries on.

```sh
docker compose exec worker pkill -9 node     # or: webhooks
```

**5. Tests and tools.** These need Node 24+ and `npm install`.

```sh
npm run generate-csv      # payouts.csv: 500,000 rows with duplicate, stale and malformed ones
npm test                  # end-to-end tests, about 5 minutes; kills containers and adds test tenants
npm run load:transfers    # 1,000 transfers per second for 20 seconds
```

### Idempotency-Key

Required on `POST /transfers` and on uploads. Create one random key per payment and reuse it only to retry that payment.

| Request | Reply |
| --- | --- |
| Same key, same payload | The original reply; nothing is paid again |
| Same key, different payload | 409 |
| No key | 400 |

## Endpoints

| Endpoint | Purpose |
| --- | --- |
| `POST /transfers` | Start a transfer, replies 202. Needs `Idempotency-Key` |
| `GET /transfers/:id` | Its result: `PENDING`, `SETTLED` or `FAILED` |
| `POST /tenants/:id/payout-batches` | Upload a CSV, as `text/csv` or multipart. Needs `Idempotency-Key` |
| `GET /tenants/:id/payout-batches[/:batchId]` | Progress |
| `GET /tenants/:id/payout-batches/:batchId/errors.csv` | Error report |
| `GET /tenants/:id/payouts?limit=&cursor=` | Payouts, newest first |
| `GET /tenants/:id/payments?limit=&cursor=` | Payouts and transfers in one list, each with a `type` |
| `GET /tenants/:id/analytics` | Last 24 hours |
| `GET /tenants/:id/webhooks` | Latencies, waiting and failed events |
| `POST /tenants/:id/webhook-events/:eventId/replay` | Send a failed event again |
| `POST /mock-webhook/:id`, `PUT /mock-webhook/:id/mode` | Mock receiver; mode is `200`, `500` or `delay` |
| `GET /system-balance`, `GET /tenants` | Total funds; tenants and their balances |

## Code

| File | Contents |
| --- | --- |
| `src/api.ts`, `src/worker.ts`, `src/webhooks.ts` | Start-up files of the three containers; `webhooks.ts` is also the sender |
| `src/transfers.ts` | Saving and settling transfers |
| `src/batches.ts`, `src/csv.ts` | Upload, saving and paying batches; reading the CSV |
| `src/money.ts` | Locking accounts and moving money |
| `src/payouts.ts` | Payouts and payments lists, analytics |
| `src/webhook-routes.ts`, `src/mock-receiver.ts`, `src/stress.ts` | Webhook status and replay, mock endpoint, stress buttons |
| `migrations/`, `web/`, `scripts/` | Schema and demo data, dashboard, tests and tools |

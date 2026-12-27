// Webhook sender. Separate container, so a slow endpoint can never hold up payments.
//
// Each tenant has its own slots, so a slow endpoint only fills its own. Taking an event moves its
// next_attempt_at 30s ahead: if this process dies, the event becomes due again and is resent.
// So an event can arrive twice; receivers tell by its id and version.
import { pool, redis, runLoops, sign, sleep, tx } from './shared.ts'

const SLOTS = 25 // per tenant
const TIMEOUT_MS = 5000
const MAX_ATTEMPTS = 3
const RECLAIM_SECONDS = 30
// Circuit breaker: after 5 failures in a row pause the tenant for 30s, then try a single event.
const BREAKER_FAILURES = 5
const BREAKER_PAUSE_SECONDS = 30
const MAX_AGE = '24 hours' // events for an endpoint that stays down give up after this

type Event = {
  id: number; tenant_id: number; type: string; payload: object; attempts: number; created_at: Date
  webhook_url: string; webhook_secret: string
}
type Result = { event: Event; code: number | null; error: string | null; latencyMs: number }

const inFlight = new Map<number, number>()
const busy = (tenantId: number) => inFlight.get(tenantId) ?? 0
let results: Result[] = []

async function send(event: Event) {
  const body = JSON.stringify({ id: event.id, type: event.type, created_at: event.created_at, data: event.payload })
  const timestamp = String(Math.floor(Date.now() / 1000))
  const started = performance.now()
  let code: number | null = null
  let error: string | null = null
  try {
    const res = await fetch(event.webhook_url, {
      method: 'POST', body, redirect: 'manual', signal: AbortSignal.timeout(TIMEOUT_MS),
      headers: {
        'content-type': 'application/json',
        'x-pulsepay-signature': `t=${timestamp},v1=${sign(event.webhook_secret, timestamp, body)}`,
      },
    })
    code = res.status
    if (!res.ok) error = `HTTP ${code}`
    if (res.body) for await (const _ of res.body) { /* read to the end so the connection is reused */ }
  } catch (err) {
    const { name, message, cause } = err as Error & { cause?: { code?: string } }
    error = name === 'TimeoutError' ? `Timeout after ${TIMEOUT_MS / 1000}s` : cause?.code ?? message
  }
  results.push({ event, code, error, latencyMs: Math.round(performance.now() - started) })
  inFlight.set(event.tenant_id, busy(event.tenant_id) - 1)
}

/** Writes everything that finished since the last round in one commit. */
async function saveResults() {
  if (!results.length) return
  const done = results
  results = []

  // Per tenant: failures since its last success, and whether there was a success at all
  const streaks = new Map<number, { failures: number; hadSuccess: boolean }>()
  for (const { event, error } of done) {
    const s = streaks.get(event.tenant_id) ?? { failures: 0, hadSuccess: false }
    streaks.set(event.tenant_id, error ? { ...s, failures: s.failures + 1 } : { failures: 0, hadSuccess: true })
  }
  try {
    await tx(async (c) => {
      // Retry after about 2s, then 4s. `attempts` must match, in case the event was taken again meanwhile.
      await c.query(`
        UPDATE webhook_events e SET last_error = r.error,
          status = CASE WHEN r.error IS NULL THEN 'DELIVERED'
            WHEN e.attempts >= ${MAX_ATTEMPTS} THEN 'DEAD' ELSE 'PENDING' END,
          next_attempt_at = now() + power(2, e.attempts) * (0.75 + random() / 2) * interval '1 second'
        FROM unnest($1::bigint[], $2::int[], $3::text[]) r (id, attempts, error)
        WHERE e.id = r.id AND e.status = 'PENDING' AND e.attempts = r.attempts`,
        [done.map((r) => r.event.id), done.map((r) => r.event.attempts), done.map((r) => r.error)])

      // Any success closes the breaker. Otherwise failures add up, and at 5 the tenant is paused.
      const { rows: paused } = await c.query<{ tenant_id: number }>(`
        WITH now_failing AS (
          SELECT r.id, r.failures + CASE WHEN r.had_success THEN 0 ELSE COALESCE(b.failures, 0) END AS failures
          FROM unnest($1::bigint[], $2::int[], $3::bool[]) r (id, failures, had_success)
          LEFT JOIN webhook_breakers b ON b.tenant_id = r.id
        ), saved AS (
          INSERT INTO webhook_breakers AS b (tenant_id, failures, paused_until)
          SELECT id, failures,
            CASE WHEN failures >= ${BREAKER_FAILURES} THEN now() + interval '${BREAKER_PAUSE_SECONDS} seconds' END
          FROM now_failing ORDER BY id
          ON CONFLICT (tenant_id) DO UPDATE SET failures = EXCLUDED.failures, paused_until = EXCLUDED.paused_until
          WHERE b.failures > 0 OR EXCLUDED.failures > 0
          RETURNING tenant_id, paused_until
        )
        SELECT tenant_id FROM saved WHERE paused_until IS NOT NULL`,
        [[...streaks.keys()], [...streaks.values()].map((s) => s.failures), [...streaks.values()].map((s) => s.hadSuccess)])

      // A paused tenant hardly uses up attempts, so its old events expire by age instead.
      if (paused.length) {
        await c.query(`
          UPDATE webhook_events SET status = 'DEAD', last_error = COALESCE(last_error, 'Expired while endpoint was down')
          WHERE id = ANY (ARRAY(
            SELECT e.id FROM unnest($1::bigint[]) t (id) CROSS JOIN LATERAL (
              SELECT id, created_at FROM webhook_events
              WHERE tenant_id = t.id AND status = 'PENDING' ORDER BY next_attempt_at LIMIT 1000
            ) e WHERE e.created_at < now() - interval '${MAX_AGE}'))`, [paused.map((p) => p.tenant_id)])
      }
    })
  } catch (err) {
    results.unshift(...done) // save them next round
    throw err
  }

  // The last 100 deliveries per tenant, only for the dashboard
  const p = redis.pipeline()
  for (const { event, code, error, latencyMs } of done) {
    const key = `deliveries:${event.tenant_id}`
    p.lpush(key, JSON.stringify({
      event_id: event.id, type: event.type, attempt: event.attempts, code, error, latency_ms: latencyMs,
    }))
    p.ltrim(key, 0, 99)
  }
  await p.exec().catch(() => {})
}

async function sendWebhooks() {
  await saveResults()

  const { rows: tenants } = await pool.query<{ id: number; failures: number; paused: boolean }>(`
    SELECT t.id, COALESCE(b.failures, 0) AS failures, COALESCE(b.paused_until > now(), false) AS paused
    FROM tenants t LEFT JOIN webhook_breakers b ON b.tenant_id = t.id`)
  const free = tenants.map(({ id, failures, paused }) => {
    if (paused) return { id, slots: 0 }
    if (failures >= BREAKER_FAILURES) return { id, slots: busy(id) ? 0 : 1 } // pause over: test with one event
    return { id, slots: SLOTS - busy(id) }
  }).filter((t) => t.slots > 0)

  // `= ANY(ARRAY(...))`, not a join: Postgres cannot estimate `LIMIT f.slots`, and with a large
  // backlog it would read the whole table on every round.
  const { rows: events } = await pool.query<Event>(`
    UPDATE webhook_events e
    SET attempts = attempts + 1, next_attempt_at = now() + interval '${RECLAIM_SECONDS} seconds'
    FROM tenants t
    WHERE t.id = e.tenant_id AND e.id = ANY (ARRAY(
      SELECT due.id FROM unnest($1::bigint[], $2::int[]) f (tenant_id, slots) CROSS JOIN LATERAL (
        SELECT id FROM webhook_events
        WHERE tenant_id = f.tenant_id AND status = 'PENDING' AND next_attempt_at <= now()
        ORDER BY next_attempt_at LIMIT f.slots FOR UPDATE SKIP LOCKED
      ) due))
    RETURNING e.id, e.tenant_id, e.type, e.payload, e.attempts, e.created_at, t.webhook_url, t.webhook_secret`,
    [free.map((t) => t.id), free.map((t) => t.slots)])

  for (const event of events) {
    inFlight.set(event.tenant_id, busy(event.tenant_id) + 1)
    void send(event)
  }
  const working = events.length > 0 || [...inFlight.values()].some((n) => n > 0)
  if (working) await sleep(events.length ? 20 : 50) // let deliveries finish, then refill their slots
  return working
}

await runLoops({ webhooks: sendWebhooks })

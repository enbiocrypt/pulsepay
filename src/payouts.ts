import type { FastifyInstance } from 'fastify'
import { getTenantId, httpError, log, pool, redis, sleep, toId } from './shared.ts'

const FRESH_MS = 5000
const KEEP_SECONDS = 60
const LOCK_MS = 10_000

function pageSize(limit = '50') {
  const n = toId(limit)
  if (n < 1 || n > 500) throw httpError(400, 'limit must be between 1 and 500')
  return n
}

export function payoutRoutes(app: FastifyInstance) {
  // Newest first, continuing below the last id seen. Ids never change and new payouts only appear
  // above, so a running batch cannot repeat, skip or shift rows on the following pages.
  app.get<{ Params: { id: string }; Querystring: { cursor?: string; limit?: string } }>(
    '/tenants/:id/payouts', { logLevel: 'warn' }, async (req) => {
      const limit = pageSize(req.query.limit)
      const cursor = req.query.cursor === undefined ? Number.MAX_SAFE_INTEGER : toId(req.query.cursor)
      if (!cursor) throw httpError(400, 'Invalid cursor')
      const { rows } = await pool.query(`
        SELECT id, external_ref, recipient_account_id, amount_cents, fee_cents,
          CASE WHEN status = 'SETTLED' THEN amount_cents - fee_cents END AS received_cents, status, failure_reason,
          updated_at, created_at, processed_at
        FROM payouts WHERE tenant_id = $1 AND id < $2 ORDER BY id DESC LIMIT $3`,
        [await getTenantId(req), cursor, limit + 1]) // one extra row tells us if there is a next page
      const data = rows.slice(0, limit)
      return { data, next_cursor: rows.length > limit ? data.at(-1).id : null }
    })

  // Everything in and out of the tenant's wallet: bulk payouts and transfers in one list, newest first.
  // Each kind keeps its own position in the cursor ("<payout id>.<transfer id>"), so the same
  // guarantee holds as above: new payments never shift, repeat or hide rows.
  app.get<{ Params: { id: string }; Querystring: { cursor?: string; limit?: string } }>(
    '/tenants/:id/payments', { logLevel: 'warn' }, async (req) => {
      const limit = pageSize(req.query.limit)
      const max = Number.MAX_SAFE_INTEGER
      const cursor = /^(\d{1,16})\.(\d{1,16})$/.exec(req.query.cursor ?? `${max}.${max}`)
      if (!cursor) throw httpError(400, 'Invalid cursor')
      let [payoutId, transferId] = [Number(cursor[1]), Number(cursor[2])]
      const tenantId = await getTenantId(req)

      const [{ rows: payouts }, { rows: transfers }] = await Promise.all([
        pool.query(`
          SELECT 'BULK' AS type, p.id, p.external_ref, t.account_id AS from_account_id,
            p.recipient_account_id AS to_account_id, p.amount_cents, p.fee_cents,
            CASE WHEN p.status = 'SETTLED' THEN p.amount_cents - p.fee_cents END AS received_cents,
            p.status, p.failure_reason, p.created_at
          FROM payouts p JOIN tenants t ON t.id = p.tenant_id
          WHERE p.tenant_id = $1 AND p.id < $2 ORDER BY p.id DESC LIMIT $3`, [tenantId, payoutId, limit + 1]),
        pool.query(`
          WITH wallet AS (SELECT account_id AS id FROM tenants WHERE id = $1),
          ids AS (
            (SELECT id FROM transfers WHERE from_account_id = (SELECT id FROM wallet) AND id < $2 ORDER BY id DESC LIMIT $3)
            UNION ALL
            (SELECT id FROM transfers WHERE to_account_id = (SELECT id FROM wallet) AND id < $2 ORDER BY id DESC LIMIT $3)
          )
          SELECT 'TRANSFER' AS type, id, NULL AS external_ref, from_account_id, to_account_id, amount_cents,
            0 AS fee_cents, CASE WHEN status = 'SETTLED' THEN amount_cents END AS received_cents,
            status, failure_reason, created_at
          FROM transfers WHERE id IN (SELECT id FROM ids) ORDER BY id DESC LIMIT $3`, [tenantId, transferId, limit + 1]),
      ])

      const data = []
      while (data.length < limit && (payouts.length || transfers.length)) {
        const fromPayouts = !transfers.length || (payouts.length && payouts[0].created_at >= transfers[0].created_at)
        const row = (fromPayouts ? payouts : transfers).shift()
        if (fromPayouts) payoutId = row.id
        else transferId = row.id
        data.push(row)
      }
      const more = payouts.length + transfers.length > 0
      return { data, next_cursor: more ? `${payoutId}.${transferId}` : null }
    })

  app.get<{ Params: { id: string } }>('/tenants/:id/analytics', { logLevel: 'warn' }, async (req) => {
    const data = await getAnalytics(toId(req.params.id))
    if (!data) throw httpError(404, 'Tenant not found')
    return data
  })
}

// ------------------------------------------------------------------ analytics

type Cached = { data: object; fresh_until: number }
export const stats = { analyticsQueries: 0 }
const refreshing = new Map<number, Promise<object | undefined>>()
const keyOf = (tenantId: number) => `analytics:${tenantId}`

/**
 * However many users refresh, Postgres gets about one query per tenant every 5 seconds.
 * An outdated result is returned at once while a single request refreshes it in the background.
 */
async function getAnalytics(tenantId: number) {
  const cached = await readCache(tenantId)
  if (cached && Date.now() < cached.fresh_until) return cached.data
  let refresh = refreshing.get(tenantId) // shared by every request in this process
  if (!refresh) {
    refresh = refreshAnalytics(tenantId).finally(() => refreshing.delete(tenantId))
    refreshing.set(tenantId, refresh)
  }
  if (!cached) return refresh
  refresh.catch((err) => log.error({ err }, 'analytics refresh failed'))
  return cached.data
}

async function readCache(tenantId: number): Promise<Cached | null> {
  const text = await redis.get(keyOf(tenantId)).catch(() => null)
  return text ? JSON.parse(text) : null
}

async function refreshAnalytics(tenantId: number) {
  const lock = `${keyOf(tenantId)}:lock`
  // The lock is for several API containers. If Redis is down, just ask Postgres.
  const locked = await redis.set(lock, '1', 'PX', LOCK_MS, 'NX').catch(() => 'OK')
  if (!locked) {
    for (const end = Date.now() + LOCK_MS; Date.now() < end; await sleep(50)) {
      const cached = await readCache(tenantId)
      if (cached && Date.now() < cached.fresh_until) return cached.data
    }
  }
  try {
    const data = await queryAnalytics(tenantId)
    if (data) {
      const value: Cached = { data, fresh_until: Date.now() + FRESH_MS }
      await redis.set(keyOf(tenantId), JSON.stringify(value), 'EX', KEEP_SECONDS).catch(() => {})
    }
    return data
  } finally {
    await redis.del(lock).catch(() => {})
  }
}

async function queryAnalytics(tenantId: number): Promise<object | undefined> {
  stats.analyticsQueries++
  const { rows } = await pool.query(`
    WITH per_recipient AS (
      SELECT recipient_account_id,
        COALESCE(SUM(amount_cents) FILTER (WHERE status = 'SETTLED'), 0)::bigint AS volume_cents,
        COUNT(*) FILTER (WHERE status = 'SETTLED') AS settled,
        COUNT(*) FILTER (WHERE status = 'FAILED') AS failed
      FROM payouts
      WHERE tenant_id = $1 AND processed_at > now() - interval '24 hours'
      GROUP BY recipient_account_id
    )
    SELECT COALESCE(SUM(volume_cents), 0)::bigint AS total_volume_cents,
      COALESCE(SUM(settled), 0)::bigint AS settled_count,
      COALESCE(SUM(failed), 0)::bigint AS failed_count,
      COALESCE(SUM(failed) / NULLIF(SUM(settled + failed), 0), 0)::float AS failure_rate,
      COALESCE((SELECT json_agg(t) FROM (
        SELECT recipient_account_id, volume_cents, settled AS payouts FROM per_recipient
        WHERE settled > 0 ORDER BY volume_cents DESC, recipient_account_id LIMIT 10) t), '[]') AS top_recipients,
      now() AS generated_at
    FROM per_recipient
    HAVING EXISTS (SELECT 1 FROM tenants WHERE id = $1)`, [tenantId])
  return rows[0]
}

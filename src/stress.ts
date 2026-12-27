// The dashboard's stress buttons. They run here because browsers open only about 6 connections per host.
// app.inject() goes through the whole request path without using the network.
import { randomUUID } from 'node:crypto'
import type { FastifyInstance } from 'fastify'
import { stats } from './payouts.ts'
import { percentile, pool, redis, sleep, toId } from './shared.ts'

const total = async () => (await pool.query('SELECT SUM(balance_cents)::bigint AS cents FROM accounts')).rows[0].cents

export function stressRoutes(app: FastifyInstance) {
  app.post('/stress/transfers', async () => {
    const [a, b] = (await pool.query('SELECT account_id FROM tenants ORDER BY id LIMIT 2')).rows.map((r) => r.account_id)
    const before = await total()
    const started = performance.now()
    const replies = await Promise.all(Array.from({ length: 50 }, (_, i) => app.inject({
      method: 'POST', url: '/transfers', headers: { 'idempotency-key': randomUUID() },
      payload: { from_account_id: i % 2 ? a : b, to_account_id: i % 2 ? b : a, amount_cents: 100 },
    })))
    const ids = replies.filter((r) => r.statusCode === 202).map((r) => r.json().id)
    let counts: Record<string, number> = {}
    for (const end = Date.now() + 15_000; Date.now() < end; await sleep(50)) {
      const { rows } = await pool.query(
        'SELECT status, COUNT(*) AS n FROM transfers WHERE id = ANY($1::bigint[]) GROUP BY status', [ids])
      counts = Object.fromEntries(rows.map((r) => [r.status, r.n]))
      if (!counts.PENDING) break
    }
    return {
      accepted: ids.length, settled: counts.SETTLED ?? 0, failed: counts.FAILED ?? 0, pending: counts.PENDING ?? 0,
      duration_ms: Math.round(performance.now() - started), total_before_cents: before, total_after_cents: await total(),
    }
  })

  app.post<{ Querystring: { tenant?: string } }>('/stress/analytics', async (req) => {
    const url = `/tenants/${toId(req.query.tenant ?? '1')}/analytics`
    const queriesBefore = stats.analyticsQueries
    const latencies: number[] = []
    const codes = await Promise.all(Array.from({ length: 100 }, async () => {
      const started = performance.now()
      const { statusCode } = await app.inject(url)
      latencies.push(Math.round(performance.now() - started))
      return statusCode
    }))
    return {
      succeeded: codes.filter((c) => c === 200).length, database_queries: stats.analyticsQueries - queriesBefore,
      p50_ms: percentile(latencies, 0.5), p95_ms: percentile(latencies, 0.95),
    }
  })

  app.post('/stress/webhooks', async () => {
    const [slow, healthy] = (await pool.query('SELECT id, name FROM tenants ORDER BY id LIMIT 2')).rows
    await redis.mset(`mock-mode:${slow.id}`, 'delay', `mock-mode:${healthy.id}`, '200')
    await pool.query(`
      INSERT INTO webhook_events (tenant_id, type, payload)
      SELECT t, 'test.burst', jsonb_build_object('n', n) FROM unnest($1::bigint[]) t, generate_series(1, 200) n`,
      [[slow.id, healthy.id]])
    return { slow_tenant: slow.name, healthy_tenant: healthy.name, events_each: 200 }
  })
}

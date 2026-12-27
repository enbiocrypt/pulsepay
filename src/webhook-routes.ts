import type { FastifyInstance } from 'fastify'
import { getTenantId, httpError, percentile, pool, redis, toId } from './shared.ts'

export function webhookRoutes(app: FastifyInstance) {
  app.get('/tenants/:id/webhooks', { logLevel: 'warn' }, async (req) => {
    const id = await getTenantId(req)
    const [mode, samples, breaker, pending, failed] = await Promise.all([
      redis.get(`mock-mode:${id}`).catch(() => null),
      redis.lrange(`deliveries:${id}`, 0, 99).catch(() => []),
      pool.query('SELECT paused_until FROM webhook_breakers WHERE tenant_id = $1 AND paused_until > now()', [id]),
      pool.query(`SELECT COUNT(*) AS n FROM (
        SELECT 1 FROM webhook_events WHERE tenant_id = $1 AND status = 'PENDING' LIMIT 10000) x`, [id]),
      pool.query(`SELECT id, type, payload, last_error, created_at FROM webhook_events
        WHERE tenant_id = $1 AND status = 'DEAD' ORDER BY id DESC LIMIT 50`, [id]),
    ])
    const recent = samples.map((s) => JSON.parse(s))
    const latencies = recent.map((r) => r.latency_ms)
    return {
      mode: mode ?? '200',
      paused_until: breaker.rows[0]?.paused_until ?? null,
      pending: pending.rows[0].n, // counted up to 10,000
      p50_ms: percentile(latencies, 0.5), p95_ms: percentile(latencies, 0.95),
      recent: recent.slice(0, 10),
      failed: failed.rows,
    }
  })

  app.post<{ Params: { id: string; eventId: string } }>('/tenants/:id/webhook-events/:eventId/replay', async (req) => {
    const id = await getTenantId(req)
    // Only failed events qualify, so clicking twice sends once. The payload is the original snapshot,
    // so replaying an old event cannot change the payout or hide a newer state.
    const { rowCount } = await pool.query(`
      UPDATE webhook_events SET status = 'PENDING', attempts = 0, next_attempt_at = now()
      WHERE id = $1 AND tenant_id = $2 AND status = 'DEAD'`, [toId(req.params.eventId), id])
    if (!rowCount) throw httpError(404, 'No failed event with this id')
    // Someone asked for it now, so do not wait for the pause to end. Still tests with one event first.
    await pool.query('UPDATE webhook_breakers SET paused_until = NULL WHERE tenant_id = $1', [id])
    return { status: 'PENDING' }
  })
}

// Stands in for the tenants' own servers.
import { timingSafeEqual } from 'node:crypto'
import type { FastifyInstance } from 'fastify'
import { getTenantId, httpError, pool, redis, sign, sleep, toId } from './shared.ts'

export function mockReceiverRoutes(app: FastifyInstance) {
  app.put<{ Body: { mode: string } }>('/mock-webhook/:id/mode', {
    schema: { body: { type: 'object', required: ['mode'], properties: { mode: { enum: ['200', '500', 'delay'] } } } },
  }, async (req) => {
    await redis.set(`mock-mode:${await getTenantId(req)}`, req.body.mode)
    return { mode: req.body.mode }
  })

  app.register(async (scope) => {
    // The signature covers the exact bytes, so keep the body as text.
    scope.removeContentTypeParser('application/json')
    scope.addContentTypeParser('application/json', { parseAs: 'string' }, (_req, body, done) => done(null, body))

    scope.post<{ Params: { id: string }; Body: string }>('/mock-webhook/:id', { logLevel: 'error' }, async (req, reply) => {
      const { rows: [tenant] } = await pool.query<{ id: number; webhook_secret: string }>(
        'SELECT id, webhook_secret FROM tenants WHERE id = $1', [toId(req.params.id)])
      if (!tenant) throw httpError(404, 'Tenant not found')
      const [, time, signature] =
        /^t=(\d+),v1=([0-9a-f]{64})$/.exec(String(req.headers['x-pulsepay-signature'])) ?? []
      if (!time || !signature
        || !timingSafeEqual(Buffer.from(signature), Buffer.from(sign(tenant.webhook_secret, time, req.body)))) {
        throw httpError(401, 'Bad signature')
      }

      const mode = await redis.get(`mock-mode:${tenant.id}`).catch(() => null)
      if (mode === '500') return reply.code(500).send({ error: 'Simulated failure' })
      if (mode === 'delay') await sleep(10_000)

      // Webhooks can be late, repeated or out of order: apply one only if it is newer than what we have.
      const { data } = JSON.parse(req.body)
      if (!data.payout_id) return { applied: false }
      const { rowCount } = await pool.query(`
        INSERT INTO mock_receiver_payouts AS m VALUES ($1, $2, $3, $4)
        ON CONFLICT (tenant_id, payout_id) DO UPDATE SET version = EXCLUDED.version, status = EXCLUDED.status
        WHERE m.version < EXCLUDED.version`, [tenant.id, data.payout_id, data.version, data.status])
      return { applied: rowCount === 1 }
    })
  })
}

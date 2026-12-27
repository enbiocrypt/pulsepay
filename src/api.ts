import { existsSync } from 'node:fs'
import { mkdir } from 'node:fs/promises'
import { resolve } from 'node:path'
import fastifyStatic from '@fastify/static'
import Fastify, { type FastifyBaseLogger, type FastifyError } from 'fastify'
import { batchRoutes, removeAbandonedUploads } from './batches.ts'
import { mockReceiverRoutes } from './mock-receiver.ts'
import { payoutRoutes } from './payouts.ts'
import { DATA_DIR, log, migrate, pool, redis } from './shared.ts'
import { stressRoutes } from './stress.ts'
import { transferRoutes } from './transfers.ts'
import { webhookRoutes } from './webhook-routes.ts'

const app = Fastify({
  loggerInstance: log as FastifyBaseLogger,
  ajv: { customOptions: { coerceTypes: false } }, // "5" is not a number
})

// Every error has the shape { error }. Unexpected ones are logged, not shown to the client.
app.setErrorHandler((err: FastifyError, req, reply) => {
  const code = err.statusCode ?? 500
  if (code === 500) req.log.error({ err }, 'request failed')
  return reply.code(code).send({ error: code === 500 ? 'Internal error' : err.message })
})

app.get('/health', { logLevel: 'warn' }, async () => {
  await Promise.all([pool.query('SELECT 1'), redis.ping()])
  return { ok: true }
})

// One statement sees one moment in time, so this is exact even while money is moving.
app.get('/system-balance', { logLevel: 'warn' }, async () => (await pool.query(`
  SELECT SUM(balance_cents)::bigint AS total_cents, SUM(opening_balance_cents)::bigint AS expected_cents,
    SUM(balance_cents) FILTER (WHERE kind = 'platform_fee_escrow')::bigint AS escrow_cents
  FROM accounts`)).rows[0])

app.get('/tenants', { logLevel: 'warn' }, async () => (await pool.query(`
  SELECT t.id, t.name, a.balance_cents FROM tenants t JOIN accounts a ON a.id = t.account_id ORDER BY t.id`)).rows)

transferRoutes(app)
await batchRoutes(app)
payoutRoutes(app)
webhookRoutes(app)
mockReceiverRoutes(app)
stressRoutes(app)
if (existsSync('web/dist')) app.register(fastifyStatic, { root: resolve('web/dist'), logLevel: 'warn' })

await mkdir(DATA_DIR, { recursive: true })
await migrate()
await removeAbandonedUploads()
await app.listen({ host: '0.0.0.0', port: 3000 })

for (const s of ['SIGTERM', 'SIGINT'] as const) {
  process.once(s, async () => {
    await app.close()
    process.exit(0)
  })
}

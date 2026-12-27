import { createHmac } from 'node:crypto'
import { readdir, readFile } from 'node:fs/promises'
import type { FastifyRequest } from 'fastify'
import { Redis } from 'ioredis'
import pg from 'pg'
import { pino } from 'pino'

export const log = pino({ base: { service: process.env.SERVICE ?? 'pulsepay' } })

export const DATA_DIR = process.env.DATA_DIR ?? './data'

// bigint -> number. Safe: ids and cents stay far below 2^53.
pg.types.setTypeParser(pg.types.builtins.INT8, Number)

export const pool = new pg.Pool({
  connectionString: process.env.DATABASE_URL,
  max: Number(process.env.PG_POOL ?? 3), // api 10 + worker 3 + webhooks 3 = 16 of 25
})
pool.on('error', (err) => log.error({ err }, 'idle postgres connection failed'))

export const redis = new Redis(process.env.REDIS_URL ?? 'redis://localhost:6379', {
  maxRetriesPerRequest: 1,
  commandTimeout: 1000, // a stuck Redis must not hang requests
})
redis.on('error', (err) => log.warn({ err: err.message }, 'redis error'))

export const httpError = (statusCode: number, message: string) => Object.assign(new Error(message), { statusCode })

export function idempotencyKey(req: FastifyRequest) {
  const key = req.headers['idempotency-key']
  if (typeof key !== 'string' || !key || key.length > 255) {
    throw httpError(400, 'Idempotency-Key header is required (max 255 characters)')
  }
  return key
}

export async function getTenantId(req: FastifyRequest) {
  const { id } = req.params as { id: string }
  const { rows } = await pool.query<{ id: number }>('SELECT id FROM tenants WHERE id = $1', [toId(id)])
  if (!rows[0]) throw httpError(404, 'Tenant not found')
  return rows[0].id
}

/** Reads an id from the URL. Anything that is not one becomes 0, which never exists. */
export const toId = (s: string) => (/^\d{1,15}$/.test(s) ? Number(s) : 0)

/** Webhook signature. Covers the send time and the exact body. */
export const sign = (secret: string, timestamp: string, body: string) =>
  createHmac('sha256', secret).update(`${timestamp}.${body}`).digest('hex')

export function percentile(values: number[], p: number) {
  return values.length ? values.toSorted((a, b) => a - b)[Math.ceil(p * values.length) - 1]! : null
}

/** Runs `fn` in one transaction: everything commits, or nothing does. */
export async function tx<T>(fn: (c: pg.PoolClient) => Promise<T>): Promise<T> {
  const c = await pool.connect()
  let broken: Error | undefined
  try {
    await c.query('BEGIN')
    const result = await fn(c)
    await c.query('COMMIT')
    return result
  } catch (err) {
    await c.query('ROLLBACK').catch((e) => { broken = e })
    throw err
  } finally {
    c.release(broken)
  }
}

/** Applies new files in migrations/ in name order. The lock lets only one process do it. */
export async function migrate() {
  await tx(async (c) => {
    await c.query('SELECT pg_advisory_xact_lock(1)')
    await c.query('CREATE TABLE IF NOT EXISTS schema_migrations (name text PRIMARY KEY)')
    for (const name of (await readdir('migrations')).sort()) {
      const done = await c.query('SELECT 1 FROM schema_migrations WHERE name = $1', [name])
      if (done.rowCount) continue
      const sql = await readFile(`migrations/${name}`, 'utf8')
      await c.query(sql.replaceAll('{{WEBHOOK_BASE_URL}}', process.env.WEBHOOK_BASE_URL ?? 'http://localhost:3000'))
      await c.query('INSERT INTO schema_migrations VALUES ($1)', [name])
      log.info({ name }, 'migration applied')
    }
  })
}

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms))

/**
 * Runs jobs until the container is stopped. Each loop calls its function again and again:
 * at once if it returns true (more work may be waiting), otherwise after a short pause. Loops run side by side.
 */
export async function runLoops(loops: Record<string, () => Promise<boolean>>) {
  let stopping = false
  for (const s of ['SIGTERM', 'SIGINT'] as const) process.on(s, () => { stopping = true })

  await Promise.all(Object.entries(loops).map(async ([name, job]) => {
    log.info({ loop: name }, 'loop started')
    while (!stopping) {
      try {
        if (!(await job())) await sleep(200)
      } catch (err) {
        log.error({ err, loop: name }, 'job failed')
        await sleep(1000)
      }
    }
  }))
  await pool.end()
  redis.disconnect()
  log.info('stopped')
}

import { createHash } from 'node:crypto'
import type { FastifyInstance } from 'fastify'
import { lockBalances } from './money.ts'
import { httpError, idempotencyKey, pool, toId, tx } from './shared.ts'

const GROUP_MS = 10 // how long requests wait to share one insert
const GROUP_MAX = 500
const MAX_WAITING = 2000 // beyond this, reply 503 instead of filling memory
const JOB_SIZE = 1000

type Input = { from_account_id: number; to_account_id: number; amount_cents: number }
type Saved = { id: number; idempotency_key: string; request_hash: string; created_at: Date }
type Waiting = {
  input: Input; key: string; hash: string
  resolve: (row: Saved | undefined) => void; reject: (err: unknown) => void
}

// ------------------------------------------------------------------ saving (API)

let waiting: Waiting[] = []
let unsaved = 0
let timer: NodeJS.Timeout | undefined

/** Saves the transfer together with others that arrive in the same few milliseconds. */
function save(input: Input, key: string, hash: string) {
  return new Promise<Saved | undefined>((resolve, reject) => {
    unsaved++
    waiting.push({ input, key, hash, resolve, reject })
    if (waiting.length >= GROUP_MAX) void flush()
    else timer ??= setTimeout(flush, GROUP_MS)
  }).finally(() => { unsaved-- })
}

async function flush() {
  clearTimeout(timer)
  timer = undefined
  const group = waiting
  waiting = []
  try {
    // Repeated keys are skipped. Sorted, so two groups sharing keys cannot deadlock.
    // The joins drop unknown accounts, so one bad request cannot fail the whole group.
    const sorted = group.toSorted((a, b) => (a.key < b.key ? -1 : 1))
    await pool.query(`
      INSERT INTO transfers (from_account_id, to_account_id, amount_cents, idempotency_key, request_hash)
      SELECT r.from_id, r.to_id, r.amount, r.key, r.hash
      FROM unnest($1::bigint[], $2::bigint[], $3::bigint[], $4::text[], $5::text[])
        WITH ORDINALITY r (from_id, to_id, amount, key, hash, n)
      JOIN accounts f ON f.id = r.from_id AND f.kind <> 'platform_fee_escrow'
      JOIN accounts t ON t.id = r.to_id AND t.kind <> 'platform_fee_escrow'
      ORDER BY r.n
      ON CONFLICT (idempotency_key) DO NOTHING`,
      [sorted.map((w) => w.input.from_account_id), sorted.map((w) => w.input.to_account_id),
        sorted.map((w) => w.input.amount_cents), sorted.map((w) => w.key), sorted.map((w) => w.hash)])
    // Read back by key: finds new rows and rows saved by an earlier request alike.
    const { rows } = await pool.query<Saved>(
      'SELECT id, idempotency_key, request_hash, created_at FROM transfers WHERE idempotency_key = ANY($1::text[])',
      [group.map((w) => w.key)])
    const byKey = new Map(rows.map((r) => [r.idempotency_key, r]))
    for (const w of group) w.resolve(byKey.get(w.key))
  } catch (err) {
    for (const w of group) w.reject(err)
  }
}

export function transferRoutes(app: FastifyInstance) {
  const positiveInt = { type: 'integer', minimum: 1, maximum: 1_000_000_000_000 }

  app.post<{ Body: Input }>('/transfers', {
    logLevel: 'warn',
    schema: {
      body: {
        type: 'object',
        required: ['from_account_id', 'to_account_id', 'amount_cents'],
        properties: { from_account_id: positiveInt, to_account_id: positiveInt, amount_cents: positiveInt },
      },
    },
  }, async (req, reply) => {
    const { from_account_id, to_account_id, amount_cents } = req.body
    const key = idempotencyKey(req)
    if (from_account_id === to_account_id) throw httpError(400, 'Cannot transfer to the same account')
    if (unsaved >= MAX_WAITING) {
      reply.header('retry-after', 1)
      throw httpError(503, 'Too busy, retry with the same Idempotency-Key')
    }

    const hash = createHash('sha256').update(`${from_account_id}:${to_account_id}:${amount_cents}`).digest('hex')
    const row = await save(req.body, key, hash)
    if (row && row.request_hash !== hash) {
      throw httpError(409, 'Idempotency-Key was already used with a different payload')
    }
    if (!row) throw httpError(404, 'Account not found')
    // A retry gets this same original response, even if the transfer has settled since.
    return reply.code(202).header('location', `/transfers/${row.id}`).header('retry-after', 1).send({
      id: row.id, status: 'PENDING', from_account_id, to_account_id, amount_cents, created_at: row.created_at,
    })
  })

  app.get<{ Params: { id: string } }>('/transfers/:id', { logLevel: 'warn' }, async (req) => {
    const { rows } = await pool.query(`
      SELECT id, status, failure_reason, from_account_id, to_account_id, amount_cents, created_at, processed_at
      FROM transfers WHERE id = $1`, [toId(req.params.id)])
    if (!rows[0]) throw httpError(404, 'Transfer not found')
    return rows[0]
  })
}

// ------------------------------------------------------------------ settling (worker)

/** Takes up to 1,000 PENDING transfers and settles them in one commit. Returns true if more may be waiting. */
export async function settleTransfers() {
  return tx(async (c) => {
    // SKIP LOCKED: other workers take different rows. A crash releases them, still PENDING.
    const { rows } = await c.query<Input & { id: number }>(`
      SELECT id, from_account_id, to_account_id, amount_cents FROM transfers
      WHERE status = 'PENDING' ORDER BY id LIMIT ${JOB_SIZE} FOR UPDATE SKIP LOCKED`)
    if (!rows.length) return false

    const balances = await lockBalances(c, [...new Set(rows.flatMap((t) => [t.from_account_id, t.to_account_id]))])
    const settled = rows.map((t) => {
      if (!balances.canPay(t.from_account_id, t.amount_cents)) return false
      balances.move(t.from_account_id, t.to_account_id, t.amount_cents)
      return true
    })
    await balances.save()
    await c.query(`
      UPDATE transfers t SET processed_at = now(),
        status = CASE WHEN r.settled THEN 'SETTLED' ELSE 'FAILED' END,
        failure_reason = CASE WHEN NOT r.settled THEN 'INSUFFICIENT_FUNDS' END
      FROM unnest($1::bigint[], $2::bool[]) r (id, settled) WHERE t.id = r.id`,
      [rows.map((t) => t.id), settled])
    return rows.length === JOB_SIZE
  })
}

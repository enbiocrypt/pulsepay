import { createHash, randomUUID } from 'node:crypto'
import { createWriteStream } from 'node:fs'
import { readdir, stat, unlink } from 'node:fs/promises'
import { join } from 'node:path'
import { Readable, Transform } from 'node:stream'
import { pipeline } from 'node:stream/promises'
import multipart from '@fastify/multipart'
import type { FastifyInstance, FastifyRequest } from 'fastify'
import type { PoolClient } from 'pg'
import { parseRow, readChunk, type Row, type RowError } from './csv.ts'
import { lockBalances } from './money.ts'
import { DATA_DIR, getTenantId, httpError, idempotencyKey, log, pool, toId, tx } from './shared.ts'

const MAX_ROWS = 500_000
const MAX_BYTES = 100 * 1024 * 1024
const JOB_SIZE = 1000
const MAX_ATTEMPTS = 10

// ------------------------------------------------------------------ upload and progress (API)

/** Streams the upload to disk, hashing it and counting rows on the way. Never holds it in memory. */
async function saveFile(input: Readable, path: string) {
  const hash = createHash('sha256')
  let bytes = 0
  let newlines = 0
  let lastByte = 10
  const inspect = new Transform({
    transform(chunk: Buffer, _encoding, done) {
      bytes += chunk.length
      hash.update(chunk)
      for (let i = chunk.indexOf(10); i !== -1; i = chunk.indexOf(10, i + 1)) newlines++
      lastByte = chunk[chunk.length - 1]!
      if (bytes > MAX_BYTES) done(httpError(413, 'File is larger than 100 MB'))
      else if (newlines > MAX_ROWS + 1) done(httpError(413, `At most ${MAX_ROWS} rows are allowed`))
      else done(null, chunk)
    },
  })
  await pipeline(input, inspect, createWriteStream(path))
  if (!bytes) throw httpError(400, 'CSV file is empty')
  // An estimate that assumes a header; the worker replaces it with the exact count.
  const totalRows = Math.max(0, newlines + (lastByte === 10 ? 0 : 1) - 1)
  return { hash: hash.digest('hex'), totalRows }
}

/** Removes files left behind if the API died during an upload. Runs when the API starts. */
export async function removeAbandonedUploads() {
  const { rows } = await pool.query<{ file_path: string }>(
    `SELECT file_path FROM payout_batches WHERE status IN ('SAVING', 'PAYING')`)
  const inUse = new Set(rows.map((r) => r.file_path))
  for (const name of await readdir(DATA_DIR)) {
    const path = join(DATA_DIR, name)
    const info = await stat(path).catch(() => undefined)
    if (info && !inUse.has(path) && Date.now() - info.mtimeMs > 3_600_000) await unlink(path).catch(() => {})
  }
}

const PROGRESS = `
  SELECT id, status, total_rows, rows_processed, error_count, stale_count, settled_count, failed_count, last_error,
    created_at, saved_at, finished_at,
    ROUND(rows_processed / GREATEST(0.001, EXTRACT(EPOCH FROM COALESCE(saved_at, progressed_at) - started_at)))::int
      AS rows_per_second
  FROM payout_batches WHERE tenant_id = $1`

export async function batchRoutes(app: FastifyInstance) {
  await app.register(multipart, { limits: { files: 1, fileSize: MAX_BYTES + 1 } })
  // Hand the raw CSV to the route as a stream.
  app.addContentTypeParser('text/csv', (_req, payload, done) => done(null, payload))

  app.post('/tenants/:id/payout-batches', { bodyLimit: MAX_BYTES + 1024 }, async (req, reply) => {
    const key = idempotencyKey(req)
    const tenantId = await getTenantId(req)
    const input = req.isMultipart() ? (await req.file())?.file : req.body
    if (!(input instanceof Readable)) throw httpError(415, 'Send the CSV as text/csv or as a multipart file')

    const path = join(DATA_DIR, `${randomUUID()}.csv`)
    let accepted = false
    try {
      const { hash, totalRows } = await saveFile(input, path)
      const inserted = await pool.query(`
        INSERT INTO payout_batches (tenant_id, file_path, total_rows, idempotency_key, request_hash)
        VALUES ($1, $2, $3, $4, $5) ON CONFLICT (tenant_id, idempotency_key) DO NOTHING`,
        [tenantId, path, totalRows, key, hash])
      accepted = inserted.rowCount === 1
      const { rows: [batch] } = await pool.query(
        'SELECT id, request_hash, created_at FROM payout_batches WHERE tenant_id = $1 AND idempotency_key = $2',
        [tenantId, key])
      if (batch.request_hash !== hash) {
        throw httpError(409, 'Idempotency-Key was already used with a different file')
      }
      // A retry gets this same original response, however far the batch has got since.
      return reply.code(202).header('location', `/tenants/${tenantId}/payout-batches/${batch.id}`)
        .send({ id: batch.id, status: 'SAVING', created_at: batch.created_at })
    } finally {
      if (!accepted) await unlink(path).catch(() => {})
    }
  })

  app.get('/tenants/:id/payout-batches', { logLevel: 'warn' }, async (req) =>
    (await pool.query(`${PROGRESS} ORDER BY id DESC LIMIT 10`, [await getTenantId(req)])).rows)

  async function getBatch(req: FastifyRequest) {
    const { batchId } = req.params as { batchId: string }
    const { rows } = await pool.query(`${PROGRESS} AND id = $2`,
      [await getTenantId(req), toId(batchId)])
    if (!rows[0]) throw httpError(404, 'Batch not found')
    return rows[0]
  }
  app.get('/tenants/:id/payout-batches/:batchId', { logLevel: 'warn' }, getBatch)

  app.get('/tenants/:id/payout-batches/:batchId/errors.csv', async (req, reply) => {
    const { id } = await getBatch(req)
    async function* lines() {
      yield 'row_number,reason,raw_row\n'
      for (let after = 0; ;) {
        const { rows } = await pool.query<{ row_number: number; reason: string; raw_row: string }>(`
          SELECT row_number, reason, raw_row FROM batch_errors
          WHERE batch_id = $1 AND row_number > $2 ORDER BY row_number LIMIT 5000`, [id, after])
        if (!rows.length) return
        yield rows.map((r) => `${r.row_number},${r.reason},"${r.raw_row.replaceAll('"', '""')}"\n`).join('')
        after = rows.at(-1)!.row_number
      }
    }
    return reply.type('text/csv').header('content-disposition', `attachment; filename="batch-${id}-errors.csv"`)
      .send(Readable.from(lines()))
  })
}

// ------------------------------------------------------------------ saving and paying (worker)

type Batch = {
  id: number; tenant_id: number; wallet_id: number; status: 'SAVING' | 'PAYING'
  file_path: string; byte_offset: number; rows_processed: number
}

/** Adds one webhook event per row of the CTE `changed`, in the same commit as the change itself. */
const ADD_EVENTS = `
  INSERT INTO webhook_events (tenant_id, type, payload)
  SELECT tenant_id, 'payout.' || lower(status), jsonb_build_object(
    'payout_id', id, 'external_ref', external_ref, 'status', status, 'version', version,
    'recipient_account_id', recipient_account_id, 'amount_cents', amount_cents, 'fee_cents', fee_cents,
    'failure_reason', failure_reason)
  FROM changed ORDER BY id`

/** Saves or pays the next chunk of one batch, in one commit. Returns true if more may be waiting. */
export async function processBatches() {
  let batch: Batch | undefined
  try {
    const finishedFile = await tx(async (c) => {
      // The batch that waited longest goes next, so batches take turns.
      // Locking the tenant too keeps several workers from running two batches of one tenant at once.
      const { rows } = await c.query<Batch>(`
        SELECT b.*, t.account_id AS wallet_id
        FROM payout_batches b JOIN tenants t ON t.id = b.tenant_id
        WHERE b.status IN ('SAVING', 'PAYING')
        ORDER BY b.progressed_at LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED`)
      batch = rows[0]
      if (batch?.status === 'SAVING') return saveChunk(c, batch)
      if (batch?.status === 'PAYING') await payChunk(c, batch)
    })
    if (finishedFile) await unlink(finishedFile).catch(() => {})
    return !!batch
  } catch (err) {
    // The chunk was undone. Count the failure, so a broken batch gives up instead of retrying forever.
    if (batch) {
      await pool.query(`
        UPDATE payout_batches SET attempts = attempts + 1, last_error = $2, progressed_at = now(),
          status = CASE WHEN attempts + 1 >= ${MAX_ATTEMPTS} THEN 'FAILED' ELSE status END,
          finished_at = CASE WHEN attempts + 1 >= ${MAX_ATTEMPTS} THEN now() END
        WHERE id = $1`, [batch.id, String(err)])
    }
    throw err
  }
}

/** Returns the file path once the whole file is saved. */
async function saveChunk(c: PoolClient, batch: Batch) {
  const { lines, nextOffset, eof } = await readChunk(batch.file_path, batch.byte_offset)
  const errors: RowError[] = []
  const valid: Row[] = []
  lines.forEach((line, i) => {
    const row = parseRow(line, batch.rows_processed + i + 1)
    if ('reason' in row) errors.push(row)
    else valid.push(row)
  })

  const { rows: accounts } = await c.query<{ id: number }>(
    `SELECT id FROM accounts WHERE id = ANY($1::bigint[]) AND id <> $2 AND kind <> 'platform_fee_escrow'`,
    [[...new Set(valid.map((r) => r.recipient))], batch.wallet_id])
  const recipients = new Set(accounts.map((a) => a.id))

  // One upsert cannot touch the same payment twice, so keep only the newest row within this chunk.
  const newest = new Map<string, Row>()
  let stale = 0
  for (const row of valid) {
    if (!recipients.has(row.recipient)) {
      errors.push({ ...row, reason: 'UNKNOWN_RECIPIENT' })
      continue
    }
    const other = newest.get(row.ref)
    if (other) stale++
    if (!other || row.updatedAt > other.updatedAt) newest.set(row.ref, row)
  }

  // New payment: insert. Newer row for an unpaid one: overwrite. Otherwise the row is left out of `changed`.
  const rows = [...newest.values()]
  const { rows: written } = await c.query<{ external_ref: string }>(`
    WITH changed AS (
      INSERT INTO payouts (tenant_id, batch_id, external_ref, recipient_account_id, amount_cents, updated_at)
      SELECT $1, $2, * FROM unnest($3::text[], $4::bigint[], $5::bigint[], $6::timestamptz[])
      ON CONFLICT (tenant_id, external_ref) DO UPDATE SET
        batch_id = EXCLUDED.batch_id, recipient_account_id = EXCLUDED.recipient_account_id,
        amount_cents = EXCLUDED.amount_cents, updated_at = EXCLUDED.updated_at,
        status = 'CREATED', failure_reason = NULL, processed_at = NULL, version = payouts.version + 1
      WHERE payouts.updated_at < EXCLUDED.updated_at AND payouts.status <> 'SETTLED'
      RETURNING *
    ), events AS (${ADD_EVENTS})
    SELECT external_ref FROM changed`,
    [batch.tenant_id, batch.id, rows.map((r) => r.ref), rows.map((r) => r.recipient),
      rows.map((r) => r.amount), rows.map((r) => r.updatedAt.toISOString())])

  // Rows not written are either old versions (ignore) or changes to a payment already made (report).
  for (const { external_ref } of written) newest.delete(external_ref)
  if (newest.size) {
    const { rows: existing } = await c.query<{ external_ref: string; updated_at: Date }>(
      'SELECT external_ref, updated_at FROM payouts WHERE tenant_id = $1 AND external_ref = ANY($2::text[])',
      [batch.tenant_id, [...newest.keys()]])
    for (const e of existing) {
      const row = newest.get(e.external_ref)!
      if (row.updatedAt > e.updated_at) errors.push({ ...row, reason: 'ALREADY_SETTLED' })
      else stale++
    }
  }

  if (errors.length) {
    await c.query(`
      INSERT INTO batch_errors (batch_id, row_number, reason, raw_row)
      SELECT $1, * FROM unnest($2::int[], $3::text[], $4::text[])`,
      [batch.id, errors.map((e) => e.rowNumber), errors.map((e) => e.reason), errors.map((e) => e.raw)])
  }
  await c.query(`
    UPDATE payout_batches SET byte_offset = $2, rows_processed = rows_processed + $3,
      error_count = error_count + $4, stale_count = stale_count + $5,
      attempts = 0, progressed_at = now(), started_at = COALESCE(started_at, now()),
      status = CASE WHEN $6 THEN 'PAYING' ELSE status END,
      saved_at = CASE WHEN $6 THEN now() END,
      total_rows = CASE WHEN $6 THEN rows_processed + $3 ELSE total_rows END
    WHERE id = $1`, [batch.id, nextOffset, lines.length, errors.length, stale, eof])
  return eof ? batch.file_path : undefined
}

async function payChunk(c: PoolClient, batch: Batch) {
  const { rows: payouts } = await c.query<{ id: number; recipient_account_id: number; amount_cents: number }>(`
    SELECT id, recipient_account_id, amount_cents FROM payouts
    WHERE batch_id = $1 AND status = 'CREATED' ORDER BY id LIMIT ${JOB_SIZE} FOR UPDATE`, [batch.id])
  if (!payouts.length) {
    await c.query(`UPDATE payout_batches SET status = 'COMPLETED', finished_at = now() WHERE id = $1`, [batch.id])
    log.info({ batch: batch.id }, 'batch completed')
    return
  }

  const { rows: [escrow] } = await c.query<{ id: number }>(
    `SELECT id FROM accounts WHERE kind = 'platform_fee_escrow'`)
  const wallet = batch.wallet_id
  const balances = await lockBalances(c,
    [...new Set([wallet, escrow!.id, ...payouts.map((p) => p.recipient_account_id)])])
  // The wallet pays the full amount; the recipient gets it minus the 1% fee, which goes to escrow.
  const results = payouts.map((p) => {
    if (!balances.canPay(wallet, p.amount_cents)) return { id: p.id, settled: false, fee: 0 }
    const fee = Math.round(p.amount_cents / 100)
    balances.move(wallet, p.recipient_account_id, p.amount_cents - fee)
    balances.move(wallet, escrow!.id, fee)
    return { id: p.id, settled: true, fee }
  })
  await balances.save()

  await c.query(`
    WITH changed AS (
      UPDATE payouts p SET fee_cents = r.fee, version = p.version + 1, processed_at = now(),
        status = CASE WHEN r.settled THEN 'SETTLED' ELSE 'FAILED' END,
        failure_reason = CASE WHEN NOT r.settled THEN 'INSUFFICIENT_FUNDS' END
      FROM unnest($1::bigint[], $2::bool[], $3::bigint[]) r (id, settled, fee)
      WHERE p.id = r.id RETURNING p.*
    ) ${ADD_EVENTS}`, [results.map((r) => r.id), results.map((r) => r.settled), results.map((r) => r.fee)])
  const settled = results.filter((r) => r.settled).length
  await c.query(`
    UPDATE payout_batches SET settled_count = settled_count + $2, failed_count = failed_count + $3,
      attempts = 0, progressed_at = now() WHERE id = $1`, [batch.id, settled, results.length - settled])
}

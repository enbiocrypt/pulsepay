// Runs against the Docker stack: npm test
// Every test uses its own tenant, so the independent ones run side by side.
import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { describe, test } from 'node:test'
import {
  ACME_WALLET, BASE, compose, counts, csv, DAY, finished, HEADER, newTenant, payouts, processFile, progress, report,
  sql, transfer, until, upload,
} from './helpers.ts'

const totalFunds = () => sql('SELECT sum(balance_cents) FROM accounts')
const startTotal = await totalFunds()

describe('batches', { concurrency: 6 }, () => {
  test('bad uploads are rejected', async () => {
    const t = await newTenant(0)
    const row = `a,1001,100,${DAY(1)}`
    assert.equal((await upload(t.id, csv(row), null)).code, 400)
    assert.equal((await upload(987654, csv(row))).code, 404)
    assert.equal((await upload(t.id, '')).code, 400)
    assert.equal((await upload(t.id, '{}', randomUUID(), 'application/json')).code, 415)
    const tooMany = await upload(t.id, `${HEADER}\n${'x\n'.repeat(500_001)}`)
    assert.deepEqual([tooMany.code, tooMany.body.error], [413, 'At most 500000 rows are allowed'])
    assert.equal((await fetch(`${BASE}/tenants/${t.id}/payout-batches/1`)).status, 404, "another tenant's batch")
    assert.equal(await sql(`SELECT count(*) FROM payout_batches WHERE tenant_id = ${t.id}`), '0')
  })

  test('upload idempotency: retries and simultaneous copies make one batch, another file is 409', async () => {
    const t = await newTenant(10_000)
    const key = randomUUID()
    const file = csv(`a,1001,100,${DAY(1)}`)
    const all = await Promise.all(Array.from({ length: 10 }, () => upload(t.id, file, key)))
    await finished(t.id, all[0]!.body.id)
    all.push(await upload(t.id, file, key))
    assert.ok(all.every((r) => r.code === 202))
    assert.equal(new Set(all.map((r) => JSON.stringify(r.body))).size, 1, 'every reply is the original one')
    assert.equal((await upload(t.id, csv(`a,1001,101,${DAY(1)}`), key)).code, 409)
    assert.equal(await sql(`SELECT count(*) FROM payout_batches WHERE tenant_id = ${t.id}`), '1')
    assert.equal(await t.balance(), 9900)
  })

  test('bad rows go to the error report and good rows are paid', async () => {
    const t = await newTenant(1_000_000)
    const rows = [
      `ok-1,1001,1000,${DAY(1)}`, 'short,1001', `,1001,5,${DAY(1)}`, `neg,1001,-5,${DAY(1)}`, `dec,1001,1.5,${DAY(1)}`,
      `zero,1001,0,${DAY(1)}`, `text,abc,5,${DAY(1)}`, `who,888888,5,${DAY(1)}`, `self,${t.wallet},5,${DAY(1)}`,
      `escrow,999999999,5,${DAY(1)}`, 'date,1001,5,yesterday', `"open,1001,5,${DAY(1)}`, '',
      `"quoted, with ""comma""",1001,2000,${DAY(1)}`, 'no-zone,1001,3000,2026-01-01 10:00:00', 'day,1001,4000,2026-01-01',
    ]
    const b = await processFile(t.id, `\uFEFF${[HEADER, ...rows].join('\r\n')}`) // Excel style: BOM and CRLF
    assert.deepEqual(counts(b), [15, 4, 0, 11, 0])
    assert.equal(b.total_rows, 15)
    assert.deepEqual((await report(t.id, b.id)).map((l) => l.split(',').slice(0, 2).join(' ')), [
      '2 WRONG_COLUMN_COUNT', '3 INVALID_EXTERNAL_REF', '4 INVALID_AMOUNT', '5 INVALID_AMOUNT', '6 INVALID_AMOUNT',
      '7 INVALID_RECIPIENT', '8 UNKNOWN_RECIPIENT', '9 UNKNOWN_RECIPIENT', '10 UNKNOWN_RECIPIENT',
      '11 INVALID_UPDATED_AT', '12 MALFORMED_CSV'])
    assert.deepEqual(await payouts(t.id), {
      'ok-1': 'SETTLED 1000 10 v2', 'quoted, with "comma"': 'SETTLED 2000 20 v2',
      'no-zone': 'SETTLED 3000 30 v2', day: 'SETTLED 4000 40 v2',
    })
    assert.equal(await t.balance(), 990_000)
  })

  test('works without a header, and as a multipart upload', async () => {
    const t = await newTenant(10_000)
    assert.deepEqual(counts(await processFile(t.id, `external_ref_1,1001,100,${DAY(1)}\n`)), [1, 1, 0, 0, 0])
    const form = new FormData()
    form.append('file', new Blob([csv(`form,1001,100,${DAY(1)}`)]), 'payouts.csv')
    const { code, body } = await upload(t.id, form, randomUUID(), '')
    assert.equal(code, 202)
    assert.deepEqual(counts(await finished(t.id, body.id)), [1, 1, 0, 0, 0])
  })

  test('the newest row of a payment wins, near or far apart in the file', async () => {
    const t = await newTenant(100_000_000)
    const filler = Array.from({ length: 5000 }, (_, i) => `f-${i},1001,100,${DAY(1)}`)
    const b = await processFile(t.id, csv(
      `near,1001,100,${DAY(1)}`, `near,1001,300,${DAY(3)}`, `near,1001,200,${DAY(2)}`,
      `far-up,1001,100,${DAY(1)}`, `far-down,1001,900,${DAY(9)}`, ...filler,
      `far-up,1002,500,${DAY(5)}`, `far-down,1002,100,${DAY(1)}`))
    assert.deepEqual(counts(b), [5007, 5003, 0, 0, 3])
    const p = await payouts(t.id)
    // far-up was saved, overwritten, then paid once: version 3
    assert.deepEqual([p.near, p['far-up'], p['far-down']],
      ['SETTLED 300 3 v2', 'SETTLED 500 5 v3', 'SETTLED 900 9 v2'])
    assert.equal(await t.balance(), 100_000_000 - 500_000 - 1700)
  })

  test('re-uploads: old rows are ignored, changes to a settled payment are reported', async () => {
    const t = await newTenant(100_000)
    await processFile(t.id, csv(`a,1001,1000,${DAY(5)}`))
    assert.deepEqual(counts(await processFile(t.id, csv(`a,1001,1000,${DAY(5)}`))), [1, 0, 0, 0, 1])
    assert.deepEqual(counts(await processFile(t.id, csv(`a,1001,7000,${DAY(4)}`))), [1, 0, 0, 0, 1])
    const newer = await processFile(t.id, csv(`a,1001,7000,${DAY(6)}`))
    assert.deepEqual(counts(newer), [1, 0, 0, 1, 0])
    assert.deepEqual(await report(t.id, newer.id), [`1,ALREADY_SETTLED,"a,1001,7000,${DAY(6)}"`])
    assert.deepEqual(await payouts(t.id), { a: 'SETTLED 1000 10 v2' })
    assert.equal(await t.balance(), 99_000)
  })

  test('two tenants can use the same external_ref', async () => {
    const [t, u] = await Promise.all([newTenant(1000), newTenant(1000)])
    await Promise.all([processFile(t.id, csv(`INV-1,1001,100,${DAY(1)}`)), processFile(u.id, csv(`INV-1,1001,300,${DAY(1)}`))])
    assert.deepEqual([await t.balance(), await u.balance()], [900, 700])
  })

  test('out of funds: $100 pays 20+20+20+40, the 50 fails, and a newer row can retry it', async () => {
    const t = await newTenant(10_000)
    const b = await processFile(t.id, csv(...[2000, 2000, 2000, 4000, 5000].map((c, i) => `p${i + 1},100${i + 1},${c},${DAY(1)}`)))
    assert.deepEqual(counts(b), [5, 4, 1, 0, 0])
    assert.equal((await payouts(t.id)).p5, 'FAILED 5000 0 v2')
    assert.equal(await t.balance(), 0)
    await transfer(ACME_WALLET, t.wallet, 6000)
    await processFile(t.id, csv(`p5,1005,5000,${DAY(2)}`))
    assert.equal((await payouts(t.id)).p5, 'SETTLED 5000 50 v4')
    assert.equal(await t.balance(), 1000)
    // One event per state change: created, failed, created again, settled
    assert.equal(await sql(`
      SELECT string_agg(type || ':' || (payload->>'version'), ' ' ORDER BY id) FROM webhook_events
      WHERE tenant_id = ${t.id} AND payload->>'external_ref' = 'p5'`),
    'payout.created:1 payout.failed:2 payout.created:3 payout.settled:4')
  })

  test('a batch that keeps crashing is marked FAILED and does not block others', async () => {
    const [t, u] = await Promise.all([newTenant(0), newTenant(1000)])
    const id = Number(await sql(`
      INSERT INTO payout_batches (tenant_id, file_path, idempotency_key, request_hash)
      VALUES (${t.id}, '/data/missing.csv', 'k', 'h') RETURNING id`))
    assert.equal((await processFile(u.id, csv(`a,1001,100,${DAY(1)}`))).status, 'COMPLETED')
    const b = await finished(t.id, id)
    assert.equal(b.status, 'FAILED')
    assert.match(b.last_error, /ENOENT/)
  })
})

const bigFile = (n: number, ref: string, day: number, amount = 100) =>
  csv(...Array.from({ length: n }, (_, i) => `${ref}-${i},${1001 + (i % 1000)},${amount},${DAY(day)}`))

test('worker killed while saving and while paying: every payout is paid exactly once', async () => {
  const t = await newTenant(100_000_000)
  const { body } = await upload(t.id, bigFile(100_000, 'k', 1))
  for (const [status, field, max] of [['SAVING', 'rows_processed', 80_000], ['PAYING', 'settled_count', 80_000]] as const) {
    const b = await until(status, 60, async () => {
      const p = await progress(t.id, body.id)
      return p.status === status && p[field] > 0 && p
    })
    assert.ok(b[field] < max, `too late to kill during ${status}: ${b[field]}`)
    await compose('exec -T worker pkill -9 node')
  }
  assert.deepEqual(counts(await finished(t.id, body.id, 120)), [100_000, 100_000, 0, 0, 0])
  assert.equal(await t.balance(), 100_000_000 - 100_000 * 100)
  assert.equal(await sql(`SELECT count(*), count(DISTINCT payload->>'external_ref' || type) FROM webhook_events
    WHERE tenant_id = ${t.id}`), '200000|200000', 'one created and one settled event per payout')
})

test('three workers, two overlapping files for one tenant, plus another tenant and a transfer', async () => {
  const [t, u] = await Promise.all([newTenant(100_000_000), newTenant(100_000_000)])
  await compose('up -d --no-recreate --scale worker=3 worker')
  try {
    const [older, newer, other] = await Promise.all([
      upload(t.id, bigFile(20_000, 'x', 1, 100)), upload(t.id, bigFile(20_000, 'x', 2, 200)),
      upload(u.id, bigFile(20_000, 'x', 1, 100))])
    const started = Date.now()
    assert.equal((await transfer(ACME_WALLET, 1001, 1)).status, 'SETTLED')
    assert.ok(Date.now() - started < 5000, 'a transfer must not wait for the batches')
    const [a, b] = await Promise.all([
      finished(t.id, older.body.id), finished(t.id, newer.body.id), finished(u.id, other.body.id)])
    // Whichever version was paid, each payment was paid once and the wallet matches.
    assert.equal(a.settled_count + b.settled_count, 20_000)
    assert.equal(await t.balance(), 100_000_000 - Number(await sql(
      `SELECT sum(amount_cents) FROM payouts WHERE tenant_id = ${t.id} AND status = 'SETTLED'`)))
    assert.equal(await u.balance(), 100_000_000 - 20_000 * 100)
  } finally {
    await compose('up -d --no-recreate --scale worker=1 worker')
  }
})

test('the books balance', async () => {
  assert.equal(await totalFunds(), startTotal)
  assert.equal(await sql('SELECT count(*) FROM accounts WHERE balance_cents < 0'), '0')
  assert.equal(await sql(`SELECT (SELECT balance_cents FROM accounts WHERE kind = 'platform_fee_escrow') =
    (SELECT sum(fee_cents) FROM payouts WHERE status = 'SETTLED')`), 't', 'escrow holds exactly the fees')
  assert.equal(await sql(`
    WITH moves AS (
      SELECT from_account_id AS id, -amount_cents AS cents FROM transfers WHERE status = 'SETTLED'
      UNION ALL SELECT to_account_id, amount_cents FROM transfers WHERE status = 'SETTLED'
      UNION ALL SELECT recipient_account_id, amount_cents - fee_cents FROM payouts WHERE status = 'SETTLED'
      UNION ALL SELECT t.account_id, -p.amount_cents FROM payouts p JOIN tenants t ON t.id = p.tenant_id WHERE p.status = 'SETTLED'
      UNION ALL SELECT id, CASE WHEN id = 103 THEN 100000 ELSE 10000000000 END FROM accounts WHERE id IN (101, 102, 103)
    ), expected AS (SELECT id, sum(cents) AS cents FROM moves GROUP BY id)
    SELECT count(*) FROM accounts a LEFT JOIN expected e USING (id)
    WHERE a.kind <> 'platform_fee_escrow' AND a.balance_cents <> COALESCE(e.cents, 0)`), '0',
  'every balance equals its history')
  assert.equal(await compose('exec -T api ls /data'), '', 'uploaded files are cleaned up')
})

import assert from 'node:assert/strict'
import { test } from 'node:test'
import { BASE, compose, csv, DAY, finished, get, newTenant, post, processFile, progress, sql, transfer, until, upload } from './helpers.ts'

const rows = (n: number, ref: string) => csv(...Array.from({ length: n }, (_, i) => `${ref}-${i},${1001 + (i % 1000)},100,${DAY(1)}`))

test('payouts: pages while a batch is being saved, without gaps, repeats or other tenants', async () => {
  const t = await newTenant(100_000_000)
  await processFile(t.id, rows(3000, 'old'))
  const { body } = await upload(t.id, rows(40_000, 'new'))
  await until('saving to start', 20, async () => (await progress(t.id, body.id)).rows_processed > 0)
  const seen: any[] = []
  for (let cursor = ''; ;) {
    const page = await get(`/tenants/${t.id}/payouts?limit=100${cursor}`)
    seen.push(...page.data)
    if (!page.next_cursor) break
    cursor = `&cursor=${page.next_cursor}`
  }
  assert.notEqual((await progress(t.id, body.id)).status, 'COMPLETED', 'the batch must still be running')
  const refs = new Set(seen.map((p) => p.external_ref))
  assert.equal(refs.size, seen.length, 'no repeats')
  assert.equal([...refs].filter((r) => r.startsWith('old-')).length, 3000, 'no gaps')
  assert.ok(seen.every((p, i) => !i || p.id < seen[i - 1].id), 'newest first')
  await finished(t.id, body.id)
})

test('payouts: exact page boundary and bad parameters', async () => {
  const t = await newTenant(10_000)
  assert.deepEqual(await get(`/tenants/${t.id}/payouts`), { data: [], next_cursor: null })
  await processFile(t.id, rows(4, 'p'))
  const first = await get(`/tenants/${t.id}/payouts?limit=2`)
  const second = await get(`/tenants/${t.id}/payouts?limit=2&cursor=${first.next_cursor}`)
  assert.equal(second.next_cursor, null)
  assert.deepEqual([...first.data, ...second.data].map((p) => p.external_ref), ['p-3', 'p-2', 'p-1', 'p-0'])
  for (const q of ['limit=0', 'limit=501', 'limit=x', 'cursor=x', 'cursor=-1', 'cursor=']) {
    assert.equal((await fetch(`${BASE}/tenants/${t.id}/payouts?${q}`)).status, 400, q)
  }
  assert.equal((await fetch(`${BASE}/tenants/987654/payouts`)).status, 404)
})

test('payouts: show the fee and what the recipient received', async () => {
  const t = await newTenant(600)
  await processFile(t.id, csv(`paid,1001,500,${DAY(1)}`, `unpaid,1001,900,${DAY(1)}`))
  const { data } = await get(`/tenants/${t.id}/payouts`)
  assert.deepEqual(data.map((p: any) => [p.external_ref, p.amount_cents, p.fee_cents, p.received_cents]),
    [['unpaid', 900, 0, null], ['paid', 500, 5, 495]])
})

test('payments: bulk payouts and transfers in one list, paged without gaps or repeats', async () => {
  const t = await newTenant(10_000) // 1: transfer in
  await processFile(t.id, rows(5, 'one')) // 5 bulk
  const out = await transfer(t.wallet, 1001, 300)
  const failed = await transfer(t.wallet, 1001, 999_999)
  await processFile(t.id, rows(4, 'two'))
  await transfer(101, 1001, 1) // not this tenant's
  const all = (await get(`/tenants/${t.id}/payments`)).data
  assert.equal(all.map((p: any) => p.type[0]).join(''), 'BBBBTTBBBBBT')
  const { created_at, ...bulk } = all[0]
  assert.deepEqual(bulk, { type: 'BULK', id: bulk.id, external_ref: 'two-3', from_account_id: t.wallet, to_account_id: 1004,
    amount_cents: 100, fee_cents: 1, received_cents: 99, status: 'SETTLED', failure_reason: null })
  assert.deepEqual([all[4].id, all[4].status, all[4].received_cents], [failed.id, 'FAILED', null])
  assert.deepEqual([all[5].id, all[5].fee_cents, all[5].received_cents], [out.id, 0, 300])
  for (const limit of [1, 2, 5, 12]) {
    const paged = []
    for (let cursor = ''; ;) {
      const page = await get(`/tenants/${t.id}/payments?limit=${limit}${cursor}`)
      paged.push(...page.data)
      if (!page.next_cursor) break
      cursor = `&cursor=${page.next_cursor}`
    }
    assert.deepEqual(paged, all, `pages of ${limit}`)
  }
  for (const q of ['cursor=5', 'cursor=a.b', 'limit=0']) {
    assert.equal((await fetch(`${BASE}/tenants/${t.id}/payments?${q}`)).status, 400, q)
  }
})

test('analytics: volume, failure rate, top 10, and only the last 24 hours', async () => {
  const t = await newTenant(100_000)
  const pay = Array.from({ length: 12 }, (_, i) => `r-${i},${1001 + i},${(i + 1) * 100},${DAY(1)}`)
  await processFile(t.id, csv(...pay, `again,1001,5000,${DAY(1)}`, `f1,1001,900000,${DAY(1)}`, `f2,1001,900000,${DAY(1)}`, `old,1002,9000,${DAY(1)}`))
  await sql(`UPDATE payouts SET processed_at = now() - interval '25 hours' WHERE tenant_id = ${t.id} AND external_ref = 'old'`)
  const a = await get(`/tenants/${t.id}/analytics`)
  assert.deepEqual([a.total_volume_cents, a.settled_count, a.failed_count], [7800 + 5000, 13, 2])
  assert.ok(Math.abs(a.failure_rate - 2 / 15) < 1e-9)
  assert.deepEqual(a.top_recipients.map((r: any) => r.recipient_account_id),
    [1001, 1012, 1011, 1010, 1009, 1008, 1007, 1006, 1005, 1004])
  assert.deepEqual(a.top_recipients[0], { recipient_account_id: 1001, volume_cents: 5100, payouts: 2 })
  await transfer(101, t.wallet, 100)
  await processFile(t.id, csv(`later,1001,1000,${DAY(1)}`))
  await until('refreshed analytics', 15, async () => (await get(`/tenants/${t.id}/analytics`)).settled_count === 14)
  assert.equal((await fetch(`${BASE}/tenants/987654/analytics`)).status, 404)
})

test('stress: 50 opposing transfers', async () => {
  const { body } = await post('/stress/transfers')
  assert.deepEqual([body.accepted, body.settled, body.failed, body.pending], [50, 50, 0, 0])
  assert.equal(body.total_before_cents, body.total_after_cents)
})

test('stress: 100 analytics refreshes cost at most one query', async () => {
  const { body } = await post('/stress/analytics?tenant=2')
  assert.equal(body.succeeded, 100)
  assert.ok(body.database_queries <= 1, JSON.stringify(body))
  const real = await Promise.all(Array.from({ length: 100 }, () => fetch(`${BASE}/tenants/2/analytics`)))
  assert.ok(real.every((r) => r.status === 200))
})

test('Redis down: payments and analytics keep working', async () => {
  const t = await newTenant(10_000)
  await compose('stop redis')
  try {
    assert.deepEqual((await processFile(t.id, rows(5, 'r'))).settled_count, 5)
    assert.equal((await get(`/tenants/${t.id}/analytics`)).settled_count, 5)
    assert.equal((await get(`/tenants/${t.id}/webhooks`)).mode, '200')
    await until('webhooks', 40, async () =>
      (await sql(`SELECT count(*) FROM webhook_events WHERE tenant_id = ${t.id} AND status = 'DELIVERED'`)) === '10')
  } finally {
    await compose('start redis')
  }
  await until('redis back', 20, async () => (await fetch(`${BASE}/health`)).ok)
})

test('dashboard is served', async () => {
  assert.match(await (await fetch(BASE)).text(), /<div id="root">/)
})

import assert from 'node:assert/strict'
import { createHmac } from 'node:crypto'
import { describe, test } from 'node:test'
import { BASE, compose, csv, DAY, get, newTenant, post, processFile, sleep, sql, until } from './helpers.ts'

const setMode = (tenant: number, mode: string) => fetch(`${BASE}/mock-webhook/${tenant}/mode`, {
  method: 'PUT', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ mode }),
})
const hooks = (tenant: number) => get(`/tenants/${tenant}/webhooks`)
const addEvents = (tenant: number, n: number, age = '0') => sql(`
  INSERT INTO webhook_events (tenant_id, type, payload, created_at)
  SELECT ${tenant}, 'test', '{}', now() - interval '${age}' FROM generate_series(1, ${n})`)
const byStatus = async (tenant: number) => Object.fromEntries((await sql(`
  SELECT status || '=' || count(*) FROM webhook_events WHERE tenant_id = ${tenant} GROUP BY status`))
  .split('\n').filter(Boolean).map((l) => l.split('=')).map(([k, v]) => [k, Number(v)]))
const delivered = (tenant: number, n: number, seconds: number) =>
  until(`${n} deliveries to tenant ${tenant}`, seconds, async () => (await byStatus(tenant)).DELIVERED === n)
const received = (tenant: number) => sql(`
  SELECT string_agg(status || ' v' || version, ',') FROM mock_receiver_payouts WHERE tenant_id = ${tenant}`)

// Events left by earlier test tenants would compete with these for the sender's half CPU.
await sql(`DELETE FROM webhook_events WHERE status = 'PENDING' AND tenant_id > 3`)

describe('webhooks', { concurrency: 8 }, () => {
  test('each status change is delivered, and the receiver ends on the final state', async () => {
    const t = await newTenant(1000)
    await processFile(t.id, csv(`a,1001,100,${DAY(1)}`, `b,1001,5000,${DAY(1)}`))
    await delivered(t.id, 4, 20) // the receiver checks every signature, so delivered means correctly signed
    assert.deepEqual((await received(t.id)).split(',').sort(), ['FAILED v2', 'SETTLED v2'])
    const w = await hooks(t.id)
    assert.ok(w.recent.length === 4 && w.recent.every((r: any) => r.code === 200 && r.latency_ms >= 0))
    assert.ok(w.p50_ms <= w.p95_ms)
  })

  test('the receiver rejects bad signatures and ignores repeated or older states', async () => {
    const t = await newTenant(0)
    const send = async (version: number, status: string, secret = 'test', tamper = '') => {
      const body = JSON.stringify({ data: { payout_id: 7, version, status } })
      const time = String(Math.floor(Date.now() / 1000))
      const signature = createHmac('sha256', secret).update(`${time}.${body}`).digest('hex')
      const res = await fetch(`${BASE}/mock-webhook/${t.id}`, {
        method: 'POST', body: body + tamper,
        headers: { 'content-type': 'application/json', 'x-pulsepay-signature': `t=${time},v1=${signature}` },
      })
      return [res.status, (await res.json()).applied]
    }
    assert.deepEqual(await send(2, 'SETTLED'), [200, true])
    assert.deepEqual(await send(2, 'SETTLED'), [200, false])
    assert.deepEqual(await send(1, 'CREATED'), [200, false], 'a late CREATED must not replace SETTLED')
    assert.deepEqual(await send(3, 'FAILED', 'wrong secret'), [401, undefined])
    assert.deepEqual(await send(3, 'FAILED', 'test', ' '), [401, undefined])
    assert.equal(await received(t.id), 'SETTLED v2')
    const bare = await fetch(`${BASE}/mock-webhook/${t.id}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}' })
    assert.equal(bare.status, 401)
  })

  test('3 failed attempts, then stored; replay delivers once', async () => {
    const t = await newTenant(0)
    await setMode(t.id, '500')
    await addEvents(t.id, 1)
    const started = Date.now()
    const { failed: [event] } = await until('failed event', 30, async () => {
      const w = await hooks(t.id)
      return w.failed.length > 0 && w
    })
    assert.ok(Date.now() - started > 4000, 'retries must wait in between')
    assert.equal(event.last_error, 'HTTP 500')
    assert.equal(await sql(`SELECT attempts FROM webhook_events WHERE id = ${event.id}`), '3')
    await setMode(t.id, '200')
    assert.equal((await post(`/tenants/1/webhook-events/${event.id}/replay`)).code, 404, "another tenant's event")
    const replays = await Promise.all([1, 2, 3].map(() => post(`/tenants/${t.id}/webhook-events/${event.id}/replay`)))
    assert.deepEqual(replays.map((r) => r.code).sort(), [200, 404, 404])
    await delivered(t.id, 1, 10)
    assert.equal((await hooks(t.id)).failed.length, 0)
  })

  test('a 10s endpoint times out after 5s and counts as failed', async () => {
    const t = await newTenant(0)
    await setMode(t.id, 'delay')
    await addEvents(t.id, 1)
    const w = await until('failed event', 40, async () => {
      const x = await hooks(t.id)
      return x.failed.length > 0 && x
    })
    assert.equal(w.failed[0].last_error, 'Timeout after 5s')
    assert.ok(w.recent.length === 3 && w.recent.every((r: any) => r.latency_ms >= 4900 && r.latency_ms < 7000), JSON.stringify(w.recent))
  })

  test('an unreachable endpoint fails cleanly', async () => {
    const t = await newTenant(0)
    await sql(`UPDATE tenants SET webhook_url = 'http://api:3999/' WHERE id = ${t.id}`)
    await addEvents(t.id, 1)
    const w = await until('failed event', 40, async () => {
      const x = await hooks(t.id)
      return x.failed.length > 0 && x
    })
    assert.equal(w.failed[0].last_error, 'ECONNREFUSED')
  })

  test('circuit breaker: pauses a failing tenant, keeps its events, and recovers by itself', async () => {
    const t = await newTenant(0)
    await setMode(t.id, '500')
    await addEvents(t.id, 300)
    await until('pause', 15, async () => (await hooks(t.id)).paused_until)
    await sleep(3000)
    const tries = () => sql(`SELECT sum(attempts) FROM webhook_events WHERE tenant_id = ${t.id}`).then(Number)
    const early = await tries()
    assert.ok(early <= 60, `only the first round is sent, got ${early}`)
    await sleep(8000)
    assert.equal(await tries(), early, 'nothing is sent while paused')
    assert.deepEqual(await byStatus(t.id), { PENDING: 300 })
    await setMode(t.id, '200')
    await delivered(t.id, 300, 60)
    assert.equal((await hooks(t.id)).paused_until, null)
  })

  test('events older than 24 hours give up while the endpoint is down', async () => {
    const t = await newTenant(0)
    await setMode(t.id, '500')
    await addEvents(t.id, 50, '25 hours')
    await addEvents(t.id, 50)
    await until('expiry', 20, async () => (await byStatus(t.id)).DEAD === 50)
    assert.equal((await byStatus(t.id)).PENDING, 50)
  })
})

test('a slow tenant does not slow a healthy one', async () => {
  const [slow, healthy] = await Promise.all([newTenant(0), newTenant(0)])
  await setMode(slow.id, 'delay')
  await sql(`INSERT INTO webhook_events (tenant_id, type, payload)
    SELECT t, 'test', '{}' FROM unnest(ARRAY[${slow.id}, ${healthy.id}]) t, generate_series(1, 500)`)
  const started = Date.now()
  await delivered(healthy.id, 500, 30)
  console.log(`      healthy tenant: 500 events in ${Date.now() - started} ms`)
  assert.ok(Date.now() - started < 5000)
  assert.equal((await byStatus(slow.id)).DELIVERED, undefined)
})

test('sender killed mid-delivery: every event still arrives', async () => {
  const t = await newTenant(10_000_000)
  await compose('stop webhooks')
  await processFile(t.id, csv(...Array.from({ length: 4000 }, (_, i) => `k-${i},1001,100,${DAY(1)}`)))
  await compose('start webhooks')
  await until('first deliveries', 20, async () => (await byStatus(t.id)).DELIVERED > 200)
  await compose('exec -T webhooks pkill -9 node')
  assert.ok((await byStatus(t.id)).PENDING > 0, 'killed too late')
  await delivered(t.id, 8000, 90)
  assert.equal(await sql(`SELECT count(*) FROM mock_receiver_payouts
    WHERE tenant_id = ${t.id} AND status = 'SETTLED' AND version = 2`), '4000')
})

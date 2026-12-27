// Runs against the Docker stack: npm run test:transfers
import assert from 'node:assert/strict'
import { exec, execSync } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { test } from 'node:test'

const BASE = process.env.BASE_URL ?? 'http://localhost:3000'
const ACME = 101, GLOBEX = 102, ESCROW = 999999999
const compose = (args: string, input?: string) =>
  execSync(`docker compose ${args}`, { input, encoding: 'utf8', stdio: ['pipe', 'pipe', 'ignore'] }).trim()
const sql = (query: string) => compose('exec -T postgres psql -U pulsepay -qAt -v ON_ERROR_STOP=1', query)
const balance = (id: number) => Number(sql(`SELECT balance_cents FROM accounts WHERE id = ${id}`))
const total = async () => (await (await fetch(`${BASE}/system-balance`)).json()).total_cents
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms))

async function send(from: unknown, to: unknown, amount: unknown, key: string | null = randomUUID()) {
  const res = await fetch(`${BASE}/transfers`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', ...(key === null ? {} : { 'idempotency-key': key }) },
    body: JSON.stringify({ from_account_id: from, to_account_id: to, amount_cents: amount }),
  })
  return { code: res.status, body: await res.json() }
}
async function result(id: number) {
  for (let i = 0; i < 100; i++) {
    const t = await (await fetch(`${BASE}/transfers/${id}`)).json()
    if (t.status !== 'PENDING') return t
    await sleep(100)
  }
  throw new Error(`transfer ${id} did not finish`)
}
async function queueEmpty(seconds: number) {
  for (const end = Date.now() + seconds * 1000; Date.now() < end; await sleep(300)) {
    if (sql(`SELECT count(*) FROM transfers WHERE status = 'PENDING'`) === '0') return
  }
  throw new Error('queue did not drain')
}

const startTotal = await total()

test('bad requests are rejected', async () => {
  const codes = async (...calls: ReturnType<typeof send>[]) => (await Promise.all(calls)).map((r) => r.code)
  assert.deepEqual(await codes(
    send(ACME, GLOBEX, 100, null), send(ACME, GLOBEX, 0), send(ACME, GLOBEX, -5), send(ACME, GLOBEX, 1.5),
    send(ACME, GLOBEX, '100'), send(ACME, GLOBEX, undefined), send(ACME, GLOBEX, 1e15), send(ACME, ACME, 100),
  ), Array(8).fill(400))
  assert.deepEqual(await codes(send(ACME, 5, 100), send(5, ACME, 100), send(ESCROW, ACME, 100), send(ACME, ESCROW, 100)),
    Array(4).fill(404))
  for (const id of ['0', 'abc', '999999999999999', '99999999999999999999']) {
    assert.equal((await fetch(`${BASE}/transfers/${id}`)).status, 404)
  }
})

test('an unknown account does not affect requests saved in the same group', async () => {
  const all = await Promise.all(Array.from({ length: 20 }, (_, i) => send(ACME, i % 2 ? 1001 : 5, 1)))
  assert.deepEqual(all.map((r) => r.code), Array.from({ length: 20 }, (_, i) => (i % 2 ? 202 : 404)))
})

test('a transfer replies 202 PENDING, then settles and moves the exact amount', async () => {
  await queueEmpty(30)
  const [a, b] = [balance(ACME), balance(1001)]
  const { code, body } = await send(ACME, 1001, 2500)
  assert.equal(code, 202)
  assert.equal(body.status, 'PENDING')
  const t = await result(body.id)
  assert.equal(t.status, 'SETTLED')
  assert.ok(t.processed_at)
  assert.deepEqual([balance(ACME), balance(1001)], [a - 2500, b + 2500])
})

test('idempotency: same payload replays the original response, another payload is 409', async () => {
  const key = randomUUID()
  const first = await send(ACME, 1001, 300, key)
  await result(first.body.id)
  assert.deepEqual(await send(ACME, 1001, 300, key), first)
  assert.equal((await send(ACME, 1001, 301, key)).code, 409)
  assert.equal((await send(ACME, 1002, 300, key)).code, 409)
})

test('idempotency: 50 identical requests at once make one transfer', async () => {
  const key = randomUUID()
  const all = await Promise.all(Array.from({ length: 50 }, () => send(ACME, 1001, 400, key)))
  assert.ok(all.every((r) => r.code === 202 && r.body.id === all[0]!.body.id))
  assert.equal(sql(`SELECT count(*) FROM transfers WHERE idempotency_key = '${key}'`), '1')
})

test('idempotency: two payloads racing for one key, only one wins', async () => {
  const key = randomUUID()
  const all = await Promise.all(Array.from({ length: 20 }, (_, i) => send(ACME, 1001, 500 + (i % 2), key)))
  assert.deepEqual(all.map((r) => r.code).sort(), [...Array(10).fill(202), ...Array(10).fill(409)])
})

test('a wallet is never overdrawn: $10 covers exactly 10 of 25 transfers of $1', async () => {
  const wallet = Number(sql(`
    INSERT INTO accounts (id, name, kind, balance_cents)
    SELECT max(id) + 1, 'Test wallet', 'recipient', 0 FROM accounts WHERE kind <> 'platform_fee_escrow' RETURNING id`))
  await result((await send(ACME, wallet, 1000)).body.id)
  const sent = await Promise.all(Array.from({ length: 25 }, () => send(wallet, ACME, 100)))
  const done = await Promise.all(sent.map((r) => result(r.body.id)))
  assert.equal(done.filter((t) => t.status === 'SETTLED').length, 10)
  assert.equal(done.filter((t) => t.status === 'FAILED' && t.failure_reason === 'INSUFFICIENT_FUNDS').length, 15)
  assert.equal(balance(wallet), 0)
})

test('50 opposing transfers all settle without deadlock', async () => {
  const [a, b] = [balance(ACME), balance(GLOBEX)]
  const sent = await Promise.all(Array.from({ length: 50 }, (_, i) =>
    i % 2 ? send(ACME, GLOBEX, 700) : send(GLOBEX, ACME, 700)))
  const done = await Promise.all(sent.map((r) => result(r.body.id)))
  assert.ok(done.every((t) => t.status === 'SETTLED'))
  assert.deepEqual([balance(ACME), balance(GLOBEX)], [a, b])
})

/** Queues opposing 3-cent and 1-cent transfers directly in the table, so Acme must lose exactly n / 2 * 2. */
const backlog = (n: number, name: string) => sql(`
  INSERT INTO transfers (from_account_id, to_account_id, amount_cents, idempotency_key, request_hash)
  SELECT CASE WHEN i % 2 = 0 THEN ${ACME} ELSE ${GLOBEX} END, CASE WHEN i % 2 = 0 THEN ${GLOBEX} ELSE ${ACME} END,
    CASE WHEN i % 2 = 0 THEN 3 ELSE 1 END, '${name}-' || i, 'x' FROM generate_series(1, ${n}) i`)

test('worker killed three times mid-backlog: every transfer settles exactly once', async () => {
  const [a, b] = [balance(ACME), balance(GLOBEX)]
  const name = randomUUID()
  const left = () => Number(sql(`SELECT count(*) FROM transfers WHERE status = 'PENDING'`))
  backlog(150_000, name)
  let hits = 0
  for (let i = 0; i < 3; i++) {
    for (let j = 0, before = left(); j < 50 && left() === before; j++) await sleep(50) // wait until it is working
    compose('exec -T worker pkill -9 node')
    if (left() > 0) hits++
  }
  assert.equal(hits, 3, 'the worker finished too early to be killed mid-work')
  await queueEmpty(120)
  assert.equal(sql(`SELECT count(*) FROM transfers WHERE idempotency_key LIKE '${name}-%' AND status = 'SETTLED'`), '150000')
  assert.deepEqual([balance(ACME), balance(GLOBEX)], [a - 150_000, b + 150_000])
})

test('three workers share the queue without double-paying', async () => {
  compose('up -d --no-recreate --scale worker=3 worker')
  try {
    const [a, b] = [balance(ACME), balance(GLOBEX)]
    const name = randomUUID()
    backlog(60_000, name)
    await queueEmpty(90)
    assert.equal(sql(`SELECT count(*) FROM transfers WHERE idempotency_key LIKE '${name}-%' AND status = 'SETTLED'`), '60000')
    assert.deepEqual([balance(ACME), balance(GLOBEX)], [a - 60_000, b + 60_000])
  } finally {
    compose('up -d --no-recreate --scale worker=1 worker')
  }
})

/**
 * Sends 2,500 one-cent transfers from inside the Docker network and counts the replies by status code.
 * Calls onFull when 500 have been refused.
 */
function burst(name: string, onFull = () => {}): Promise<Record<string, number>> {
  const script = `
    const codes = {}, all = []
    for (let i = 0; i < 2500; i++) {
      all.push(fetch('http://api:3000/transfers', {
        method: 'POST', headers: { 'content-type': 'application/json', 'idempotency-key': '${name}-' + i },
        body: JSON.stringify({ from_account_id: ${ACME}, to_account_id: 1001, amount_cents: 1 }),
      }).then(async (r) => { await r.text(); codes[r.status] = (codes[r.status] ?? 0) + 1
        if (codes[503] === 500) console.log('FULL')
      }))
      if (i % 100 === 99) await new Promise((r) => setTimeout(r, 50))
    }
    await Promise.all(all)
    console.log(JSON.stringify(codes))`
  return new Promise((resolve, reject) => {
    // Not from the host: Docker Desktop's port forwarding resets connections beyond about 2,000.
    const child = exec('docker compose exec -T webhooks node --input-type=module -',
      (err, stdout) => (err ? reject(err) : resolve(JSON.parse(stdout.trim().split('\n').at(-1)!))))
    child.stdout!.on('data', (d) => { if (String(d).includes('FULL')) onFull() })
    child.stdin!.end(script)
  })
}

test('database freezes: extra requests get 503, and retrying with the same key pays once', async () => {
  const name = randomUUID()
  await queueEmpty(30)
  const before = balance(ACME)
  compose('pause postgres')
  let first
  try {
    // Nothing can be accepted while Postgres is frozen, so 2,000 wait and the rest are refused.
    await new Promise<void>((full) => {
      first = burst(name, full)
      setTimeout(full, 30_000)
    })
  } finally {
    compose('unpause postgres')
  }
  assert.deepEqual(await first, { 202: 2000, 503: 500 })
  assert.deepEqual(await burst(name), { 202: 2500 }) // every client retries, even those already accepted
  await queueEmpty(30)
  assert.equal(balance(ACME), before - 2500)
})

test('total funds are unchanged and no balance is negative', async () => {
  assert.equal(await total(), startTotal)
  assert.equal(sql('SELECT count(*) FROM accounts WHERE balance_cents < 0'), '0')
})

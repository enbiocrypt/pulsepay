// Shared by the tests. Everything goes through the running Docker stack.
import assert from 'node:assert/strict'
import { exec } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { promisify } from 'node:util'

export const BASE = process.env.BASE_URL ?? 'http://localhost:3000'
export const ACME_WALLET = 101
export const HEADER = 'external_ref,recipient_account_id,amount_cents,updated_at'
export const DAY = (n: number) => `2026-01-${String(n).padStart(2, '0')}T00:00:00Z`
const run = promisify(exec)
export const compose = async (args: string) => (await run(`docker compose ${args}`)).stdout.trim()
export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms))

export function sql(query: string) {
  return new Promise<string>((resolve, reject) => {
    const child = exec('docker compose exec -T postgres psql -U pulsepay -qAt -v ON_ERROR_STOP=1',
      { maxBuffer: 1e8 }, (err, out) => (err ? reject(err) : resolve(out.trim())))
    child.stdin!.end(query)
  })
}
export async function until<T>(what: string, seconds: number, fn: () => Promise<T | false>): Promise<T> {
  for (const end = Date.now() + seconds * 1000; Date.now() < end; await sleep(150)) {
    const value = await fn()
    if (value) return value
  }
  throw new Error(`timed out waiting for ${what}`)
}

export async function transfer(from: number, to: number, amount: number) {
  const res = await fetch(`${BASE}/transfers`, {
    method: 'POST', headers: { 'content-type': 'application/json', 'idempotency-key': randomUUID() },
    body: JSON.stringify({ from_account_id: from, to_account_id: to, amount_cents: amount }),
  })
  const { id } = await res.json()
  return until('transfer', 20, async () => {
    const t = await (await fetch(`${BASE}/transfers/${id}`)).json()
    return t.status !== 'PENDING' && t
  })
}
/** Creates a tenant and funds its wallet from Acme, so total funds never change. */
export async function newTenant(cents: number) {
  const id = Number(await sql(`
    BEGIN; SELECT pg_advisory_xact_lock(7) \\g /dev/null
    INSERT INTO accounts SELECT max(id) + 1, 'Test wallet', 'tenant', 0 FROM accounts WHERE kind <> 'platform_fee_escrow';
    INSERT INTO tenants (id, name, account_id, webhook_url, webhook_secret)
    SELECT t.id, 'Test', a.id, 'http://api:3000/mock-webhook/' || t.id, 'test'
    FROM (SELECT max(id) + 1 AS id FROM tenants) t,
      (SELECT max(id) AS id FROM accounts WHERE kind <> 'platform_fee_escrow') a RETURNING id; COMMIT;`))
  const wallet = Number(await sql(`SELECT account_id FROM tenants WHERE id = ${id}`))
  if (cents) await transfer(ACME_WALLET, wallet, cents)
  return { id, wallet, balance: async () => Number(await sql(`SELECT balance_cents FROM accounts WHERE id = ${wallet}`)) }
}
export async function upload(tenant: number, body: BodyInit, key: string | null = randomUUID(), type = 'text/csv') {
  const res = await fetch(`${BASE}/tenants/${tenant}/payout-batches`, {
    method: 'POST', body,
    headers: { ...(type ? { 'content-type': type } : {}), ...(key === null ? {} : { 'idempotency-key': key }) },
  })
  return { code: res.status, body: await res.json() }
}
export const csv = (...rows: string[]) => [HEADER, ...rows].join('\n')
export const progress = async (tenant: number, id: number) =>
  (await fetch(`${BASE}/tenants/${tenant}/payout-batches/${id}`)).json()
export const finished = (tenant: number, id: number, seconds = 90) => until(`batch ${id}`, seconds, async () => {
  const b = await progress(tenant, id)
  return ['COMPLETED', 'FAILED'].includes(b.status) && b
})
export async function processFile(tenant: number, body: BodyInit) {
  const { code, body: batch } = await upload(tenant, body)
  assert.equal(code, 202)
  return finished(tenant, batch.id)
}
export const counts = (b: any) => [b.rows_processed, b.settled_count, b.failed_count, b.error_count, b.stale_count]
/** ref -> "status amount fee version" */
export const payouts = async (tenant: number) => Object.fromEntries((await sql(`
  SELECT external_ref || '|' || status || ' ' || amount_cents || ' ' || fee_cents || ' v' || version
  FROM payouts WHERE tenant_id = ${tenant} ORDER BY id`)).split('\n').filter(Boolean).map((l) => l.split('|')))
export const report = async (tenant: number, id: number) =>
  (await (await fetch(`${BASE}/tenants/${tenant}/payout-batches/${id}/errors.csv`)).text()).trim().split('\n').slice(1)

export const get = async (path: string) => (await fetch(BASE + path)).json()
export const post = async (path: string) => {
  const res = await fetch(BASE + path, { method: 'POST' })
  return { code: res.status, body: await res.json() }
}

// Sends transfers at a fixed rate, whether or not earlier ones have been answered.
// Usage: node scripts/load-transfers.ts [per second = 1000] [seconds = 20]
import { randomUUID } from 'node:crypto'
import { Agent, request } from 'node:http'

const rate = Number(process.argv[2] ?? 1000)
const seconds = Number(process.argv[3] ?? 20)
const base = process.env.BASE_URL ?? 'http://localhost:3000'
const agent = new Agent({ keepAlive: true, maxSockets: 500 })
const int = (min: number, max: number) => min + Math.floor(Math.random() * (max - min + 1))
const totalCents = async () => (await (await fetch(`${base}/system-balance`)).json()).total_cents

const results: Record<string, number> = {}
const latencies: number[] = []
let lastId = 0

function send() {
  return new Promise<void>((resolve) => {
    const started = performance.now()
    const done = (result: string) => {
      results[result] = (results[result] ?? 0) + 1
      latencies.push(performance.now() - started)
      resolve()
    }
    const body = JSON.stringify({ from_account_id: int(101, 102), to_account_id: int(1001, 2000), amount_cents: int(1, 100) })
    const req = request(`${base}/transfers`, {
      method: 'POST', agent,
      headers: { 'content-type': 'application/json', 'content-length': body.length, 'idempotency-key': randomUUID() },
    }, (res) => {
      let text = ''
      res.on('data', (d) => { text += d })
      res.on('end', () => {
        if (res.statusCode === 202) lastId = Math.max(lastId, JSON.parse(text).id)
        done(String(res.statusCode))
      })
    })
    req.on('error', (err) => done((err as NodeJS.ErrnoException).code ?? err.message))
    req.end(body)
  })
}

const before = await totalCents()
const start = performance.now()
const pending: Promise<void>[] = []
while (pending.length < rate * seconds) {
  const due = Math.min(rate * seconds, ((performance.now() - start) / 1000) * rate)
  while (pending.length < due) pending.push(send())
  await new Promise((r) => setTimeout(r, 5))
}
const sentIn = (performance.now() - start) / 1000
await Promise.all(pending)
const answeredIn = (performance.now() - start) / 1000

while (lastId && (await (await fetch(`${base}/transfers/${lastId}`)).json()).status === 'PENDING') {
  await new Promise((r) => setTimeout(r, 50))
}
latencies.sort((a, b) => a - b)
const p = (q: number) => Math.round(latencies[Math.ceil(q * latencies.length) - 1]!)
console.log({
  target_per_second: rate, sent_per_second: Math.round(pending.length / sentIn), responses: results,
  answered_per_second: Math.round(pending.length / answeredIn),
  reply_ms: { p50: p(0.5), p95: p(0.95), p99: p(0.99), max: p(1) },
  last_transfer_settled_after_last_reply_ms: Math.round(performance.now() - start - answeredIn * 1000),
  total_unchanged: before === await totalCents(),
})

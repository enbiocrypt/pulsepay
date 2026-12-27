// Usage: node scripts/generate-csv.ts [rows = 500000] [file = payouts.csv]
// About 2% repeat an earlier external_ref with a newer time, 2% with an older (stale) time, 2% are malformed.
import { once } from 'node:events'
import { createWriteStream } from 'node:fs'

const rows = Number(process.argv[2] ?? 500_000)
const file = process.argv[3] ?? 'payouts.csv'
const prefix = `run${Date.now().toString(36)}` // new refs on every run

const HOUR = 3_600_000
const base = Date.now() - 24 * HOUR
const int = (min: number, max: number) => min + Math.floor(Math.random() * (max - min + 1))
const row = (n: number, time: number) =>
  `${prefix}-${n},${int(1001, 2000)},${int(100, 20_000)},${new Date(time).toISOString()}`

const malformed = [
  (n: number) => `${prefix}-bad-${n},1001,-500,2026-01-01T00:00:00Z`, // negative amount
  (n: number) => `${prefix}-bad-${n},1001,12.50,2026-01-01T00:00:00Z`, // not whole cents
  (n: number) => `${prefix}-bad-${n},888888,500,2026-01-01T00:00:00Z`, // unknown recipient
  (n: number) => `${prefix}-bad-${n},1001,500,not-a-date`,
  (n: number) => `${prefix}-bad-${n},1001`, // missing columns
  () => `,1001,500,2026-01-01T00:00:00Z`, // no reference
  (n: number) => `"${prefix}-bad-${n},1001,500,2026-01-01T00:00:00Z`, // unclosed quote
]

const out = createWriteStream(file)
out.write('external_ref,recipient_account_id,amount_cents,updated_at\n')
for (let i = 1; i <= rows; i++) {
  const kind = i > 10 ? Math.random() : 1
  let line: string
  if (kind < 0.02) line = malformed[i % malformed.length]!(i)
  else if (kind < 0.04) line = row(int(1, i - 1), base + HOUR)
  else if (kind < 0.06) line = row(int(1, i - 1), base - HOUR)
  else line = row(i, base)
  if (!out.write(line + '\n')) await once(out, 'drain')
}
out.end()
await once(out, 'finish')
console.log(`Wrote ${rows} rows to ${file}`)

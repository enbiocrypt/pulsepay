import { open } from 'node:fs/promises'
import { parse } from 'csv-parse/sync'

const HEADER = 'external_ref,recipient_account_id,amount_cents,updated_at'
const CHUNK_BYTES = 64 * 1024 // about 1,000 rows
const MAX_AMOUNT_CENTS = 1_000_000_000_000
const DATE = /^\d{4}-\d{2}-\d{2}([T ]\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}:\d{2})?)?$/

export type Row = { rowNumber: number; raw: string; ref: string; recipient: number; amount: number; updatedAt: Date }
export type RowError = { rowNumber: number; raw: string; reason: string }

/** Reads whole lines from `offset`. Only this chunk is in memory, however big the file is. */
export async function readChunk(path: string, offset: number) {
  const file = await open(path)
  try {
    const { size } = await file.stat()
    const buf = Buffer.alloc(Math.min(CHUNK_BYTES, size - offset))
    const { bytesRead } = await file.read(buf, 0, buf.length, offset)
    let end = bytesRead
    if (offset + bytesRead < size) {
      const lastNewline = buf.lastIndexOf(10, bytesRead - 1)
      // No newline in a whole chunk means the line is garbage; use it up and let validation reject it.
      if (lastNewline >= 0) end = lastNewline + 1
    }
    let text = buf.toString('utf8', 0, end).replaceAll('\0', '')
    if (offset === 0) text = text.replace(/^\uFEFF/, '')
    const lines = text.split('\n').map((l) => l.trim()).filter(Boolean)
    if (offset === 0 && lines[0]?.replace(/["\s]/g, '').toLowerCase() === HEADER) lines.shift()
    return { lines, nextOffset: offset + end, eof: offset + end >= size }
  } finally {
    await file.close()
  }
}

export function parseRow(raw: string, rowNumber: number): Row | RowError {
  const fail = (reason: string): RowError => ({ rowNumber, raw: raw.slice(0, 500), reason })
  let cols: string[]
  try {
    // Plain lines are just split; the real parser is only needed when there are quotes.
    cols = raw.includes('"') ? (parse(raw) as string[][])[0]! : raw.split(',')
  } catch {
    return fail('MALFORMED_CSV')
  }
  if (cols.length !== 4) return fail('WRONG_COLUMN_COUNT')
  const [ref, recipient, amount, date] = cols.map((c) => c.trim()) as [string, string, string, string]

  if (!ref || ref.length > 128) return fail('INVALID_EXTERNAL_REF')
  if (!/^\d{1,15}$/.test(recipient)) return fail('INVALID_RECIPIENT')
  if (!/^\d{1,15}$/.test(amount) || +amount < 1 || +amount > MAX_AMOUNT_CENTS) return fail('INVALID_AMOUNT')
  // A time without a zone is read as UTC.
  const hasZone = date.length === 10 || /(Z|[+-]\d{2}:\d{2})$/.test(date)
  const updatedAt = new Date(DATE.test(date) ? date.replace(' ', 'T') + (hasZone ? '' : 'Z') : NaN)
  if (Number.isNaN(updatedAt.getTime())) return fail('INVALID_UPDATED_AT')

  return { rowNumber, raw, ref, recipient: +recipient, amount: +amount, updatedAt }
}

import type { PoolClient } from 'pg'

/**
 * Locks accounts and lets the caller move money between them in memory, then writes each account once.
 * Always locks in id order, so two jobs touching the same accounts wait for each other
 * instead of deadlocking. (NO KEY UPDATE: does not block new transfers from being saved.)
 */
export async function lockBalances(c: PoolClient, ids: number[]) {
  const { rows } = await c.query<{ id: number; balance_cents: number }>(
    'SELECT id, balance_cents FROM accounts WHERE id = ANY($1::bigint[]) ORDER BY id FOR NO KEY UPDATE', [ids])
  const balances = new Map(rows.map((r) => [r.id, r.balance_cents]))
  const changes = new Map<number, number>()

  const add = (id: number, cents: number) => {
    balances.set(id, balances.get(id)! + cents)
    changes.set(id, (changes.get(id) ?? 0) + cents)
  }
  return {
    canPay: (id: number, cents: number) => balances.get(id)! >= cents,
    move(from: number, to: number, cents: number) {
      add(from, -cents)
      add(to, cents)
    },
    async save() {
      await c.query(`
        UPDATE accounts a SET balance_cents = a.balance_cents + d.cents
        FROM unnest($1::bigint[], $2::bigint[]) d (id, cents) WHERE a.id = d.id`,
        [[...changes.keys()], [...changes.values()]])
    },
  }
}

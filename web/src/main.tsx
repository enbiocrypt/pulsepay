import { useEffect, useRef, useState } from 'react'
import { createRoot } from 'react-dom/client'
import './style.css'

const money = (cents: number) => (cents / 100).toLocaleString('en-US', { style: 'currency', currency: 'USD' })
const count = (n: number) => n.toLocaleString('en-US')

async function api(path: string, init?: RequestInit) {
  const res = await fetch(path, init)
  const body = await res.json().catch(() => ({}))
  if (!res.ok) throw new Error(body.error ?? `HTTP ${res.status}`)
  return body
}

/** Loads `path` again and again. Never shows data that belongs to a previous path. */
function usePoll(path: string, ms: number) {
  const [state, setState] = useState<{ path: string; data?: any; error?: string; at?: Date }>({ path })
  useEffect(() => {
    let live = true
    let timer: ReturnType<typeof setTimeout>
    let loading = false
    const tick = async () => {
      if (loading) return
      loading = true
      clearTimeout(timer)
      const next = await api(path).then((data) => ({ path, data, at: new Date() }), (err) => ({ path, error: String(err.message) }))
      loading = false
      if (!live) return
      // On an error keep the last data on screen, but say so
      setState((old) => ('error' in next && old.path === path ? { ...old, error: next.error } : next))
      timer = setTimeout(tick, ms)
    }
    // Browsers slow down timers in background tabs, so catch up as soon as the tab is shown again
    const onShow = () => { if (!document.hidden) tick() }
    document.addEventListener('visibilitychange', onShow)
    tick()
    return () => {
      live = false
      clearTimeout(timer)
      document.removeEventListener('visibilitychange', onShow)
    }
  }, [path, ms])
  return state.path === path ? state : { path }
}

function App() {
  const { data: tenants } = usePoll('/tenants', 2000)
  const { data: balance, error } = usePoll('/system-balance', 1000)
  const [tenantId, setTenantId] = useState(1)
  const correct = balance?.total_cents === balance?.expected_cents
  return (
    <>
      <header>
        <h1>PulsePay</h1>
        <div>
          {balance && (
            <>
              Total System Balance: <strong>{money(balance.total_cents)}</strong>{' '}
              <span className={correct ? 'good' : 'bad'}>
                {correct ? '✓ matches deposits' : `✗ should be ${money(balance.expected_cents)}`}
              </span>{' '}
              <span className="muted">(fees collected: {money(balance.escrow_cents)})</span>
            </>
          )}
          {error && <span className="bad"> Not updating: {error}</span>}
        </div>
        <label>
          Tenant{' '}
          <select value={tenantId} onChange={(e) => setTenantId(+e.target.value)}>
            {tenants?.map((t: any) => <option key={t.id} value={t.id}>{t.name} ({money(t.balance_cents)})</option>)}
          </select>
        </label>
      </header>
      <Batches key={`b${tenantId}`} tenantId={tenantId} />
      <Payments key={`p${tenantId}`} tenantId={tenantId} />
      <Analytics tenantId={tenantId} />
      <Webhooks key={`w${tenantId}`} tenantId={tenantId} />
      <Stress tenantId={tenantId} />
    </>
  )
}

function Batches({ tenantId }: { tenantId: number }) {
  const { data: batches } = usePoll(`/tenants/${tenantId}/payout-batches`, 1000)
  const [message, setMessage] = useState('')
  const [busy, setBusy] = useState(false)
  const file = useRef<File>(undefined)
  const key = useRef('') // one key per chosen file, so clicking Upload again is a safe retry

  const upload = async () => {
    if (!file.current) return setMessage('Choose a CSV file first')
    setBusy(true)
    setMessage('Uploading…')
    try {
      const { id } = await api(`/tenants/${tenantId}/payout-batches`, {
        method: 'POST', body: file.current, headers: { 'content-type': 'text/csv', 'idempotency-key': key.current },
      })
      setMessage(`Accepted as batch ${id}`)
    } catch (err) {
      setMessage(`Upload failed: ${(err as Error).message}`)
    }
    setBusy(false)
  }

  return (
    <section>
      <h2>Batch upload</h2>
      <div className="row">
        <input type="file" accept=".csv" aria-label="CSV file" onChange={(e) => {
          file.current = e.target.files?.[0]
          key.current = crypto.randomUUID()
          setMessage('')
        }} />
        <button disabled={busy} onClick={upload}>Upload</button>
        <span className="muted" role="status">{message}</span>
      </div>
      {batches?.map((b: any) => (
        <div className="batch" key={b.id}>
          <div className="row">
            <strong>Batch {b.id}</strong> <span>{b.status}</span>
            <span>{count(b.rows_processed)} of {count(b.total_rows)} rows</span>
            <span>{count(b.rows_per_second ?? 0)} rows/s</span>
            <span className={b.error_count ? 'bad' : ''}>{count(b.error_count)} errors</span>
            <span>{count(b.stale_count)} outdated</span>
            <span className="good">{count(b.settled_count)} settled</span>
            <span className={b.failed_count ? 'bad' : ''}>{count(b.failed_count)} failed</span>
            {b.error_count > 0 && <a href={`/tenants/${tenantId}/payout-batches/${b.id}/errors.csv`}>Download errors</a>}
          </div>
          <progress aria-label={`Batch ${b.id} rows processed`} value={b.rows_processed} max={b.total_rows || 1} />
          {b.last_error && <div className="bad">{b.last_error}</div>}
        </div>
      ))}
    </section>
  )
}

const TYPES: Record<string, string> = { BULK: 'Bulk', TRANSFER: 'Transfer' }

function Payments({ tenantId }: { tenantId: number }) {
  const [cursors, setCursors] = useState<string[]>([]) // one per page opened, so "Newer" can go back
  const cursor = cursors.at(-1)
  const { data: page, error, at } = usePoll(`/tenants/${tenantId}/payments?limit=20${cursor ? `&cursor=${cursor}` : ''}`, 1000)
  return (
    <section>
      <h2>Payments {at && <span className="muted">· live, updated {at.toLocaleTimeString()}</span>}</h2>
      <div className="scroll">
        <table>
          <thead><tr>
            <th>ID</th><th>Type</th><th>External ref</th><th>From</th><th>To</th><th className="num">Amount</th>
            <th className="num">Fee</th><th className="num">Received</th><th>Status</th><th>Created</th>
          </tr></thead>
          <tbody>
            {page?.data.map((p: any) => (
              <tr key={`${p.type}-${p.id}`}>
                <td>{p.id}</td><td>{TYPES[p.type]}</td><td>{p.external_ref ?? '–'}</td>
                <td>{p.from_account_id}</td><td>{p.to_account_id}</td>
                <td className="num">{money(p.amount_cents)}</td><td className="num">{money(p.fee_cents)}</td>
                <td className="num">{p.received_cents === null ? '–' : money(p.received_cents)}</td>
                <td className={p.status === 'SETTLED' ? 'good' : p.status === 'FAILED' ? 'bad' : ''}>
                  {p.status} {p.failure_reason}
                </td>
                <td>{new Date(p.created_at).toLocaleString()}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {error && <p className="bad">{error}</p>}
      {page && !page.data.length && <p className="muted">No payments yet. Upload a CSV or send a transfer.</p>}
      <div className="row">
        <button disabled={!cursors.length} onClick={() => setCursors(cursors.slice(0, -1))}>Newer</button>
        <button disabled={!page?.next_cursor} onClick={() => setCursors([...cursors, page.next_cursor])}>Older</button>
        <span className="muted">
          Page {cursors.length + 1}{cursors.length > 0 && ' (new payments appear on page 1)'}
        </span>
      </div>
    </section>
  )
}

function Analytics({ tenantId }: { tenantId: number }) {
  const { data: a } = usePoll(`/tenants/${tenantId}/analytics`, 5000)
  return (
    <section>
      <h2>Last 24 hours</h2>
      {a && (
        <>
          <div className="row">
            <span>Volume <strong>{money(a.total_volume_cents)}</strong></span>
            <span>Settled <strong>{count(a.settled_count)}</strong></span>
            <span>Failure rate <strong>{(a.failure_rate * 100).toFixed(2)}%</strong></span>
          </div>
          <div className="muted">
            Top recipients: {a.top_recipients.map((r: any) => `${r.recipient_account_id} (${money(r.volume_cents)})`).join(', ') || 'none'}
          </div>
        </>
      )}
    </section>
  )
}

const MODES = [['200', '200 OK'], ['500', '500 Error'], ['delay', '10s Delay']] as const

function Webhooks({ tenantId }: { tenantId: number }) {
  const { data: w } = usePoll(`/tenants/${tenantId}/webhooks`, 1000)
  const [message, setMessage] = useState('')
  const run = (done: string, promise: Promise<unknown>) =>
    promise.then(() => setMessage(done), (err) => setMessage(`Error: ${err.message}`))
  return (
    <section>
      <h2>Webhooks</h2>
      <div className="row">
        Mock endpoint:
        {MODES.map(([mode, label]) => (
          <button key={mode} aria-pressed={w?.mode === mode} onClick={() => run(`Endpoint set to ${label}`,
            api(`/mock-webhook/${tenantId}/mode`, {
              method: 'PUT', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ mode }),
            }))}>{label}</button>
        ))}
        <span className="muted" role="status">{message}</span>
      </div>
      {w && (
        <>
          <div className="row">
            <span>Waiting <strong>{w.pending >= 10000 ? '10,000+' : count(w.pending)}</strong></span>
            <span>Median <strong>{w.p50_ms ?? '–'} ms</strong></span>
            <span>95% within <strong>{w.p95_ms ?? '–'} ms</strong></span>
            <span className="muted">(last 100 deliveries)</span>
            {w.paused_until && (
              <span className="bad">Paused after repeated failures, next try at {new Date(w.paused_until).toLocaleTimeString()}</span>
            )}
          </div>
          <div className="scroll">
            <table>
              <thead><tr><th>Event</th><th>Type</th><th>Attempt</th><th>Result</th><th className="num">Latency</th></tr></thead>
              <tbody>{w.recent.map((r: any, i: number) => (
                <tr key={i}>
                  <td>{r.event_id}</td><td>{r.type}</td><td>{r.attempt}</td>
                  <td className={r.error ? 'bad' : 'good'}>{r.error ?? r.code}</td>
                  <td className="num">{count(r.latency_ms)} ms</td>
                </tr>
              ))}</tbody>
            </table>
          </div>
          <h2>Failed events</h2>
          {!w.failed.length && <p className="muted">None. Events appear here after 3 failed attempts.</p>}
          {w.failed.length > 0 && (
            <div className="scroll">
              <table>
                <thead><tr><th>Event</th><th>Type</th><th>Payout</th><th>Last error</th><th /></tr></thead>
                <tbody>{w.failed.map((f: any) => (
                  <tr key={f.id}>
                    <td>{f.id}</td><td>{f.type}</td><td>{f.payload.external_ref ?? '–'}</td><td>{f.last_error}</td>
                    <td><button onClick={() => run(`Event ${f.id} queued again`,
                      api(`/tenants/${tenantId}/webhook-events/${f.id}/replay`, { method: 'POST' }))}>Replay</button></td>
                  </tr>
                ))}</tbody>
              </table>
            </div>
          )}
        </>
      )}
    </section>
  )
}

function Stress({ tenantId }: { tenantId: number }) {
  const [result, setResult] = useState('')
  const [busy, setBusy] = useState(false)
  const run = async (path: string) => {
    setBusy(true)
    setResult('Running…')
    setResult(await api(path, { method: 'POST' }).then((r) => JSON.stringify(r, null, 2), (err) => `Error: ${err.message}`))
    setBusy(false)
  }
  return (
    <section>
      <h2>Stress controls</h2>
      <div className="row">
        <button disabled={busy} onClick={() => run('/stress/transfers')}>50 opposing transfers</button>
        <button disabled={busy} onClick={() => run(`/stress/analytics?tenant=${tenantId}`)}>100 analytics refreshes</button>
        <button disabled={busy} onClick={() => run('/stress/webhooks')}>Webhook burst: Acme slow, Globex healthy</button>
      </div>
      {result && <pre>{result}</pre>}
    </section>
  )
}

createRoot(document.getElementById('root')!).render(<App />)

import { useEffect, useState } from 'react'
import {
  CartesianGrid, Legend, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis,
} from 'recharts'

const COLORS = {
  produced: '#2563eb', processed: '#16a34a', rejected: '#f59e0b', retried: '#8b5cf6', dlq: '#dc2626',
}
const MAIN_SUBJECT = 'wiki.recentchange-value'

const fmtTime = (ms) => new Date(ms).toLocaleTimeString()
const fmtNum = (n) => (n === null || n === undefined ? '-' : Number(n).toLocaleString())
const fmtRate = (n) => (n === null || n === undefined ? '-' : Number(n).toFixed(1))

function usePolling(url, intervalMs) {
  const [state, setState] = useState({ data: null, error: null })
  useEffect(() => {
    let alive = true
    const load = async () => {
      try {
        const res = await fetch(url)
        if (!res.ok) throw new Error(`HTTP ${res.status}`)
        const data = await res.json()
        if (alive) setState({ data, error: null })
      } catch (e) {
        if (alive) setState((s) => ({ data: s.data, error: e.message }))
      }
    }
    load()
    const id = setInterval(load, intervalMs)
    return () => { alive = false; clearInterval(id) }
  }, [url, intervalMs])
  return state
}

function Panel({ title, right, children }) {
  return (
    <section className="panel">
      <div className="panel-head"><h2>{title}</h2><div>{right}</div></div>
      {children}
    </section>
  )
}

function Card({ label, value, sub, tone }) {
  return (
    <div className={`card ${tone ?? ''}`}>
      <div className="card-label">{label}</div>
      <div className="card-value">{value}</div>
      <div className="card-sub">{sub}</div>
    </div>
  )
}

function Dot({ label, value }) {
  return <span className={`dot ${value === 'up' ? 'ok' : 'bad'}`} title={value}>{label}</span>
}

function ThroughputPanel({ state }) {
  const d = state.data
  return (
    <Panel title="Throughput (events/s, last 15 min)">
      {d && !d.available && <p className="warn">{d.error}</p>}
      {d && d.available && d.points.length === 0 && (
        <p className="muted">No data yet. Start the producer and consumer.</p>
      )}
      <ResponsiveContainer width="100%" height={260}>
        <LineChart data={d?.points ?? []}>
          <CartesianGrid strokeDasharray="3 3" />
          <XAxis dataKey="t" tickFormatter={fmtTime} minTickGap={40} />
          <YAxis allowDecimals />
          <Tooltip labelFormatter={fmtTime} />
          <Legend />
          {Object.keys(COLORS).map((k) => (
            <Line key={k} type="monotone" dataKey={k} stroke={COLORS[k]} dot={false}
                  strokeWidth={2} isAnimationActive={false} />
          ))}
        </LineChart>
      </ResponsiveContainer>
    </Panel>
  )
}

function LagPanel({ state }) {
  const groups = state.data?.groups ?? []
  return (
    <Panel title="Topic lag per consumer group">
      {state.error && !state.data && <p className="warn">{state.error}</p>}
      {groups.map((g) => (
        <div key={g.group} className="group">
          <div className="group-head">
            <strong>{g.group}</strong>
            <span className="muted">{g.topic}</span>
            <span className={`badge ${g.members > 0 ? 'ok' : 'bad'}`}>
              {g.state} · {g.members} member(s)
            </span>
            <span className={`lag ${g.total_lag > 0 ? 'warn-text' : ''}`}>lag {fmtNum(g.total_lag)}</span>
          </div>
          <table>
            <thead><tr><th>Partition</th><th>Committed</th><th>End offset</th><th>Lag</th></tr></thead>
            <tbody>
              {g.partitions.map((p) => (
                <tr key={p.partition}>
                  <td>{p.partition}</td>
                  <td>{fmtNum(p.committed)}</td>
                  <td>{fmtNum(p.end)}</td>
                  <td className={p.lag > 0 ? 'warn-text' : ''}>{fmtNum(p.lag)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ))}
    </Panel>
  )
}

function SchemaPanel({ state }) {
  const subjects = state.data?.subjects ?? []
  return (
    <Panel title="Schema registry and evolution">
      {state.error && !state.data && <p className="warn">{state.error}</p>}
      {subjects.map((s) => (
        <div key={s.subject} className="group">
          <div className="group-head">
            <strong>{s.subject}</strong>
            <span className="badge info">{s.compatibility ?? 'n/a'}</span>
            <span className="muted">{s.versions.length} version(s)</span>
          </div>
          {[...s.versions].reverse().map((v, i) => (
            <details key={v.version} open={i === 0}>
              <summary>
                <strong>v{v.version}</strong> <span className="muted">schema id {v.id}</span>
                {' - '}{v.changes.join('; ')}
              </summary>
              <table>
                <thead><tr><th>Field</th><th>Type</th><th>Default</th></tr></thead>
                <tbody>
                  {v.fields.map((f) => (
                    <tr key={f.name}>
                      <td>{f.name}</td><td><code>{f.type}</code></td><td>{f.has_default ? 'yes' : '-'}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </details>
          ))}
        </div>
      ))}
    </Panel>
  )
}

function DlqPanel({ state }) {
  const [filter, setFilter] = useState('')
  const d = state.data
  const rows = (d?.messages ?? []).filter((m) => !filter || m.error_type === filter)
  return (
    <Panel
      title="Dead-letter queue"
      right={(
        <select value={filter} onChange={(e) => setFilter(e.target.value)}>
          <option value="">all types</option>
          {Object.keys(d?.by_type ?? {}).map((t) => (
            <option key={t} value={t}>{t} ({d.by_type[t]})</option>
          ))}
        </select>
      )}
    >
      {state.error && !d && <p className="warn">{state.error}</p>}
      <p className="muted">{fmtNum(d?.total)} messages in the DLQ. Showing the newest {rows.length}.</p>
      <div className="scroll">
        <table>
          <thead>
            <tr><th>Failed at</th><th>Type</th><th>Error</th><th>Origin</th><th>Retries</th><th>Payload</th></tr>
          </thead>
          <tbody>
            {rows.map((m) => {
              const payload = m.decoded ? `${m.decoded.wiki} · ${m.decoded.title}` : m.preview
              return (
                <tr key={`${m.partition}-${m.offset}`}>
                  <td>{m.failed_at ? new Date(m.failed_at).toLocaleString() : '-'}</td>
                  <td><span className="badge info">{m.error_type}</span></td>
                  <td>{m.error_message}</td>
                  <td>{m.original_topic ? `p${m.original_partition}@${m.original_offset}` : '-'}</td>
                  <td>{m.retry_count}</td>
                  <td title={JSON.stringify(m.decoded ?? m.preview)}>{payload}</td>
                </tr>
              )
            })}
          </tbody>
        </table>
      </div>
    </Panel>
  )
}

function ReplayPanel() {
  const history = usePolling('/api/replays', 5000)
  const [mode, setMode] = useState('last_minutes')
  const [minutes, setMinutes] = useState('30')
  const [from, setFrom] = useState('')
  const [to, setTo] = useState('')
  const [partition, setPartition] = useState('0')
  const [fromOffset, setFromOffset] = useState('0')
  const [toOffset, setToOffset] = useState('')
  const [wiki, setWiki] = useState('')
  const [errorType, setErrorType] = useState('retries_exhausted')
  const [reason, setReason] = useState('')
  const [busy, setBusy] = useState(false)
  const [result, setResult] = useState(null)

  async function submit(dry) {
    if (!dry && !window.confirm('Start this replay? Events will be re-streamed for real.')) return
    setBusy(true)
    setResult(null)
    const body = { mode, reason, dry_run: dry, wiki: wiki || null }
    if (mode === 'last_minutes') body.last_minutes = Number(minutes)
    if (mode === 'time_range') {
      body.from_time = from ? new Date(from).toISOString() : null
      body.to_time = to ? new Date(to).toISOString() : null
    }
    if (mode === 'offsets') {
      body.partition = Number(partition)
      body.from_offset = Number(fromOffset)
      body.to_offset = toOffset === '' ? null : Number(toOffset)
    }
    if (mode === 'dlq') body.error_type = errorType || null
    try {
      const res = await fetch('/api/replay', {
        method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body),
      })
      const data = await res.json()
      if (!res.ok) throw new Error(data.detail ? JSON.stringify(data.detail) : `HTTP ${res.status}`)
      setResult(data)
    } catch (e) {
      setResult({ ok: false, error: e.message })
    } finally {
      setBusy(false)
    }
  }

  return (
    <Panel title="Replay events">
      <div className="form">
        <label>Selection
          <select value={mode} onChange={(e) => setMode(e.target.value)}>
            <option value="last_minutes">Last N minutes</option>
            <option value="time_range">Time range</option>
            <option value="offsets">Offset range</option>
            <option value="all">Whole topic</option>
            <option value="dlq">Reprocess DLQ (back to main topic)</option>
          </select>
        </label>
        {mode === 'last_minutes' && (
          <label>Minutes
            <input type="number" min="1" value={minutes} onChange={(e) => setMinutes(e.target.value)} />
          </label>
        )}
        {mode === 'time_range' && (
          <>
            <label>From (your local time)
              <input type="datetime-local" value={from} onChange={(e) => setFrom(e.target.value)} />
            </label>
            <label>To (your local time)
              <input type="datetime-local" value={to} onChange={(e) => setTo(e.target.value)} />
            </label>
          </>
        )}
        {mode === 'offsets' && (
          <>
            <label>Partition
              <input type="number" min="0" value={partition} onChange={(e) => setPartition(e.target.value)} />
            </label>
            <label>From offset
              <input type="number" min="0" value={fromOffset} onChange={(e) => setFromOffset(e.target.value)} />
            </label>
            <label>To offset (inclusive, optional)
              <input type="number" min="0" value={toOffset} onChange={(e) => setToOffset(e.target.value)} />
            </label>
          </>
        )}
        {mode === 'dlq' && (
          <label>Error type
            <select value={errorType} onChange={(e) => setErrorType(e.target.value)}>
              <option value="retries_exhausted">retries_exhausted</option>
              <option value="validation_error">validation_error</option>
              <option value="deserialization_error">deserialization_error</option>
              <option value="unexpected_error">unexpected_error</option>
              <option value="">all</option>
            </select>
          </label>
        )}
        <label>Only this wiki (optional)
          <input placeholder="e.g. enwiki" value={wiki} onChange={(e) => setWiki(e.target.value)} />
        </label>
        <label>Reason
          <input placeholder="why are you replaying?" value={reason} onChange={(e) => setReason(e.target.value)} />
        </label>
      </div>
      <div className="actions">
        <button disabled={busy} onClick={() => submit(true)}>Dry run</button>
        <button className="primary" disabled={busy} onClick={() => submit(false)}>
          {busy ? 'Running...' : 'Start replay'}
        </button>
      </div>

      {result && (
        <div className={`result ${result.ok ? 'ok' : 'bad'}`}>
          <strong>{result.ok ? 'Finished' : 'Failed'}</strong>
          {result.replay_id && <span> · replay {result.replay_id}</span>}
          <div>{result.result ?? result.error}</div>
          {result.output && <pre>{result.output}</pre>}
        </div>
      )}

      <h3>Replay history</h3>
      <div className="scroll">
        <table>
          <thead>
            <tr><th>ID</th><th>When</th><th>Operator</th><th>Selection</th><th>Read</th><th>Published</th><th>Status</th></tr>
          </thead>
          <tbody>
            {(history.data?.replays ?? []).map((r) => (
              <tr key={r.replay_id}>
                <td>{r.replay_id}</td>
                <td>{new Date(r.requested_at).toLocaleString()}</td>
                <td>{r.operator}</td>
                <td>{r.selection}{r.filters?.wiki ? ` · ${r.filters.wiki}` : ''}</td>
                <td>{fmtNum(r.read)}</td>
                <td>{fmtNum(r.published)}</td>
                <td>{r.dry_run ? 'dry run' : r.status}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </Panel>
  )
}

export default function App() {
  const health = usePolling('/api/health', 5000)
  const lag = usePolling('/api/lag', 5000)
  const thr = usePolling('/api/throughput?minutes=15', 5000)
  const schemas = usePolling('/api/schemas', 15000)
  const dlq = usePolling('/api/dlq?limit=50', 10000)
  const topics = usePolling('/api/topics', 10000)

  const groups = lag.data?.groups ?? []
  const main = groups.find((g) => g.group === 'streamforge-main')
  const cur = thr.data?.current ?? {}
  const mainSchema = schemas.data?.subjects?.find((s) => s.subject === MAIN_SUBJECT)
  const latest = mainSchema?.versions?.[mainSchema.versions.length - 1]
  const mainTopic = topics.data?.topics?.find((t) => t.topic === 'wiki.recentchange')

  return (
    <div className="app">
      <header className="top">
        <div><h1>StreamForge</h1><p>Pipeline operations console</p></div>
        <div className="status">
          {health.data ? (
            <>
              <Dot label="Kafka" value={health.data.kafka} />
              <Dot label="Schema Registry" value={health.data.registry} />
              <Dot label="Prometheus" value={health.data.prometheus} />
            </>
          ) : <span className="muted">{health.error ? 'API unreachable' : 'connecting...'}</span>}
        </div>
      </header>

      {health.error && !health.data && (
        <div className="banner">
          Cannot reach the API. Start it with: python -m uvicorn api.main:app --host 127.0.0.1 --port 8002
        </div>
      )}

      <div className="cards">
        <Card label="Consumer lag (main)" value={fmtNum(main?.total_lag)}
              sub={main ? `${main.members} consumer(s) · ${main.state}` : ''}
              tone={main && main.total_lag > 0 ? 'warn' : ''} />
        <Card label="Produced / s" value={fmtRate(cur.produced)} sub="from Wikimedia" />
        <Card label="Processed / s" value={fmtRate(cur.processed)} sub="by the consumer" />
        <Card label="Messages in DLQ" value={fmtNum(dlq.data?.total)} sub="dead-lettered events"
              tone={dlq.data?.total > 0 ? 'warn' : ''} />
        <Card label="Main topic size" value={fmtNum(mainTopic?.messages)} sub="wiki.recentchange" />
        <Card label="Schema version" value={latest ? `v${latest.version}` : '-'}
              sub={mainSchema?.compatibility ?? ''} />
      </div>

      <div className="grid2">
        <ThroughputPanel state={thr} />
        <LagPanel state={lag} />
      </div>
      <div className="grid2">
        <SchemaPanel state={schemas} />
        <ReplayPanel />
      </div>
      <DlqPanel state={dlq} />
    </div>
  )
}
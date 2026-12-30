import React, { useState } from 'react';
import Clock from './components/Clock';
import { Panel, Status } from './components/DataTable';
import { timestamp } from './format';
import { useOverview } from './useOverview';
import Overview from './views/Overview';
import { Alerts, Batch, Matching, Storage } from './views/Operations';
import { Reconciliation, Traffic } from './views/Zones';

const sections = [
  ['Overview', Overview, 'Monitor demand, pickups and batch reconciliation.'],
  ['Serving View', Traffic, 'Inspect the rolling 60-minute pickup view.'],
  ['S1 Alerts', Alerts, 'Review demand spikes and baseline crossings.'],
  ['Reconciliation', Reconciliation, 'Compare Stream S1/S2 and Batch counts for the selected window.'],
  ['H3 Matching', Matching, 'Track matching proposals and shared trips.'],
  ['Batch Runs', Batch, 'Inspect window publication and task outcomes.'],
  ['Storage', Storage, 'Inspect OLTP activity and OLAP daily counts.'],
];

export default function App() {
  const [section, setSection] = useState(0);
  const [windowStart, setWindowStart] = useState('');
  const { data, error, pending, refreshing, autoRefresh, setAutoRefresh, reload } = useOverview(windowStart);
  const [title, View, description] = sections[section];
  const live = data?.live;
  const simulation = data?.simulation;
  const replayId = live?.replay_id ?? simulation?.replay_id;
  return <div className="shell">
    <aside className="sidebar">
      <div className="brand"><span aria-hidden="true">T</span><div><strong>TaxiFlow</strong><small>Pipeline operations</small></div></div>
      <nav aria-label="Operations">
        {sections.map(([label], index) => <button key={label} aria-current={section === index ? 'page' : undefined}
          onClick={() => setSection(index)}>{label}</button>)}
      </nav>
      <div className="sidebar-end">
        <small>Pipeline connection</small>
        <Status value={pending ? 'Connecting' : error ? 'Disconnected' : data?.mode} />
      </div>
    </aside>
    <main>
      <header className="page-header">
        <div><h1>{title}</h1><p>{description}</p></div>
        <div className="actions">
          <button type="button" aria-pressed={autoRefresh} className="toggle"
            onClick={() => setAutoRefresh(value => !value)}>
            {autoRefresh ? 'Auto: On' : 'Auto: Off'}
          </button>
          <button onClick={reload} disabled={pending}>{refreshing ? 'Refreshing…' : 'Refresh'}</button>
          <Clock simulation={simulation} reload={reload} disabled={Boolean(error)} />
        </div>
      </header>
      <section className="context" aria-label="Replay context">
        <div><small>Replay session</small><strong>{replayId ?? '—'}</strong></div>
        <div><small>New York time</small><strong>{timestamp(simulation?.now ?? simulation?.simulation_at ?? live?.as_of)}</strong></div>
        <div><small>Simulation</small><Status value={simulation?.status} />{simulation?.speed != null && <strong> · {simulation.speed}×</strong>}</div>
        <label><small>15-minute window</small>
          <select value={windowStart} onChange={event => setWindowStart(event.target.value)}>
            <option value="">Auto{!windowStart && live?.selected_window_start ? ` · ${timestamp(live.selected_window_start)}` : ''}</option>
            {windowStart && !live?.windows?.some(window => window.window_start === windowStart) &&
              <option value={windowStart}>{timestamp(windowStart)}</option>}
            {[...(live?.windows ?? [])].reverse().map(window =>
              <option key={window.window_start} value={window.window_start}>{timestamp(window.window_start)} · {window.publication_status}</option>)}
          </select>
        </label>
      </section>
      {error && <div className="notice" role="alert">{error}{data && ' Displaying the last successful response.'}</div>}
      {pending ? <p className="empty" role="status">Loading pipeline data…</p> : live ?
        <View key={section} live={live} summary={data.latest_summary} full /> :
        <Panel title="Pipeline data unavailable"><p className="empty">
          {error ? 'Check that the upstream pipeline API is running. The dashboard will retry automatically.'
            : 'The pipeline API is reachable. Start a replay or enable a read service to load operational data.'}
        </p></Panel>}
    </main>
  </div>;
}

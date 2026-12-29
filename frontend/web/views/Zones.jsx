import React, { useState } from 'react';
import { col, count, DataTable, Status } from '../components/DataTable';

const identity = [col('Zone ID', 'zone_id'), col('Zone', 'zone_name'), col('Borough', 'borough')];
const status = col('Status', 'reconciliation_status', value => <Status value={value} />);
const metrics = [
  ['Requests', 'request_count'], ['Pickups', 'pickup_trip_count'],
  ['Dropoffs', 'dropoff_request_count'], ['Completions', 'completed_trip_count'],
  ['Shared trips', 'shared_trip_count'],
];
const compact = [
  ...identity, count('Stream requests', 'stream_request_count'),
  count('Batch requests', 'batch_request_count'), count('Request delta', 'delta_request_count'), status,
];
const pendingReasons = {
  ARCHIVE_GAP: 'HDFS Archive is missing offsets in the pinned range.',
  LEDGER_GAP: 'HDFS Archive is complete. Admission is still recording decisions.',
  PREVIOUS_SNAPSHOT_PENDING: 'Waiting for the preceding window to commit its snapshot.',
};

function ReconciliationProgress({ value }) {
  if (!value?.snapshot) return null;
  const { snapshot, batch, stream, correction } = value;
  return <section aria-label="Reconciliation progress">
    <p>Snapshot <Status value={snapshot.status} />{' '}
      Batch <Status value={batch?.status} />{' '}
      Stream <Status value={stream?.status} />{' '}
      Reconciliation <Status value={value.reconciliation_status} /></p>
    {snapshot.input_snapshot_id && <p>Input snapshot <code>{snapshot.input_snapshot_id}</code></p>}
    {snapshot.pending_reasons?.map(reason => <p key={reason}>{pendingReasons[reason] ?? reason}</p>)}
    {batch?.status === 'published' && stream?.status === 'pending' && <p>Waiting for S1 and S2 to finalize this snapshot.</p>}
    {stream?.pending_reason && <p>Stream evidence · {stream.pending_reason}</p>}
    {correction && <>
      <DataTable title="Latest batch correction"
        subtitle={`${correction.parent_version} → ${correction.batch_version} · Delta = latest Batch − parent Batch`}
        rows={correction.rows ?? []} columns={[...identity,
          ...metrics.flatMap(([label, key]) => [count(`Current ${label}`, `current_${key}`),
            count(`${label} delta`, `delta_${key}`)])]} />
      {correction.global && <DataTable title="System-wide correction" rows={[correction.global]}
        columns={metrics.map(([label, key]) => count(`${label} delta`, `delta_${key}`))} />}
      <details><summary>Correction history</summary><ul>
        {correction.history?.map(version => <li key={version.batch_version}>
          {version.batch_version} · {version.input_snapshot_id} · {version.published_at}
        </li>)}
      </ul></details>
    </>}
  </section>;
}

export function Reconciliation({ live, full = false }) {
  const [search, setSearch] = useState('');
  const [borough, setBorough] = useState('');
  const [filter, setFilter] = useState('');
  const rows = live.reconciliation?.rows ?? [];
  const global = live.reconciliation?.global;
  const boroughs = [...new Set(rows.map(row => row.borough).filter(Boolean))].sort();
  const statuses = [...new Set(rows.map(row => row.reconciliation_status).filter(Boolean))].sort();
  const columns = full ? [
    ...compact, ...metrics.slice(1).map(([label, key]) => count(`${label} delta`, `delta_${key}`)),
    col('Reason', 'reconciliation_reason'),
  ] : compact;
  const query = search.trim().toLowerCase();
  const filtered = rows.filter(row =>
    (!borough || row.borough === borough) && (!filter || row.reconciliation_status === filter) &&
    [row.zone_id, row.zone_name, row.borough].some(value => String(value ?? '').toLowerCase().includes(query)));
  return <div className="stack">
    {live.reconciliation_error && <p role="status">{live.reconciliation_error}</p>}
    <ReconciliationProgress value={live.reconciliation} />
    {full && global && <DataTable title="System-wide reconciliation" rows={[global]} columns={[
      ...metrics.flatMap(([label, key]) => [count(`Stream ${label}`, `stream_${key}`),
        count(`Batch ${label}`, `batch_${key}`), count(`${label} delta`, `delta_${key}`)]),
      status, col('Reason', 'reconciliation_reason'),
    ]} />}
    <DataTable title="Zone reconciliation" subtitle={`${filtered.length} of ${rows.length} zones · Delta = Stream − Batch`}
      rows={filtered} columns={columns} empty="No zones match the current window and filters." actions={<>
        <input type="search" aria-label="Search zones" placeholder="Search zones" value={search} onChange={event => setSearch(event.target.value)} />
        <select aria-label="Borough" value={borough} onChange={event => setBorough(event.target.value)}>
          <option value="">All boroughs</option>{boroughs.map(value => <option key={value}>{value}</option>)}
        </select>
        <select aria-label="Reconciliation status" value={filter} onChange={event => setFilter(event.target.value)}>
          <option value="">All statuses</option>{statuses.map(value => <option key={value}>{value}</option>)}
        </select>
        {(search || borough || filter) && <button onClick={() => { setSearch(''); setBorough(''); setFilter(''); }}>Reset filters</button>}
      </>} />
  </div>;
}

export function Traffic({ live }) {
  return <DataTable title="Serving View · 60 minutes" subtitle="Rolling pickup volume and coverage by zone"
    rows={live.traffic?.zones} columns={[
      ...identity, count('Pickups', 'pickup_trip_count_60m'), count('Final minutes', 'final_minutes'),
      count('Provisional pickups', 'provisional_current_minute'),
      col('Coverage', 'coverage', value => <Status value={value} />),
    ]} />;
}


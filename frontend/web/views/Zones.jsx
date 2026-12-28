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
    {full && global && <DataTable title="System-wide reconciliation" rows={[global]} columns={[
      ...metrics.flatMap(([label, key]) => [count(`Stream ${label}`, `stream_${key}`), count(`Batch ${label}`, `batch_${key}`)]),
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


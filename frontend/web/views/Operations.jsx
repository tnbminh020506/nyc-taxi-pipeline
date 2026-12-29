import React from 'react';
import { col, count, date, DataTable, Status } from '../components/DataTable';
import { timestamp } from '../format';

const status = (label, key) => col(label, key, value => <Status value={value} />);

export function Alerts({ live, compact = false }) {
  const rows = [...(live.alerts ?? [])].sort((a, b) =>
    Date.parse(b.evaluated_at ?? b.bucket_start ?? b.window_start) -
    Date.parse(a.evaluated_at ?? a.bucket_start ?? a.window_start));
  const alerts = (compact ? rows.slice(0, 5) : rows).map(row => ({
    ...row, time: row.current_interval_start ?? row.bucket_start ?? row.evaluated_at ?? row.window_start,
    kind: row.alert_type ?? row.type,
  }));
  return <DataTable title={compact ? 'Recent alerts' : 'S1 alerts'} subtitle="Baseline crossings and demand spikes"
    rows={alerts} columns={[
      date('Event time', 'time'), col('Zone', 'zone_id'), status('Type', 'kind'),
      count('Count', 'current_count'), count('Ratio', 'ratio'), ...(!compact ? [
        count('Median', 'reference_count'), count('Peak', 'peak_count'),
        count('EWMA', 'ewma'), status('Episode', 'status'), col('Reason', 'reason'),
      ] : []),
    ]} empty="No alerts reported in the last 24 hours." />;
}

export function Batch({ live }) {
  return <DataTable title="Batch windows" subtitle="Publication state and B1, B2, B3 task results"
    rows={[...(live.windows ?? [])].reverse()} columns={[
      date('Start', 'window_start'), date('Cutoff', 'window_end'),
      status('Publication', 'publication_status'), status('B1', 'b1_status'),
      status('B2', 'b2_status'), status('B3', 'b3_status'), col('Coverage', 'coverage', value => {
        if (value == null) return '—';
        return typeof value === 'object' ? JSON.stringify(value) : String(value);
      }),
      count('Duration (s)', 'seconds'), col('Version', 'batch_version'),
    ]} />;
}

export function Matching({ live, summary }) {
  return <div className="stack">
    <DataTable title="H3 matching proposals" rows={live.oltp?.proposals}
      columns={[status('Status', 'status'), count('Proposals', 'total')]} />
    <DataTable title="Trips by mode" rows={live.oltp?.trips ?? summary?.trips}
      columns={[col('Mode', 'trip_mode'), status('Status', 'status'), count('Trips', 'total')]} />
  </div>;
}

export function Storage({ live, summary }) {
  const backlog = live.oltp?.backlog ?? summary?.backlog;
  const daily = live.daily_pickups;
  const backlogRows = Object.entries(backlog ?? {}).map(([key, value]) => ({ key, value }));
  const dailyRows = daily?.rows ?? [];
  return <div className="stack">
    <DataTable title="OLTP · Requests by status" rows={live.oltp?.requests ?? summary?.requests}
      columns={[status('Status', 'status'), count('Requests', 'total'), count('Extensions', 'extensions')]} />
    <DataTable title="OLTP · Outbox backlog" rows={backlogRows}
      columns={[col('Queue', 'key'), count('Items', 'value')]} />
    <DataTable title="OLAP · Daily pickups"
      subtitle={[daily?.business_date, daily?.refreshed_at && `Updated ${timestamp(daily.refreshed_at)}`,
        daily?.refresh_pending && 'Refresh pending'].filter(Boolean).join(' · ')} rows={dailyRows}
      columns={[col('Zone', 'zone_id'), count('Pickups', 'pickup_trip_sum'), count('Active windows', 'active_window_count'),
        count('Average pickups', 'average_pickup_trips'), count('Covered windows', 'covered_window_count'),
        count('Expected windows', 'expected_window_count'), status('Coverage', 'coverage_status')]} />
  </div>;
}


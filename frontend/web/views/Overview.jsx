import React from 'react';
import { Status } from '../components/DataTable';
import Trend from '../components/Trend';
import { fmt, timestamp } from '../format';
import { Alerts } from './Operations';
import { Reconciliation } from './Zones';

export default function Overview({ live }) {
  const global = live.reconciliation?.global;
  const pickups = live.traffic?.zones?.filter(zone => zone.pickup_trip_count_60m != null) ?? [];
  const totalPickups = pickups.length
    ? pickups.reduce((total, zone) => total + Number(zone.pickup_trip_count_60m), 0)
    : live.traffic?.zones?.length === 0 ? 0 : null;
  const metrics = [
    ['Demand requests', global?.stream_request_count, 'Stream S1 · selected 15m'],
    ['Rolling pickups', totalPickups, pickups.length ? `${pickups.length} zones reporting · 60m` : 'Serving View · 60m'],
    ['Completed trips', global?.stream_completed_trip_count, 'Stream S2 · selected 15m'],
  ];
  return <div className="stack">
    <section className="metrics" aria-label="Key indicators">
      {metrics.map(([label, value, caption]) => <article className="metric" key={label}>
        <h2>{label}</h2><strong>{fmt(value)}</strong><p>{caption}</p>
      </article>)}
      <article className="metric"><h2>Batch–stream match</h2>
        <div className="metric-status"><Status value={global?.reconciliation_status ?? live.reconciliation?.reconciliation_status ?? live.reconciliation?.status} /></div>
        <p>{timestamp(live.selected_window_start)} · 15m</p>
      </article>
    </section>
    <div className="overview-grid"><Trend live={live} /><Alerts live={live} compact /></div>
    <Reconciliation live={live} />
  </div>;
}

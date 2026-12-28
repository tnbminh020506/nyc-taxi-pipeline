import React, { useState } from 'react';
import { Panel } from './DataTable';
import { timestamp } from '../format';

const metrics = [
  ['request_count', 'Requests', '#17784b'],
  ['pickup_trip_count', 'Pickups', '#2863a1'],
  ['dropoff_request_count', 'Dropoffs', '#b16708'],
  ['completed_trip_count', 'Completions', '#774e9c'],
];

export default function Trend({ live }) {
  const [range, setRange] = useState('60m');
  const [hidden, setHidden] = useState([]);
  const minutes = live.minutes_60m ?? [];
  const start = Date.parse(live.selected_window_start);
  const rows = range === 'Batch' ? (live.windows ?? []).filter(row => row.global_counts)
    .map(row => ({ ...row.global_counts, minute_start: row.window_end }))
    : range === '15m' ? minutes.filter(row => {
      const time = Date.parse(row.minute_start);
      return time >= start && time < start + 900000;
    }) : minutes;
  const visible = metrics.filter(([key]) => !hidden.includes(key));
  const maximum = Math.max(4, ...rows.flatMap(row => visible.map(([key]) => Number(row[key]) || 0)));
  const scale = Math.ceil(maximum / 4) * 4;
  const x = index => 56 + (rows.length === 1 ? 305 : index * 610 / Math.max(1, rows.length - 1));
  const y = value => 194 - value * 168 / scale;
  const ticks = [...new Set(Array.from({ length: Math.min(5, rows.length) }, (_, index) =>
    Math.round(index * (rows.length - 1) / Math.max(1, Math.min(5, rows.length) - 1))))];

  return <Panel title="Pipeline trends" subtitle={range === 'Batch' ? 'Events per published window' : 'Events per minute · New York time'} actions={
    <div className="segments">{['15m', '60m', 'Batch'].map(option =>
      <button key={option} aria-pressed={range === option} onClick={() => setRange(option)}>{option}</button>)}</div>
  }>
    <div className="legend">{metrics.map(([key, label, color]) =>
      <button key={key} aria-pressed={!hidden.includes(key)} onClick={() => setHidden(current =>
        current.includes(key) ? current.filter(item => item !== key) : [...current, key])}>
        <i style={{ backgroundColor: color }} />{label}
      </button>)}</div>
    {!rows.length || !visible.length ? <p className="empty">{rows.length ? 'Select a series to display.' : 'No event counts for this interval.'}</p> :
      <svg className="trend" viewBox="0 0 700 226" role="img" aria-label="Pipeline event counts by time">
        {[0, 1, 2, 3, 4].map(step => {
          const value = step * scale / 4;
          return <g key={step}><line x1="56" x2="666" y1={y(value)} y2={y(value)} />
            <text x="48" y={y(value) + 4} textAnchor="end">{value}</text></g>;
        })}
        {ticks.map(index => <text key={index} x={x(index)} y="218" textAnchor="middle">{timestamp(rows[index].minute_start, true)}</text>)}
        {visible.map(([key, label, color]) => <g key={key}>
          {rows.slice(1).map((row, index) => row[key] != null && rows[index][key] != null &&
            <line key={index} x1={x(index)} x2={x(index + 1)} y1={y(rows[index][key])} y2={y(row[key])} style={{ stroke: color, strokeWidth: 2.5 }} />)}
          {rows.map((row, index) => row[key] != null && <circle key={index} cx={x(index)} cy={y(row[key])} r={rows.length < 20 ? 3.5 : 2.5} fill={color}>
            <title>{timestamp(row.minute_start)} · {label} · {row[key]}</title>
          </circle>)}
        </g>)}
      </svg>}
  </Panel>;
}

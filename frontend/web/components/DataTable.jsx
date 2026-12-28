import React from 'react';
import { exportCsv, fmt, timestamp } from '../format';

export const col = (label, key, render) => ({ label, key, render });
export const count = (label, key) => col(label, key, fmt);
export const date = (label, key) => col(label, key, value => timestamp(value));

export function Panel({ title, subtitle, actions, children }) {
  return <section className="panel">
    <header className="panel-header"><div><h2>{title}</h2>{subtitle && <p>{subtitle}</p>}</div>{actions}</header>
    {children}
  </section>;
}

export function Status({ value }) {
  return <span className="status" data-status={String(value ?? '').toLowerCase()}>{value ?? '—'}</span>;
}

export function DataTable({ title, subtitle, rows = [], columns, actions, empty = 'No records available.' }) {
  return <Panel title={title} subtitle={subtitle} actions={<div className="actions">
    {actions}
    <button disabled={!rows.length} onClick={() => exportCsv(`${title.toLowerCase().replace(/[^a-z0-9]+/g, '-')}.csv`, rows, columns)}>Export CSV</button>
  </div>}>
    {rows.length ? <div className="table-wrap"><table>
      <thead><tr>{columns.map(column => <th key={column.key} scope="col">{column.label}</th>)}</tr></thead>
      <tbody>{rows.map((row, index) => <tr key={index}>
        {columns.map(({ key, render }) => <td key={key}>{render ? render(row[key], row) : (row[key] ?? '—')}</td>)}
      </tr>)}</tbody>
    </table></div> : <p className="empty">{empty}</p>}
  </Panel>;
}


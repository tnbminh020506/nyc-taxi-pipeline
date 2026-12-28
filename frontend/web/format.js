const number = new Intl.NumberFormat('en-US', { maximumFractionDigits: 2 });
const fullTime = new Intl.DateTimeFormat('en-US', {
  timeZone: 'America/New_York', month: 'short', day: 'numeric',
  hour: '2-digit', minute: '2-digit', hourCycle: 'h23', timeZoneName: 'short',
});
const shortTime = new Intl.DateTimeFormat('en-US', {
  timeZone: 'America/New_York', hour: '2-digit', minute: '2-digit', hourCycle: 'h23',
});

export const fmt = value => value == null ? '—' : number.format(value);
export const timestamp = (value, short = false) => {
  const date = new Date(value);
  return value && Number.isFinite(+date) ? (short ? shortTime : fullTime).format(date) : '—';
};

export function exportCsv(filename, rows, columns) {
  const quote = value => {
    const text = String(value ?? '');
    const safe = typeof value === 'string' && /^[\s]*[=+@-]|^[\t\r\n]/.test(text) ? "'" + text : text;
    return '"' + safe.replaceAll('"', '""') + '"';
  };
  const lines = [columns.map(column => quote(column.label)).join(',')];
  rows.forEach(row => lines.push(columns.map(column => quote(row[column.key])).join(',')));
  const url = URL.createObjectURL(new Blob([lines.join('\r\n')], { type: 'text/csv;charset=utf-8' }));
  const link = Object.assign(document.createElement('a'), { href: url, download: filename });
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

async function request(path, options = {}) {
  const response = await fetch(path, { cache: 'no-store', ...options });
  const data = await response.json();
  if (!response.ok) throw new Error(data.error?.message || `HTTP ${response.status}`);
  return data;
}

export async function overview(windowStart, options = {}) {
  const opts = options instanceof AbortSignal ? { signal: options } : (options ?? {});
  const { signal, etag = '', force = false } = opts;
  const query = new URLSearchParams();
  if (windowStart) query.set('window_start', windowStart);
  if (force) query.set('refresh', '1');
  const headers = { Accept: 'application/json' };
  if (etag && !force) headers['If-None-Match'] = etag;
  const qs = query.toString();
  const response = await fetch(`/api/dashboard/overview${qs ? `?${qs}` : ''}`, {
    cache: 'no-cache',
    headers,
    signal,
  });
  if (response.status === 304) {
    return { notModified: true, etag: response.headers.get('ETag') || etag };
  }
  const data = await response.json();
  if (!response.ok) throw new Error(data.error?.message || `HTTP ${response.status}`);
  return { notModified: false, data, etag: response.headers.get('ETag') || '' };
}

export function sendCommand(action, speed) {
  return request(`/api/simulation/${action}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(action === 'speed' ? { speed } : {}),
  });
}

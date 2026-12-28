async function request(path, options = {}) {
  const response = await fetch(path, { cache: 'no-store', ...options });
  const data = await response.json();
  if (!response.ok) throw new Error(data.error?.message || `HTTP ${response.status}`);
  return data;
}

export function overview(windowStart, signal) {
  const query = new URLSearchParams();
  if (windowStart) query.set('window_start', windowStart);
  return request(`/api/dashboard/overview?${query}`, { signal });
}

export function sendCommand(action, speed) {
  return request(`/api/simulation/${action}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(action === 'speed' ? { speed } : {}),
  });
}

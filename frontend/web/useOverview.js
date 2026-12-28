import { useEffect, useState } from 'react';
import { overview } from './api';

export function useOverview(windowStart) {
  const [revision, setRevision] = useState(0);
  const [result, setResult] = useState({ data: null, error: '', pending: true, windowStart });
  useEffect(() => {
    const controller = new AbortController();
    let timer;
    async function refresh() {
      let delay = 10000;
      try {
        const data = await overview(windowStart, controller.signal);
        if (controller.signal.aborted) return;
        setResult({ data, error: '', pending: false, windowStart });
        if (['RUNNING', 'WARMING_UP', 'STOPPING'].includes(data.simulation?.status)) delay = 3000;
      } catch (error) {
        if (controller.signal.aborted) return;
        setResult(previous => ({
          data: previous.windowStart === windowStart ? previous.data : null,
          error: error.message, pending: false, windowStart,
        }));
      }
      timer = setTimeout(refresh, delay);
    }
    refresh();
    return () => {
      controller.abort();
      clearTimeout(timer);
    };
  }, [windowStart, revision]);
  const visible = result.windowStart === windowStart ? result : { data: null, error: '', pending: true };
  return { ...visible, reload: () => setRevision(value => value + 1) };
}

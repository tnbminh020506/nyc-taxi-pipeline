import { useCallback, useEffect, useRef, useState } from 'react';
import { overview } from './api';

const RUNNING_STATUSES = new Set(['RUNNING', 'WARMING_UP', 'STOPPING']);
const IDLE_STOPPED_STATUSES = new Set(['PAUSED', 'STOPPED']);
const AUTO_REFRESH_KEY = 'taxiflow:autoRefresh:v1';

function cacheKey(windowStart) {
  return `taxiflow:overview:v1:${windowStart || 'auto'}`;
}

function readCachedOverview(windowStart) {
  try {
    const raw = window.sessionStorage.getItem(cacheKey(windowStart));
    if (!raw) return null;
    const parsed = JSON.parse(raw);
    if (!parsed || typeof parsed !== 'object' || !('data' in parsed)) return null;
    return { data: parsed.data, etag: typeof parsed.etag === 'string' ? parsed.etag : '' };
  } catch {
    return null;
  }
}

function writeCachedOverview(windowStart, data, etag) {
  try {
    window.sessionStorage.setItem(cacheKey(windowStart), JSON.stringify({ data, etag: etag || '' }));
  } catch {
    // Ignore storage quota or restricted context errors.
  }
}

function readAutoRefresh() {
  try {
    const raw = window.sessionStorage.getItem(AUTO_REFRESH_KEY);
    return raw === null ? true : raw === '1';
  } catch {
    return true;
  }
}

function writeAutoRefresh(enabled) {
  try {
    window.sessionStorage.setItem(AUTO_REFRESH_KEY, enabled ? '1' : '0');
  } catch {
    // Ignore storage errors.
  }
}

function nextPollDelay(data, autoRefresh) {
  if (!autoRefresh || (typeof document !== 'undefined' && document.hidden)) return 0;
  const status = String(data?.simulation?.status ?? '').toUpperCase();
  if (RUNNING_STATUSES.has(status)) return 4000;
  if (IDLE_STOPPED_STATUSES.has(status)) return 0;
  return 15000;
}

function initialState(windowStart) {
  const cached = readCachedOverview(windowStart);
  if (cached) {
    return { data: cached.data, etag: cached.etag, error: '', pending: false, refreshing: true, windowStart };
  }
  return { data: null, etag: '', error: '', pending: true, refreshing: true, windowStart };
}

export function useOverview(windowStart) {
  const [autoRefresh, setAutoRefreshState] = useState(readAutoRefresh);
  const [result, setResult] = useState(() => initialState(windowStart));

  const etagRef = useRef(result.etag);
  const dataRef = useRef(result.data);
  const autoRefreshRef = useRef(autoRefresh);
  const controllerRef = useRef(null);
  const timerRef = useRef(null);
  const windowRef = useRef(windowStart);
  const runRefreshRef = useRef(() => {});
  const prevAutoRefreshRef = useRef(autoRefresh);

  autoRefreshRef.current = autoRefresh;

  const setAutoRefresh = useCallback(value => {
    setAutoRefreshState(previous => {
      const next = typeof value === 'function' ? value(previous) : Boolean(value);
      writeAutoRefresh(next);
      return next;
    });
  }, []);

  useEffect(() => {
    windowRef.current = windowStart;
    const cached = readCachedOverview(windowStart);
    dataRef.current = cached ? cached.data : null;
    etagRef.current = cached ? cached.etag : '';
    setResult(initialState(windowStart));

    let disposed = false;

    const clearTimer = () => {
      if (timerRef.current) {
        clearTimeout(timerRef.current);
        timerRef.current = null;
      }
    };

    const schedule = data => {
      clearTimer();
      if (disposed) return;
      const delay = nextPollDelay(data, autoRefreshRef.current);
      if (delay > 0) {
        timerRef.current = setTimeout(() => {
          runRefresh(false);
        }, delay);
      }
    };

    async function runRefresh(force = false) {
      if (disposed) return;
      clearTimer();
      controllerRef.current?.abort();
      const controller = new AbortController();
      controllerRef.current = controller;
      setResult(previous => {
        if (previous.windowStart !== windowStart) return initialState(windowStart);
        return previous.refreshing ? previous : { ...previous, refreshing: true };
      });
      try {
        const response = await overview(windowStart, {
          signal: controller.signal,
          etag: force ? '' : etagRef.current,
          force,
        });
        if (disposed || controller.signal.aborted) return;
        if (response.notModified) {
          etagRef.current = response.etag || etagRef.current;
          setResult(previous => {
            if (previous.windowStart !== windowStart) return previous;
            return { ...previous, error: '', pending: false, refreshing: false, etag: etagRef.current };
          });
          schedule(dataRef.current);
        } else {
          dataRef.current = response.data;
          etagRef.current = response.etag;
          writeCachedOverview(windowStart, response.data, response.etag);
          setResult({
            data: response.data,
            etag: response.etag,
            error: '',
            pending: false,
            refreshing: false,
            windowStart,
          });
          schedule(response.data);
        }
      } catch (error) {
        if (disposed || controller.signal.aborted) return;
        setResult(previous => ({
          data: previous.windowStart === windowStart ? previous.data : dataRef.current,
          etag: previous.windowStart === windowStart ? previous.etag : etagRef.current,
          error: error.message,
          pending: false,
          refreshing: false,
          windowStart,
        }));
        schedule(dataRef.current);
      }
    }

    runRefreshRef.current = runRefresh;
    runRefresh(false);

    const onVisibilityChange = () => {
      if (document.hidden) {
        clearTimer();
      } else if (autoRefreshRef.current) {
        const status = String(dataRef.current?.simulation?.status ?? '').toUpperCase();
        if (!IDLE_STOPPED_STATUSES.has(status)) {
          runRefresh(false);
        }
      }
    };
    document.addEventListener('visibilitychange', onVisibilityChange);

    return () => {
      disposed = true;
      document.removeEventListener('visibilitychange', onVisibilityChange);
      controllerRef.current?.abort();
      clearTimer();
    };
  }, [windowStart]);

  useEffect(() => {
    const wasAuto = prevAutoRefreshRef.current;
    prevAutoRefreshRef.current = autoRefresh;
    if (!autoRefresh) {
      if (timerRef.current) {
        clearTimeout(timerRef.current);
        timerRef.current = null;
      }
      return;
    }
    if (!wasAuto) {
      const delay = nextPollDelay(dataRef.current, true);
      if (delay > 0 && !timerRef.current) {
        timerRef.current = setTimeout(() => {
          runRefreshRef.current(false);
        }, delay);
      }
    }
  }, [autoRefresh]);

  const reload = useCallback(() => {
    runRefreshRef.current(true);
  }, []);

  const visible = result.windowStart === windowStart ? result : initialState(windowStart);
  return {
    data: visible.data,
    error: visible.error,
    pending: visible.pending,
    refreshing: visible.refreshing,
    autoRefresh,
    setAutoRefresh,
    reload,
  };
}

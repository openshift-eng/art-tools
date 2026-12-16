import React, { useEffect, useState } from 'react';
import TimeDisplay from './TimeDisplay';

export function useRunList(url, request, refreshKey = 0) {
  const [state, setState] = useState({ url, data: null, loading: true, error: '' });
  useEffect(() => {
    const controller = new AbortController();
    let timer;
    let forceRefresh = refreshKey > 0;
    setState((previous) => previous.url === url ? { ...previous, loading: true } : { url, data: null, loading: true, error: '' });
    const schedule = (delay) => {
      timer = window.setTimeout(() => document.hidden ? schedule(5000) : load(), delay);
    };
    const load = async () => {
      let delay = 30000;
      try {
        const target = forceRefresh ? `${url}${url.includes('?') ? '&' : '?'}refresh=true` : url;
        forceRefresh = false;
        const data = await request(target, { signal: controller.signal });
        if (controller.signal.aborted) return;
        setState({ url, data, loading: false, error: '' });
        delay = data.cache ? (data.cache.refreshing || data.cache.warming ? 1000 : (data.cache.refreshIntervalSeconds || 60) * 1000) : null;
      } catch (cause) {
        if (controller.signal.aborted) return;
        setState((previous) => ({ ...previous, loading: false, error: cause.message }));
      }
      if (!controller.signal.aborted && delay !== null) schedule(delay);
    };
    load();
    return () => { controller.abort(); window.clearTimeout(timer); };
  }, [url, request, refreshKey]);
  return state.url === url ? state : { data: null, loading: true, error: '' };
}

export function RunListFreshness({ cache, loading, onRefresh }) {
  const refreshing = Boolean(loading || cache?.refreshing);
  return <div className="health-freshness run-list-freshness">
    {cache && <span className="count">{cache.warming ? 'Preparing run history…' : <>Data as of <TimeDisplay value={cache.updatedAt} /></>}</span>}
    <button type="button" className="health-refresh" disabled={refreshing} aria-busy={refreshing} onClick={onRefresh}>{refreshing ? 'Refreshing…' : 'Refresh'}</button>
    {cache?.stale && <span role="status">Run history may be out of date. Showing the last available data.</span>}
  </div>;
}

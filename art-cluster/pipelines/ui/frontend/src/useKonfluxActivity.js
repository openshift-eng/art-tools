import { useEffect, useState } from 'react';
import { requestSnapshot, validateSharedLoad } from './konfluxActivityUtils';

export default function useKonfluxActivity(request, enabled, { includeWorkerUsage = false, workerNamespace = '', namespace = '', sharedLoad = false } = {}) {
  const scope = JSON.stringify([enabled, includeWorkerUsage, workerNamespace, namespace, sharedLoad]);
  const [state, setState] = useState({ scope: '', data: null, error: '', loading: false });
  useEffect(() => {
    if (!enabled) return undefined;
    const controller = new AbortController();
    let inFlight = false;
    const refresh = async () => {
      if (document.hidden || inFlight || controller.signal.aborted) return;
      inFlight = true;
      setState((previous) => ({ ...(previous.scope === scope ? previous : { scope, data: null, error: '' }), loading: true }));
      try {
        const params = new URLSearchParams();
        if (namespace) params.set(sharedLoad ? 'access_namespace' : 'namespace', namespace);
        if (includeWorkerUsage) {
          params.set('worker_usage', 'true');
          if (workerNamespace && workerNamespace !== namespace) params.set('worker_namespace', workerNamespace);
        }
        const result = await requestSnapshot(request, `${sharedLoad ? '/api/konflux-load' : '/api/konflux-activity'}${params.size ? `?${params}` : ''}`, controller.signal, undefined, sharedLoad ? validateSharedLoad : undefined);
        if (!controller.signal.aborted) setState({ scope, data: result, error: '', loading: false });
      } catch (cause) {
        if (!controller.signal.aborted) setState((previous) => ({ ...previous, error: cause.message, loading: false }));
      } finally {
        inFlight = false;
      }
    };
    const onVisible = () => { if (!document.hidden) refresh(); };
    refresh();
    const timer = window.setInterval(refresh, 30000);
    document.addEventListener('visibilitychange', onVisible);
    return () => { controller.abort(); window.clearInterval(timer); document.removeEventListener('visibilitychange', onVisible); };
  }, [request, enabled, includeWorkerUsage, workerNamespace, namespace, sharedLoad, scope]);
  return state.scope === scope ? state : { data: null, error: '', loading: enabled };
}

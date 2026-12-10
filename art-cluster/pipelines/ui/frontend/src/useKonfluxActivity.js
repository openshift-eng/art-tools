import { useEffect, useState } from 'react';

export default function useKonfluxActivity(request, enabled, includeWorkerUsage = false) {
  const [data, setData] = useState(null);
  const [error, setError] = useState('');
  const [loading, setLoading] = useState(false);
  useEffect(() => {
    if (!enabled) return undefined;
    const controller = new AbortController();
    let inFlight = false;
    const refresh = async () => {
      if (document.hidden || inFlight || controller.signal.aborted) return;
      inFlight = true;
      setLoading(true);
      try {
        const result = await request(`/api/konflux-activity${includeWorkerUsage ? '?worker_usage=true' : ''}`, { signal: controller.signal });
        if (!controller.signal.aborted) { setData(result); setError(''); }
      } catch (cause) {
        if (!controller.signal.aborted) setError(cause.message);
      } finally {
        inFlight = false;
        if (!controller.signal.aborted) {
          setLoading(false);
        }
      }
    };
    const onVisible = () => { if (!document.hidden) refresh(); };
    refresh();
    const timer = window.setInterval(refresh, 30000);
    document.addEventListener('visibilitychange', onVisible);
    return () => { controller.abort(); window.clearInterval(timer); document.removeEventListener('visibilitychange', onVisible); };
  }, [request, enabled, includeWorkerUsage]);
  return { data, error, loading };
}

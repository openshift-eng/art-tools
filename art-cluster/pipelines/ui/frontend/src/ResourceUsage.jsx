import React, { useEffect, useState } from 'react';
import { viewHref } from './navigation';
import './resourceUsage.css';
import PipelineUsage, { RunRequestUsage } from './PipelineUsage';

const dateFormat = new Intl.DateTimeFormat(undefined, { month: 'short', day: 'numeric', timeZone: 'UTC' });
const timeFormat = new Intl.DateTimeFormat(undefined, { month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit', second: '2-digit' });
const date = day => dateFormat.format(new Date(day + 'T00:00:00Z'));
const percent = value => value == null ? '—' : `${value > 0 && value < 1 ? '<1' : Math.round(value)}%`;
const units = (value, resource) => value == null ? '—' :
  resource === 'cpu' ? (value < 1 ? `${(value > 0 && value < .001 ? '<1' : Math.round(value * 1000))} mCPU` : `${value.toFixed(2)} cores`) :
  value < 2 ** 30 ? `${Math.round(value / 2 ** 20)} MiB` : `${(value / 2 ** 30).toFixed(2)} GiB`;
const positive = value => Number.isFinite(value) && value > 0 ? value : null;

function PodPeak({ containers, resource }) {
  // CPU and memory can peak in different steps with different resource settings.
  const step = containers.reduce((best, current) => {
    const value = current[resource];
    return Number.isFinite(value) && value >= 0 && (!best || value > best[resource]) ? current : best;
  }, null);
  if (!step) return <span>—</span>;

  const value = step[resource];
  const request = positive(step[resource + 'Request']);
  const limit = positive(step[resource + 'Limit']);
  const used = request ? 100 * value / request : null;
  const band = !request ? 'unknown' : value > request ? 'over' : used >= 80 ? 'near' : 'normal';
  const scale = Math.max(value, request ?? 0, limit ?? 0);
  const position = amount => `${100 * amount / scale}%`;
  const label = request ? `${percent(used)} of request` : 'No request';

  return <>
    <span>{units(value, resource)} · {label}</span>
    {(request || limit) && <>
      <div className="resource-window-track" aria-hidden="true">
        <span className={`peak-${band}`} style={{ width: position(value) }} />
        {request && request !== limit && <i className="peak-request" style={{ left: position(request) }} />}
        {limit && <i className="peak-limit" style={{ left: position(limit) }} />}
      </div>
      <small>{request && `Request ${units(request, resource)} · `}{limit ? `Limit ${units(limit, resource)}` : 'No limit'}</small>
    </>}
  </>;
}

function labelPods({ name, pods }) {
  const prefix = name + '-';
  const labels = pods.map(pod => pod.pipelineTask ||
    (pod.task?.startsWith(prefix) && pod.task.slice(prefix.length)) || pod.task || pod.name);
  const counts = new Map();
  for (const label of labels) counts.set(label, (counts.get(label) || 0) + 1);
  return pods.map((pod, index) => ({
    ...pod, label: counts.get(labels[index]) > 1 ? `${labels[index]} · Pod ${index + 1}` : labels[index],
  }));
}

function PodTimeline({ pods }) {
  const entries = pods.map(pod => ({
    ...pod,
    first: Date.parse(pod.startedAt),
    last: Date.parse(pod.finishedAt),
  }));
  const timestamps = entries.flatMap(pod => [pod.first, pod.last]).filter(Number.isFinite);
  const first = Math.min(...timestamps);
  const last = Math.max(...timestamps);
  const span = Math.max(last - first, 1000);
  return <section className="resource-pod-timeline" aria-label="Pod execution and resource peaks">
    <h3>Pod execution and resource peaks</h3>
    <p className="muted">Times are local. Each peak uses the request and limit of the step that reached it. A dashed line marks the request and a solid line marks the limit.</p>
    <div className="table-wrap"><table className="data-table">
      <thead><tr><th>Task</th><th>Step execution window</th><th>CPU peak</th><th>Memory peak</th></tr></thead>
      <tbody>{entries.map(pod => <tr key={pod.name}>
        <td className="resource-task-label">
          <strong>{pod.label}</strong>
          <details>
            <summary>Show identifiers</summary>
            <dl>
              {pod.task && <><dt>TaskRun</dt><dd>{pod.task}</dd></>}
              <dt>Pod</dt><dd>{pod.name}</dd>
            </dl>
          </details>
        </td>
        <td className="resource-timeline-window">{Number.isFinite(pod.first) || Number.isFinite(pod.last) ?
          <>
            <span>{Number.isFinite(pod.first) ? timeFormat.format(pod.first) : 'Start unavailable'} → {Number.isFinite(pod.last) ? timeFormat.format(pod.last) : 'End unavailable'}</span>
            <div className="resource-window-track" aria-hidden="true">
              <span style={{
                left: `${100 * ((Number.isFinite(pod.first) ? pod.first : pod.last) - first) / span}%`,
                width: `${Number.isFinite(pod.first) && Number.isFinite(pod.last) ? 100 * Math.max(pod.last - pod.first, 0) / span : 0}%`,
              }} />
            </div>
          </> : <small>Timing unavailable</small>}</td>
        {['cpu', 'memory'].map(resource =>
          <td key={resource} className={`resource-pod-metric resource-${resource}`}>
            <PodPeak containers={pod.containers} resource={resource} />
          </td>)}
      </tr>)}</tbody>
    </table></div>
  </section>;
}

function UsageOverTime({ detail, pods, request }) {
  const [podName, setPodName] = useState(pods[0]?.name || '');
  const [history, setHistory] = useState(null);
  const [error, setError] = useState('');
  useEffect(() => {
    if (!podName) return undefined;
    const controller = new AbortController();
    setHistory(null);
    setError('');
    const query = new URLSearchParams({ pod: podName });
    request(`/api/resource-usage/runs/${encodeURIComponent(detail.uid)}/timeline?${query}`, { signal: controller.signal })
      .then(value => { if (!controller.signal.aborted) setHistory(value); })
      .catch(cause => { if (!controller.signal.aborted) setError(cause.message); });
    return () => controller.abort();
  }, [detail.uid, podName, request]);
  if (!podName) return null;
  const samples = history?.samples || [];
  return <section className="resource-time-history">
    <div className="resource-toolbar"><h3>Usage during execution</h3>
      <label>Task pod <select value={podName} onChange={event => setPodName(event.target.value)}>
        {pods.map(pod => <option key={pod.name} value={pod.name}>{pod.label}</option>)}
      </select></label>
    </div>
    {error && <p role="alert">{error}</p>}
    {!history && !error && <p role="status">Loading CPU and memory history…</p>}
    {history && !samples.length && <p>{history.reason || 'No usage samples are available.'}</p>}
    {samples.length > 0 && <>
      <div className="resource-chart-grid">{['cpu', 'memory'].map(resource => {
        const measured = samples.filter(point => point[resource] != null);
        if (!measured.length) return <p key={resource}>No {resource} samples are available.</p>;
        const peak = measured.reduce((best, point) => point[resource] > best[resource] ? point : best);
        const maximum = Math.max(peak[resource] * 1.15, resource === 'cpu' ? .01 : 2 ** 20);
        const first = samples[0].time;
        const span = Math.max(samples.at(-1).time - first, 1);
        const x = point => 54 + 416 * (point.time - first) / span;
        const y = point => 166 - 142 * point[resource] / maximum;
        let points = '';
        let previous = null;
        for (const point of samples) {
          if (point[resource] == null) { previous = null; continue; }
          const connected = previous != null && !point.breakBefore?.includes(resource) && (history.version === 2 || point.time - previous <= history.stepSeconds * 1.6);
          points += `${connected ? 'L' : 'M'}${x(point)},${y(point)} `;
          previous = point.time;
        }
        return <section key={resource} className={`resource-card resource-${resource}`}>
          <h3>{resource === 'cpu' ? 'CPU' : 'Memory'} over time</h3>
          <div className="resource-peak"><strong>{units(peak[resource], resource)}</strong></div>
          <p className="resource-balance">Sampled peak at {timeFormat.format(peak.time * 1000)}</p>
          <svg className="resource-time-chart" viewBox="0 0 490 205" role="img" aria-label={`${resource} usage over execution. Sampled peak ${units(peak[resource], resource)} at ${timeFormat.format(peak.time * 1000)}.`}>
            {[0, .5, 1].map(fraction => <g key={fraction}>
              <line x1="54" x2="470" y1={166 - 142 * fraction} y2={166 - 142 * fraction} className="resource-time-grid" />
              <text x="48" y={170 - 142 * fraction} textAnchor="end">{units(maximum * fraction, resource)}</text>
            </g>)}
            <path d={points} fill="none" stroke="var(--usage-accent)" strokeWidth="2.5" />
            {measured.map(point => <circle key={point.time} cx={x(point)} cy={y(point)} r={point === peak ? 4 : 2} fill="var(--usage-accent)" tabIndex="0">
              <title>{timeFormat.format(point.time * 1000)} · {units(point[resource], resource)}</title>
            </circle>)}
            <text x="54" y="192">{new Date(first * 1000).toLocaleTimeString([], {hour: '2-digit', minute: '2-digit'})}</text>
            <text x="470" y="192" textAnchor="end">{new Date(samples.at(-1).time * 1000).toLocaleTimeString([], {hour: '2-digit', minute: '2-digit'})}</text>
          </svg>
        </section>;
      })}</div>
      <p className="resource-chart-caption">Total usage across Tekton step containers in the selected pod. Times use your local time zone. Queried at {history.stepSeconds}-second resolution. The displayed points preserve sampled peaks and troughs.</p>
    </>}
  </section>;
}

export function ResourceDetail({ detail, formatDate, onClose, request }) {
  const pods = labelPods(detail.summary);
  return <section id="resource-run-details" className="panel resource-detail" aria-label="Run resource details">
    <div className="resource-toolbar">
      <h2>{detail.summary.name}</h2>
      <button type="button" onClick={onClose}>Close details</button>
    </div>
    <p><a href={viewHref({ kind: 'run', namespace: detail.namespace, name: detail.summary.name, uid: detail.uid })}>
      Open PipelineRun</a> · {formatDate(detail.completed)} · {detail.outcome} · {({ complete: 'All steps sampled', partial: 'Some steps sampled', missing: 'No samples' })[detail.summary.coverage] || 'Unknown coverage'}</p>
    {pods.length === 0 && <p>No task pods were available when this run was archived.</p>}
    <UsageOverTime detail={detail} pods={pods} request={request} />
    {pods.length > 0 && <PodTimeline pods={pods} />}
    {pods.map(pod => <div key={pod.name}>
      <h3>{pod.label}</h3>
      {pod.schedulingSeconds != null && <p className="muted">Scheduled after {Math.round(pod.schedulingSeconds)}s</p>}
      <div className="table-wrap"><table className="data-table">
        <thead><tr><th>Container</th><th>Resource</th><th>Peak</th><th>Request</th><th>Limit</th><th>Samples</th><th>Signals</th></tr></thead>
        <tbody>{pod.containers.flatMap(step => ['cpu', 'memory'].map(resource => <tr key={step.name + resource}>
          <td>{step.name}</td><td>{resource === 'cpu' ? 'CPU' : 'Memory'}</td>
          <td>{units(step[resource], resource)}
            {resource === 'memory' && step.memoryLifetime != null && <small>Lifetime max {units(step.memoryLifetime, resource)}</small>}
          </td>
          {['Request', 'Limit'].map(kind => <td key={kind}>{units(step[resource + kind], resource)}
            {step[resource + kind + 'Pct'] != null && <small>{percent(step[resource + kind + 'Pct'])} used</small>}
          </td>)}
          <td>{step[resource + 'Samples'] ?? '—'}</td>
          <td>{resource === 'cpu' && step.throttledPeriods > 0 ? `${Math.round(step.throttledPeriods)} throttled periods` :
            resource === 'memory' && step.oom ? 'OOM killed' : '—'}</td>
        </tr>))}</tbody>
      </table></div>
    </div>)}
  </section>;
}

export default function ResourceUsage({ namespace, request, formatDate }) {
  const [pipeline, setPipeline] = useState('');
  const [applied, setApplied] = useState({ pipeline: '' });
  const [days, setDays] = useState('30');
  const [resource, setResource] = useState('cpu');
  const [data, setData] = useState(null);
  const [pipelines, setPipelines] = useState([]);
  const [error, setError] = useState('');
  const [selection, setSelection] = useState(null);
  const [detail, setDetail] = useState(null);
  const [detailError, setDetailError] = useState('');
  const [before, setBefore] = useState('');
  useEffect(() => {
    const controller = new AbortController();
    setData(null);
    setError('');
    const query = new URLSearchParams({ namespace, pipeline: applied.pipeline, days, mode: 'all' });
    if (before) {
      query.set('before', before.completed);
      query.set('before_uid', before.uid);
    }
    request(`/api/resource-usage?${query}`, { signal: controller.signal })
      .then(result => {
        if (!controller.signal.aborted) {
          setData(result);
          setPipelines(previous => [...new Set([...previous, ...result.daily.map(row => row.pipeline)])].sort());
        }
      })
      .catch(cause => { if (!controller.signal.aborted) setError(cause.message); });
    return () => controller.abort();
  }, [namespace, applied, days, before, request]);
  useEffect(() => {
    if (!selection) return undefined;
    const controller = new AbortController();
    request(`/api/resource-usage/runs/${encodeURIComponent(selection.uid)}`, { signal: controller.signal })
      .then(result => { if (!controller.signal.aborted) setDetail(result); })
      .catch(cause => { if (!controller.signal.aborted) setDetailError(cause.message); });
    return () => controller.abort();
  }, [selection, request]);
  useEffect(() => {
    if (detail) document.getElementById('resource-run-details')?.scrollIntoView({ block: 'start' });
  }, [detail]);
  function selectRun(next) {
    if (next && next === selection?.uid && detail) {
      document.getElementById('resource-run-details')?.scrollIntoView({ block: 'start' });
      return;
    }
    setDetail(null);
    setDetailError('');
    setSelection(next ? { uid: next } : null);
  }
  const rows = data?.daily || [];

  return <div className="resource-workspace">
    <header className="resource-page-heading"><h1>Pod Usage</h1>
      <p>See what each pipeline uses compared with its requests. Hover a graph dot to identify the run, or click it to explore pod usage and peak times.</p>
    </header>
    <form className="toolbar resource-toolbar" onSubmit={event => { event.preventDefault(); setBefore(''); selectRun(''); setApplied({ pipeline: pipeline.trim() }); }}>
      <label>Pipeline <select value={pipeline} onChange={event => setPipeline(event.target.value)}>
        <option value="">All pipelines</option>
        {pipelines.map(name => <option key={name} value={name}>{name}</option>)}
      </select></label>
      <label>Resource <select value={resource} onChange={event => setResource(event.target.value)}>
        <option value="cpu">CPU average usage</option>
        <option value="memory">Memory average usage</option>
      </select></label>
      <label>Period <select value={days} onChange={event => { setBefore(''); selectRun(''); setDays(event.target.value); }}>
        {[7, 30, 90].map(day => <option key={day} value={day}>{day} days{day === 90 ? ' · daily averages' : ''}</option>)}
      </select></label>
      <button className="resource-apply" type="submit">Apply</button>
    </form>
    {error && <p role="alert">{error}</p>}
    {!data && !error && <p role="status">Loading resource usage…</p>}
    {data && <>
      <p className="muted observability-freshness">{data.averageCollectedAt
        ? <>Averages last collected {formatDate(data.averageCollectedAt)}</>
        : 'Averages are being collected'} · collector runs every 15 minutes</p>
      <section className="resource-overview" aria-label="Pipeline resource averages">
        <div className="resource-overview-heading"><h2>{resource === 'cpu' ? 'CPU' : 'Memory'} usage by pipeline</h2></div>
        <p className="resource-chart-caption">Includes successful and failed runs. {Number(days) > 30 ? 'Each point is a daily average.' : 'Each dot is one PipelineRun.'} Values are averages per measured task pod, rather than a sum of pods that may run at different times.</p>
        {data.samplesTruncated && <p role="status">Graphs show the latest 5,000 runs. Select one pipeline or tenant to narrow the results.</p>}
        {rows.length ? <PipelineUsage rows={rows} samples={data.samples || []} daily={Number(days) > 30} resource={resource} formatValue={units} onSelectRun={selectRun} onSelectPipeline={name => {
          setPipeline(name); setApplied({ pipeline: name }); setBefore(''); selectRun('');
        }} /> : <p className="resource-chart-empty">No archived runs match these filters.</p>}
        <p className="resource-chart-caption">{Number(days) > 30 ? 'The 90-day view uses daily averages grouped by completion date in UTC. Individual run dots are available in the 7-day and 30-day views. ' : ''}Memory shows working set. Requests are compared only when configured for all measured pods. Check run peaks before changing requests or limits.</p>
      </section>
      {detail ? <ResourceDetail key={detail.uid} detail={detail} request={request} onClose={() => selectRun('')} formatDate={formatDate} /> :
        selection && <p role={detailError ? 'alert' : 'status'}>{detailError || 'Loading run details…'}</p>}
      <section className="panel">
        <h2>Explore a run</h2>
        <p>Select a run to see CPU and memory over time and when each sampled peak occurred. Bars show the highest step usage as a percentage of its request. Run details cover the last 30 days.</p>
        <div className="table-wrap"><table className="data-table">
          <thead><tr><th>Run</th><th>Completed</th><th>Outcome</th><th>Coverage</th><th>CPU peak / request</th>
            <th>Memory peak / request</th></tr></thead>
          <tbody>{data.runs.map(run => <tr key={run.uid}>
            <td><button type="button" className="resource-run-link" title={run.namespace} onClick={() => selectRun(run.uid)}>{run.summary.name}<span className="resource-view-graphs">View usage graphs →</span></button>
            </td>
            <td>{formatDate(run.completed)}</td><td>{run.outcome}{run.summary.oom ? ' · OOM' : ''}</td>
            <td>{({ complete: 'All steps sampled', partial: 'Some steps sampled', missing: 'No samples' })[run.summary.coverage] || 'Unknown'}</td>
            {['cpu', 'memory'].map(resource =>
              <td key={resource}><RunRequestUsage resource={resource} value={run.summary[resource + 'RequestPct']} /></td>)}
          </tr>)}</tbody>
        </table></div>
        {!data.runs.length && <p>No per-run summaries match these filters.</p>}
        {before && <button type="button" onClick={() => setBefore('')}>Back to latest</button>}
        {data.runs.length === 100 && <button type="button" onClick={() => setBefore(data.runs.at(-1))}>Older runs</button>}
      </section>
    </>}
  </div>;
}

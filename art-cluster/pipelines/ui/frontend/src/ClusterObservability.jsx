import React, { useEffect, useState } from 'react';

const percent = (value, total) => value == null || !total ? '—' : `${Math.round(100 * value / total)}%`;
const valueLabel = (value, resource) => value == null ? '—' :
  resource === 'cpu' ? `${value.toFixed(1)} cores` : `${(value / 2 ** 30).toFixed(1)} GiB`;
const statusLabel = value => value ? value.replace(/([a-z])([A-Z])/g, '$1 $2') : 'Unavailable';
const candidateCount = scaleDown => scaleDown?.candidates ?? (scaleDown?.status === 'NoCandidates' ? 0 : 'Unavailable');
const sum = (rows, field) => rows.length && rows.every(row => row[field] != null)
  ? rows.reduce((total, row) => total + row[field], 0) : null;

function NodeChart({ data, resource }) {
  const rows = data.nodes;
  const points = data.history[resource] || [];
  const capacity = sum(rows, resource + 'Capacity');
  const allocatable = sum(rows, resource + 'Allocatable');
  const reserved = sum(rows, resource + 'Requests');
  const current = sum(rows, resource);
  const maximum = Math.max(capacity || 0, reserved || 0, ...points.map(point => point.usage), 1) * 1.1;
  const first = points[0]?.time;
  const span = Math.max((points.at(-1)?.time ?? 0) - (first ?? 0), 1);
  const x = point => 65 + 405 * (point.time - first) / span;
  const y = value => 164 - 140 * value / maximum;
  const baselines = [
    { name: 'Node capacity', value: capacity, kind: 'capacity' },
    { name: 'Allocatable to pods', value: allocatable, kind: 'allocatable' },
    { name: 'Pod requests now', value: reserved, kind: 'request' },
  ].filter(line => line.value != null);
  let previous = null;
  const path = points.map(point => {
    const connected = previous && point.time - previous.time <= 1800;
    previous = point;
    return `${connected ? 'L' : 'M'}${x(point)},${y(point.usage)}`;
  }).join(' ');
  return <section className={`resource-card resource-${resource}`}>
    <h2>{resource === 'cpu' ? 'CPU' : 'Memory'} across compute workers</h2>
    <div className="resource-peak"><strong>{valueLabel(current, resource)}</strong><span>used now · {percent(current, capacity)} of capacity</span></div>
    <p className="resource-card-meaning">Pod requests {valueLabel(reserved, resource)} · allocatable {valueLabel(allocatable, resource)}</p>
    {points.length ? <svg className="pipeline-usage-chart" viewBox="0 0 495 200" role="img" aria-label={resource + ' consumption over the last 24 hours'}>
      {[0, .5, 1].map(fraction => <g key={fraction}>
        <line x1="65" x2="470" y1={164 - 140 * fraction} y2={164 - 140 * fraction} className="resource-time-grid" />
        <text x="59" y={168 - 140 * fraction} textAnchor="end">{valueLabel(maximum * fraction, resource)}</text>
      </g>)}
      {baselines.map(line => <g className={`node-line-${line.kind}`} key={line.kind}>
        <line x1="65" x2="470" y1={y(line.value)} y2={y(line.value)} />
      </g>)}
      <path d={path} fill="none" stroke="var(--usage-accent)" strokeWidth="2.5" />
      {points.map(point => <circle key={point.time} cx={x(point)} cy={y(point.usage)} r="2" fill="var(--usage-accent)" tabIndex="0">
        <title>{new Date(point.time * 1000).toLocaleString()} · {valueLabel(point.usage, resource)}</title>
      </circle>)}
      <text x="65" y="190">{new Date(first * 1000).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })}</text>
      <text x="470" y="190" textAnchor="end">{new Date(points.at(-1).time * 1000).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })}</text>
    </svg> : <p className="resource-chart-empty">A complete history for the current compute workers is unavailable.</p>}
    <div className="pipeline-usage-legend">
      <span><i />Usage history</span>
      {baselines.map(line => <span key={line.kind}><i className={`node-legend-${line.kind}`} />{line.name}</span>)}
    </div>
  </section>;
}

function Nodes({ data }) {
  const [resource, setResource] = useState('cpu');
  const nodes = [...data.nodes].sort((a, b) => (b[resource] ?? -1) / b[resource + 'Capacity'] - (a[resource] ?? -1) / a[resource + 'Capacity']);
  return <>
    <div className="resource-chart-grid"><NodeChart data={data} resource="cpu" /><NodeChart data={data} resource="memory" /></div>
    <p className="resource-chart-caption">Usage includes all workloads and the operating system on compute workers. Infrastructure and control-plane nodes are excluded. Baselines show current capacity and requests. History covers the current worker set over 24 hours.</p>
    <section className="panel">
      <div className="resource-toolbar"><h2>Per-node headroom</h2>
        <label>Resource <select value={resource} onChange={event => setResource(event.target.value)}><option value="cpu">CPU</option><option value="memory">Memory</option></select></label>
      </div>
      <p className="muted">Scheduling headroom is allocatable capacity minus pod requests. Physical headroom is node capacity minus current usage. The 7-day p95 shows the usage level exceeded in 5% of sampled intervals.</p>
      <div className="table-wrap"><table className="data-table">
        <thead><tr><th>Node</th><th>Used now</th><th>7-day p95 usage</th><th>Pod requests / allocatable</th><th>Scheduling headroom</th><th>Physical headroom now</th></tr></thead>
        <tbody>{nodes.map(node => <tr key={node.name}>
          <td>{node.name}<small>{!node.ready ? 'Not ready' : node.cordoned ? 'Cordoned' : 'Ready'}</small></td>
          <td><div className="node-usage-value"><strong>{node[resource] == null ? 'Unavailable' : `${percent(node[resource], node[resource + 'Capacity'])} used`}</strong>
            <small>{valueLabel(node[resource], resource)} of {valueLabel(node[resource + 'Capacity'], resource)}</small>
            {node[resource] != null && <progress max="100" value={100 * node[resource] / node[resource + 'Capacity']}
              aria-label={`${resource === 'cpu' ? 'CPU' : 'Memory'} capacity used on ${node.name}`} />}
          </div></td>
          <td>{valueLabel(node[resource + 'P95'], resource)}</td>
          <td>{valueLabel(node[resource + 'Requests'], resource)} / {valueLabel(node[resource + 'Allocatable'], resource)}</td>
          <td>{valueLabel(node[resource + 'Requests'] == null ? null : node[resource + 'Allocatable'] - node[resource + 'Requests'], resource)}</td>
          <td>{valueLabel(node[resource] == null ? null : node[resource + 'Capacity'] - node[resource], resource)}</td>
        </tr>)}</tbody>
      </table></div>
    </section>
  </>;
}

export function Scaling({ data }) {
  const autoscaler = data.autoscaler || {};
  const health = autoscaler.clusterWide?.health;
  const scaleDown = autoscaler.clusterWide?.scaleDown;
  const candidates = candidateCount(scaleDown);
  const events = data.scaleDownEvents;
  const pending = data.pending ?? [];
  const pendingAvailable = data.pendingTotal != null;
  return <>
    <div className="observability-stats">
      <section className="resource-card"><h2>Cluster Autoscaler</h2><strong>{health?.status || 'Unavailable'}</strong><p>{statusLabel(autoscaler.clusterWide?.scaleUp?.status)}</p></section>
      <section className="resource-card"><h2>Scale-down candidates</h2><strong>{candidates ?? 'Unavailable'}</strong><p>Nodes being considered for removal</p></section>
      <section className="resource-card"><h2>Pending ART task pods</h2>
        <strong>{data.pendingTotal ?? 'Unavailable'}{data.pendingPartial && ' (partial)'}</strong>
        {pendingAvailable && <p>{pending.filter(pod => pod.schedulingBlocked).length} shown with scheduling blockers</p>}
      </section>
      <section className="resource-card"><h2>Vertical Pod Autoscaler</h2><strong>{data.vpaInstalled == null ? 'Unavailable' : data.vpaInstalled ? 'API installed' : 'API absent'}</strong><p>VPA provides pod sizing recommendations</p></section>
    </div>
    <section className="panel"><h2>Node groups</h2>
      <p className="muted">Bounds and activity reported by Cluster Autoscaler. These are its observed node-group settings.</p>
      <div className="table-wrap"><table className="data-table">
        <thead><tr><th>Node group</th><th>Ready</th><th>Target</th><th>Minimum</th><th>Maximum</th><th>Candidates</th><th>Scale up</th><th>Scale down</th></tr></thead>
        <tbody>{(autoscaler.nodeGroups || []).map(group => <tr key={group.name}>
          <td>{group.name.split('/').at(-1)}<small>{group.health?.status || 'Unavailable'}</small></td>
          <td>{group.health?.nodeCounts?.registered?.ready ?? '—'}</td><td>{group.health?.cloudProviderTarget ?? '—'}</td>
          <td>{group.health?.minSize ?? '—'}</td><td>{group.health?.maxSize ?? '—'}</td>
          <td>{candidateCount(group.scaleDown)}</td>
          <td>{statusLabel(group.scaleUp?.status)}</td><td>{statusLabel(group.scaleDown?.status)}</td>
        </tr>)}</tbody>
      </table></div>
      {!autoscaler.nodeGroups?.length && <p>Node-group status is unavailable.</p>}
      {autoscaler.time && <p className="muted">Autoscaler report {autoscaler.time}</p>}
    </section>
    <section className="panel"><h2>Recent scale-down events</h2>
      <p className="muted">Confirmed autoscaler activity over the last 24 hours, limited by Kubernetes event retention. These events describe removal decisions. Future candidates are shown as counts only. Repeated events show their most recent occurrence.</p>
      {!events?.available && <p role="status">Scale-down event history is unavailable or incomplete.</p>}
      {events?.items?.length > 0 ? <div className="table-wrap"><table className="data-table scale-down-events">
        <thead><tr><th>Node</th><th>Last occurrence</th><th>Outcome</th><th>Details</th></tr></thead>
        <tbody>{events.items.map(event => <tr key={event.uid}><td><strong>{event.node}</strong></td>
          <td><time dateTime={event.timestamp}>{new Date(event.timestamp).toLocaleString()}</time>{event.count > 1 && <small>{event.count} occurrences</small>}</td>
          <td><strong>{event.outcome}</strong></td><td>{event.message}<small>{event.reason}</small></td></tr>)}</tbody>
      </table></div> : events?.available && <p>No scale-down events are retained in the available window.</p>}
      {events?.truncated && <p>Showing the most recent available events. The event scan or display limit was reached.</p>}
    </section>
    <section className="panel"><h2>Pending ART task pods</h2>
      {!pendingAvailable && <p role="status">Pending task pod data is unavailable.</p>}
      {data.pendingPartial && <p role="status">Pending task pod data is incomplete. Counts include only pods returned by successful requests.</p>}
      {pending.length > 0 && <div className="table-wrap"><table className="data-table">
        <thead><tr><th>Pod / PipelineRun</th><th>Tenant</th><th>Age</th><th>Reason</th><th>Details</th></tr></thead>
        <tbody>{pending.map(pod => <tr key={pod.namespace + pod.name}>
          <td>{pod.name}<small>{pod.run}</small></td><td>{pod.namespace}</td>
          <td>{Math.floor(pod.waitingSeconds / 60)} min</td><td>{statusLabel(pod.reason)}</td><td>{pod.message || 'Awaiting pod status details'}</td>
        </tr>)}</tbody>
      </table></div>}
      {data.pendingTotal === 0 && !data.pendingPartial && <p>No pending task pods were found in the configured ART tenants.</p>}
      {data.pendingTotal > 100 && <p>The oldest 100 pending pods from available results are shown.</p>}
    </section>
  </>;
}

export default function ClusterObservability({ kind, request }) {
  const [snapshot, setData] = useState(null);
  const data = snapshot?.kind === kind ? snapshot.data : null;
  const [failure, setFailure] = useState(null);
  const error = failure?.kind === kind ? failure.message : null;
  const [attempt, setAttempt] = useState(0);
  const nodes = kind === 'node-usage';
  useEffect(() => {
    const controller = new AbortController();
    let loading = false;
    setData(null);
    setFailure(null);
    const refresh = async () => {
      if (loading) return;
      loading = true;
      try {
        const result = await request('/api/observability/' + (nodes ? 'nodes' : 'scaling'), { signal: controller.signal });
        if (!controller.signal.aborted) { setData({ kind, data: result }); setFailure(null); }
      } catch (cause) {
        if (!controller.signal.aborted) setFailure({ kind, message: cause.message });
      } finally { loading = false; }
    };
    refresh();
    const interval = setInterval(refresh, 60000);
    return () => { controller.abort(); clearInterval(interval); };
  }, [nodes, request, attempt]);
  return <div className="resource-workspace">
    <header className="resource-page-heading observability-page-heading">
      <div><h1>{nodes ? 'Node Usage' : 'Scaling & Scheduling'}</h1><p>{nodes
        ? 'Worker-node consumption, resource reservations, and room for bursts.'
        : 'Node autoscaling health and scheduling blockers across ART tenants.'}</p></div>
      <button type="button" onClick={() => setAttempt(value => value + 1)}>Refresh</button>
    </header>
    {error && <p role="alert">{error}</p>}
    {!data && !error && <p role="status">Loading live cluster data…</p>}
    {data && <>
      <p className="muted observability-freshness">Collected {new Date(data.collectedAt).toLocaleString()} · refreshes every minute · cluster-wide</p>
      {data.errors?.map(message => <p role="alert" key={message}>{message}</p>)}
      {nodes ? <Nodes data={data} /> : <Scaling data={data} />}
    </>}
  </div>;
}

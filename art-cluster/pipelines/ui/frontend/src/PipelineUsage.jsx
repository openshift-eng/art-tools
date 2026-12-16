import React from 'react';
import PipelineRunGraph from './PipelineRunGraph';

const dayLabel = day => new Date(day + 'T00:00:00Z').toLocaleDateString(undefined, {
  month: 'short', day: 'numeric', timeZone: 'UTC',
});

export function groupPipelineUsage(rows, resource) {
  const pipelines = new Map();
  for (const row of rows) {
    const pipeline = pipelines.get(row.pipeline) ?? {
      name: row.pipeline, runs: 0, tenants: new Set(), days: new Map(),
    };
    pipeline.runs += row.runs;
    pipeline.tenants.add(row.namespace);
    const point = pipeline.days.get(row.day) ?? {
      day: row.day, usage: 0, request: 0, limit: 0, pods: 0, requestPods: 0, limitPods: 0,
    };
    const value = row.averages?.[resource];
    if (value?.pods > 0 && value.usage != null) {
      point.usage += value.usage * value.pods;
      point.pods += value.pods;
      if (value.request != null) {
        point.request += value.request * value.requestPods;
        point.requestPods += value.requestPods;
      }
      if (value.limit != null) {
        point.limit += value.limit * value.limitPods;
        point.limitPods += value.limitPods;
      }
    }
    pipeline.days.set(row.day, point);
    pipelines.set(row.pipeline, pipeline);
  }
  return [...pipelines.values()].sort((a, b) => a.name.localeCompare(b.name)).map(pipeline => {
    const raw = [...pipeline.days.values()].sort((a, b) => a.day.localeCompare(b.day));
    const pods = raw.reduce((sum, point) => sum + point.pods, 0);
    return {
      ...pipeline, pods,
      usage: pods ? raw.reduce((sum, point) => sum + point.usage, 0) / pods : null,
      request: pods && raw.reduce((sum, point) => sum + point.requestPods, 0) === pods
        ? raw.reduce((sum, point) => sum + point.request, 0) / pods : null,
      limit: pods && raw.reduce((sum, point) => sum + point.limitPods, 0) === pods
        ? raw.reduce((sum, point) => sum + point.limit, 0) / pods : null,
      days: raw.map(point => ({
        ...point,
        usage: point.pods ? point.usage / point.pods : null,
        request: point.pods && point.requestPods === point.pods ? point.request / point.pods : null,
        limit: point.pods && point.limitPods === point.pods ? point.limit / point.pods : null,
      })),
    };
  });
}

function UsageChart({ pipeline, resource, formatValue }) {
  const points = pipeline.days;
  const values = points.flatMap(point => ['usage', 'request', 'limit'].map(key => point[key])).filter(value => value != null);
  const maximum = Math.max(...values, resource === 'cpu' ? .01 : 2 ** 20) * 1.15;
  const first = Date.parse(points[0].day);
  const last = Date.parse(points.at(-1).day);
  const x = point => first === last ? 267 : 65 + 405 * (Date.parse(point.day) - first) / (last - first);
  const y = value => 162 - 138 * value / maximum;
  const series = [
    { key: 'usage', title: 'Average usage' },
    { key: 'request', title: 'Average request' },
    { key: 'limit', title: 'Average limit' },
  ].filter(line => points.some(point => point[line.key] != null));
  return <>
    <svg className="pipeline-usage-chart" viewBox="0 0 495 200" role="img"
      aria-label={`${pipeline.name} daily average ${resource === 'cpu' ? 'CPU' : 'memory'} per task pod`}>
      {[0, .5, 1].map(fraction => <g key={fraction}>
        <line x1="65" x2="470" y1={162 - 138 * fraction} y2={162 - 138 * fraction} className="resource-time-grid" />
        <text x="59" y={166 - 138 * fraction} textAnchor="end">{formatValue(maximum * fraction, resource)}</text>
      </g>)}
      {series.map(line => {
        let previous = null;
        const path = points.map(point => {
          if (point[line.key] == null) { previous = null; return ''; }
          const connected = previous && Date.parse(point.day) - Date.parse(previous.day) <= 86400000;
          previous = point;
          return `${connected ? 'L' : 'M'}${x(point)},${y(point[line.key])}`;
        }).join(' ');
        return <g key={line.key} className={`pipeline-series-${line.key}`}>
          <path d={path} fill="none" strokeWidth={line.key === 'usage' ? 2.5 : 1.5} />
          {points.filter(point => point[line.key] != null).map(point =>
            <circle key={point.day} cx={x(point)} cy={y(point[line.key])} r={line.key === 'usage' ? 3.5 : 2} tabIndex="0">
              <title>{dayLabel(point.day)} UTC · {line.title} {formatValue(point[line.key], resource)} · {point.pods} sampled task pods</title>
            </circle>)}
        </g>;
      })}
      {first === last ? <text x="267" y="187" textAnchor="middle">{dayLabel(points[0].day)}</text> : <>
        <text x="65" y="187">{dayLabel(points[0].day)}</text>
        <text x="470" y="187" textAnchor="end">{dayLabel(points.at(-1).day)}</text>
      </>}
    </svg>
    <div className="pipeline-usage-legend">{series.map(line =>
      <span key={line.key}><i className={`pipeline-legend-${line.key}`} />{line.title}</span>)}</div>
  </>;
}

export default function PipelineUsage({ rows, samples = [], daily = false, resource, formatValue, onSelectPipeline, onSelectRun }) {
  const pipelines = groupPipelineUsage(rows, resource);
  return <div className="resource-chart-grid">{pipelines.map(pipeline => {
    const share = pipeline.usage != null && pipeline.request > 0 ? 100 * pipeline.usage / pipeline.request : null;
    const resourceName = resource === 'cpu' ? 'CPU' : 'memory';
    return <section className={`resource-card resource-${resource} pipeline-usage-card`} key={pipeline.name}>
      <div className="pipeline-usage-heading"><h3>{pipeline.name}</h3>
        <button type="button" className="resource-run-link" onClick={() => onSelectPipeline(pipeline.name)}>View runs →</button>
      </div>
      <div className="pipeline-usage-comparison">
        <div><span>Average {resource === 'cpu' ? 'CPU' : 'memory'} used</span><strong>{formatValue(pipeline.usage, resource)}</strong></div>
        <div><span>Requested</span><strong>{formatValue(pipeline.request, resource)}</strong></div>
      </div>
      {share != null ? <div className="pipeline-request-comparison">
        <div className="pipeline-request-track"><span style={{ width: `${100 * pipeline.usage / Math.max(pipeline.request, pipeline.usage)}%` }} />
          <i style={{ left: `${100 * pipeline.request / Math.max(pipeline.request, pipeline.usage)}%` }} /></div>
        <p><strong>{Math.round(share)}% of request</strong><span>{share > 100
          ? `${Math.round(share - 100)}% above request on average`
          : `${Math.round(100 - share)}% of requested ${resourceName} unused on average`}</span></p>
      </div> : <p className="resource-card-meaning">{pipeline.pods ? 'Requests are not configured for every measured pod.' : 'Waiting for measured task pods.'}</p>}
      <p className="resource-card-meaning">Per measured task pod · {pipeline.runs.toLocaleString()} completed runs · {pipeline.tenants.size} {pipeline.tenants.size === 1 ? 'tenant' : 'tenants'}</p>
      {daily ? pipeline.pods ? <UsageChart pipeline={pipeline} resource={resource} formatValue={formatValue} />
        : <p className="resource-chart-empty">No sampled averages for this period.</p>
        : <PipelineRunGraph samples={samples.filter(run => run.pipeline === pipeline.name)} resource={resource} formatValue={formatValue} onSelectRun={onSelectRun} />}
    </section>;
  })}</div>;
}

export function RunRequestUsage({ value, resource }) {
  if (!Number.isFinite(value) || value < 0) return <span aria-label="Usage unavailable">—</span>;
  const label = value > 0 && value < 1 ? '<1' : Math.round(value);
  return <div className={`run-request-usage resource-${resource}`}>
    <span>{label}% used</span>
    <div className="resource-gauge-track" aria-hidden="true">
      <span className={`resource-gauge-used${value > 100 ? ' resource-bar-over' : ''}`}
        style={{ width: `${Math.min(value, 100)}%` }} />
    </div>
  </div>;
}

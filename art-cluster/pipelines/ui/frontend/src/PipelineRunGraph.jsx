import React, { useState } from 'react';

const succeeded = run => ['Succeeded', 'Completed', 'True'].includes(run.outcome);
const timestamp = value => value ? new Date(value).toLocaleString() : 'Unavailable';
const axisTime = value => new Date(value).toLocaleString([], { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit' });

export default function PipelineRunGraph({ samples, resource, formatValue, onSelectRun }) {
  const [hovered, setHovered] = useState(null);
  const points = samples.filter(run => run[resource]?.usage != null)
    .sort((a, b) => Date.parse(a.completed) - Date.parse(b.completed));
  if (!points.length) return <p className="resource-chart-empty">No measured runs to plot yet.</p>;
  const first = Date.parse(points[0].completed);
  const last = Date.parse(points.at(-1).completed);
  const maximum = Math.max(...points.flatMap(run => [run[resource].usage, run[resource].request || 0]), resource === 'cpu' ? .01 : 2 ** 20) * 1.15;
  const x = run => first === last ? 267 : 65 + 405 * (Date.parse(run.completed) - first) / (last - first);
  const y = value => 162 - 138 * value / maximum;
  const active = points.find(run => run.uid === hovered);
  return <div className="pipeline-run-graph">
    <svg className="pipeline-usage-chart" viewBox="0 0 495 205" role="group"
      aria-label={`Average ${resource === 'cpu' ? 'CPU' : 'memory'} per task pod for each PipelineRun, by completion time`}
      onPointerLeave={() => setHovered(null)}>
      {[0, .5, 1].map(fraction => <g key={fraction}>
        <line x1="65" x2="470" y1={162 - 138 * fraction} y2={162 - 138 * fraction} className="resource-time-grid" />
        <text x="59" y={166 - 138 * fraction} textAnchor="end">{formatValue(maximum * fraction, resource)}</text>
      </g>)}
      {points.map(run => <g key={run.uid}>
        {run[resource].request != null && <line x1={x(run) - 3} x2={x(run) + 3}
          y1={y(run[resource].request)} y2={y(run[resource].request)} className="pipeline-run-request" />}
        <circle cx={x(run)} cy={y(run[resource].usage)} r="9" fill="transparent" aria-hidden="true"
          onPointerEnter={() => setHovered(run.uid)} onClick={() => onSelectRun(run.uid)} />
        <circle data-run-uid={run.uid} cx={x(run)} cy={y(run[resource].usage)}
          r={hovered === run.uid ? 6 : 3.5} className={succeeded(run) ? 'pipeline-run-succeeded' : 'pipeline-run-failed'}
          tabIndex="0" role="button" aria-label={`${run.name}, ${run.outcome}, ${timestamp(run.completed)}, ${formatValue(run[resource].usage, resource)}. Open pod graphs.`}
          onPointerEnter={() => setHovered(run.uid)} onFocus={() => setHovered(run.uid)} onBlur={() => setHovered(null)}
          onClick={() => onSelectRun(run.uid)} onKeyDown={event => {
            if (event.key === 'Enter' || event.key === ' ') { event.preventDefault(); onSelectRun(run.uid); }
          }}>
          <title>{run.name} · {run.namespace} · {run.outcome} · {timestamp(run.completed)} · {formatValue(run[resource].usage, resource)} per measured task pod</title>
        </circle>
      </g>)}
      {first === last ? <text x="267" y="190" textAnchor="middle">{axisTime(first)}</text> : <>
        <text x="65" y="190">{axisTime(first)}</text>
        <text x="470" y="190" textAnchor="end">{axisTime(last)}</text>
      </>}
    </svg>
    {active && <div className="pipeline-run-tooltip" role="tooltip">
      <strong>{active.name}</strong><span>{active.namespace} · {active.outcome}</span>
      <dl>
        <dt>First pod started</dt><dd>{timestamp(active.startedAt)}</dd>
        <dt>Run completed</dt><dd>{timestamp(active.completed)}</dd>
        <dt>CPU average</dt><dd>{formatValue(active.cpu?.usage, 'cpu')}</dd>
        <dt>Memory average</dt><dd>{formatValue(active.memory?.usage, 'memory')}</dd>
        <dt>Measured pods</dt><dd>{active[resource].pods} of {active.pods}</dd>
      </dl>
      <span>Averages are per measured task pod. Click the dot to explore its pods.</span>
    </div>}
    <div className="pipeline-usage-legend"><span><i className="pipeline-dot-success" />Succeeded</span>
      <span><i className="pipeline-dot-failed" />Failed / other outcome</span><span><i className="pipeline-legend-request" />Requested</span>
    </div>
    <p className="resource-chart-caption">{points.length} runs plotted · completion time in your time zone · hover a dot for details</p>
    {samples.length > points.length && <p className="resource-chart-caption">{samples.length - points.length} runs have no {resource === 'cpu' ? 'CPU' : 'memory'} average yet.</p>}
  </div>;
}

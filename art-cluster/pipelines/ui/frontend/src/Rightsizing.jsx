import React, { useEffect, useMemo, useState } from 'react';
import './resourceUsage.css';

export const resourceValue = (value, resource) => value == null ? 'Unavailable' : resource === 'cpu'
  ? value < 1 ? `${Math.round(value * 1000)} mCPU` : `${Number(value.toFixed(2))} cores`
  : value < 2 ** 30 ? `${Math.ceil(value / 2 ** 20)} MiB` : `${Number((value / 2 ** 30).toFixed(2))} GiB`;
const day = value => value ? new Date(value).toLocaleDateString([], { month: 'short', day: 'numeric' }) : 'Unavailable';
const percent = value => `${Math.round(100 * value)}%`;

const countLabel = (count, singular) => `${count.toLocaleString()} ${singular}${count === 1 ? '' : 's'}`;

export function RecommendationTable({ rows, resource }) {
  return <div className="table-wrap"><table className="data-table rightsizing-table">
    <thead><tr><th>Pipeline / task / step</th><th>Last observed resources</th><th>Request estimate</th><th>Evidence</th></tr></thead>
    <tbody>{rows.map((row, index) => {
      const value = row[resource];
      const delta = value.request > 0 && value.suggestedRequest != null ? value.suggestedRequest / value.request - 1 : null;
      return <tr key={row.id || index} data-recommendation={row.pipeline}>
        <td><strong>{row.pipeline}</strong><span>{row.task} / {row.step.replace(/^step-/, '')}</span>
          <small>{row.namespace}{row.group ? ` · ${row.group}` : ''}</small></td>
        <td><strong>{value.request == null ? 'Request not set' : resourceValue(value.request, resource)}</strong>
          <small>Limit {value.limit == null ? 'not set' : resourceValue(value.limit, resource)}</small>
          <small>Last seen {day(row.lastSeen)}</small></td>
        <td><strong className="rightsizing-estimate">{value.suggestedRequest == null ? value.direction === 'Unavailable' ? 'Insufficient metrics' : 'Review needed' : resourceValue(value.suggestedRequest, resource)}</strong>
          <span>{value.direction}{delta != null && Math.abs(delta) >= .01 ? ` · ${percent(Math.abs(delta))} ${delta > 0 ? 'more' : 'less'}` : ''}</span>
          <span className={`rightsizing-confidence ${row.confidence === 'Provisional' ? 'rightsizing-provisional' : ''}`}>{row.confidence}</span>
          {resource === 'memory' && <small>{value.limit == null ? 'Memory limit stays unset' : value.suggestedLimit == null
            ? 'Review memory limit manually' : `Memory limit estimate ${resourceValue(value.suggestedLimit, resource)}`}</small>}
          {resource === 'cpu' && <small>CPU limit requires manual review</small>}
          <details><summary>Why this estimate?</summary>
            {value.basis == null && value.peak == null ? <p>No measurement or configured lower bound is available.</p>
              : row.oomObservations > 0 && resource === 'memory'
                ? <p>OOM lower bound {resourceValue(value.basis, resource)}. Take the highest available peak, request or limit, add 20% and round up. This is a starting point for review.</p>
                : <p>Highest observed usage {resourceValue(value.peak, resource)}. Add 20% headroom, then round up.</p>}
            {value.warnings?.length ? <ul>{value.warnings.map(warning => <li key={warning}>{warning}</li>)}</ul>
              : <p>No blocking signals were recorded in these observations.</p>}
          </details>
        </td>
        <td><strong>{countLabel(row.runs, 'run')} · {countLabel(row.days, 'day')}</strong><span>{countLabel(row.observations, 'step execution')} · {percent(value.coverage)} sampled</span>
          <small>{row.failedRuns} failed · {row.oomObservations} OOM · {row.restartedObservations || 0} restarted</small>
          <small>{day(row.firstSeen)} – {day(row.lastSeen)}</small>
          <small>Recorded peak {resourceValue(value.peak, resource)}</small>
          {value.warnings?.length > 0 && <span className="rightsizing-caution">{value.warnings[0]}</span>}
        </td>
      </tr>;
    })}</tbody>
  </table></div>;
}

export default function Rightsizing({ namespace, request }) {
  const [data, setData] = useState(null);
  const [error, setError] = useState('');
  const [resource, setResource] = useState('cpu');
  const [pipeline, setPipeline] = useState('');
  const [pipelines, setPipelines] = useState([]);
  const [search, setSearch] = useState('');
  const [days, setDays] = useState('30');
  const [attempt, setAttempt] = useState(0);
  const [visible, setVisible] = useState(50);
  useEffect(() => {
    const controller = new AbortController();
    setError(''); setData(null); setVisible(50);
    const query = new URLSearchParams({ namespace, pipeline, days });
    request(`/api/observability/rightsizing?${query}`, { signal: controller.signal }).then(result => {
      if (controller.signal.aborted) return;
      setData(result);
      setPipelines(previous => [...new Set([...previous, ...(result.pipelines || [])])].sort());
    }).catch(cause => { if (!controller.signal.aborted) setError(cause.message); });
    return () => controller.abort();
  }, [namespace, pipeline, days, request, attempt]);
  const rows = useMemo(() => (data?.items || []).filter(row =>
    [row.namespace, row.pipeline, row.group, row.task, row.step].join(' ').toLowerCase().includes(search.toLowerCase())), [data, search]);
  const first = rows.map(row => row.firstSeen).sort()[0];
  const last = rows.map(row => row.lastSeen).sort().at(-1);
  return <div className="resource-workspace rightsizing-workspace">
    <header className="resource-page-heading observability-page-heading"><div><h1>Rightsizing</h1>
      <p>Compare task usage by release group. Groups can share one Task configuration, so check all groups before changing it.</p></div>
      <button type="button" onClick={() => setAttempt(value => value + 1)}>Refresh</button></header>
    <div className="toolbar resource-toolbar">
      <label>Resource <select value={resource} onChange={event => setResource(event.target.value)}><option value="cpu">CPU</option><option value="memory">Memory</option></select></label>
      <label>Pipeline <select value={pipeline} onChange={event => setPipeline(event.target.value)}><option value="">All pipelines</option>{pipelines.map(name => <option key={name}>{name}</option>)}</select></label>
      <label>Period <select value={days} onChange={event => setDays(event.target.value)}>{[7, 14, 30].map(value => <option key={value} value={value}>{value} days</option>)}</select></label>
      <label>Find <input type="search" value={search} placeholder="Task, step, tenant or release group" onChange={event => { setSearch(event.target.value); setVisible(50); }} /></label>
    </div>
    {error && <p role="alert">{error}</p>}
    {!data && !error && <p role="status">Analysing archived resource usage…</p>}
    {data && <>
      <p className="muted observability-freshness">{countLabel(data.analysedRuns, 'run')} with step evidence · {countLabel(data.archivedRuns, 'archived run')} available · evidence {day(first)} – {day(last)} · computed {new Date(data.collectedAt).toLocaleTimeString()}</p>
      <div className="observability-stats">
        <section className="resource-card"><h2>Resource profiles</h2><strong>{rows.length}</strong><p>Grouped by tenant, release group, pipeline, task, step and resource settings</p></section>
        <section className="resource-card"><h2>Increases to review</h2><strong>{rows.filter(row => row[resource].direction === 'Increase').length}</strong><p>Peak-based estimates exceed the observed request</p></section>
        <section className="resource-card"><h2>Possible reductions</h2><strong>{rows.filter(row => row[resource].direction === 'Decrease').length}</strong><p>Review evidence and confidence before changing values</p></section>
        <section className="resource-card"><h2>Provisional estimates</h2><strong>{rows.filter(row => row.confidence === 'Provisional').length}</strong><p>Limited history, incomplete coverage or risk signals</p></section>
      </div>
      <section className="rightsizing-method"><strong>How to read this</strong><p>{data.policy.description}</p>
        <p>Includes successful and failed runs. Excludes dry runs and mocks. Estimates stay provisional until we have at least 30 runs across 7 days, adequate coverage and no recorded risk signals. No changes are applied automatically.</p>
        <p>Compare against the last observed configuration. An OOM estimate is only a lower-bound starting point. CPU throttling, restarts, missing samples or limit saturation can hide demand.</p></section>
      {data.truncated && <p role="alert">Only the latest 20,000 step executions were analysed. Select one tenant or pipeline for complete evidence. Reductions are withheld while results are truncated.</p>}
      <section className={`panel resource-${resource}`}><h2>{resource === 'cpu' ? 'CPU' : 'Memory'} recommendations</h2>
        {rows.length ? <RecommendationTable rows={rows.slice(0, visible)} resource={resource} /> : <p>No step observations match these filters. New completed runs will add evidence automatically.</p>}
        {rows.length > visible && <button type="button" onClick={() => setVisible(value => value + 50)}>Show 50 more</button>}
      </section>
    </>}
  </div>;
}

import React, { useState } from 'react';
import { architectureUsage, canShowWorkerUsage, workerArchitectures, workerShare, workerTableRows } from './workerUsageUtils';
import './workerUsage.css';

const count = (value) => value == null ? '—' : value.toLocaleString();

function UsageTrack({ row }) {
  const share = workerShare(row);
  if (share == null) return null;
  return <div className="wu-track" role="img" aria-label={`ART assigned ${row.assigned} of ${row.limit} slots in ${row.platform}, ${share.toFixed(1)} percent`}><span style={{ width: `${Math.min(100, share)}%` }} /></div>;
}

export function WorkerPoolTable({ usage }) {
  const rows = workerTableRows(usage);
  return <><div className="wu-table-scroll"><table className="wu-table" aria-label="ART worker usage by platform pool"><thead><tr><th>Architecture</th><th>Platform pool</th><th>ART assigned</th><th>Limit</th><th>ART share</th><th>ART waiting</th></tr></thead><tbody>{rows.map((row) => {
    const share = workerShare(row);
    return <tr key={`${row.local ? 'local:' : ''}${row.platform}`}><td>{row.architecture === 'unreported' ? 'Not reported' : row.architecture}</td><td className="wu-pool">{row.platform}{row.local && <small>Local Kubernetes workers · no VM pool limit</small>}</td><td className="wu-number">{count(row.assigned)}</td><td className="wu-number">{count(row.limit)}</td><td className="wu-share">{share == null ? '—' : `${share.toFixed(1)}%`}<UsageTrack row={row} /></td><td className={`wu-number${row.waiting ? ' wu-waiting' : ''}`}>{count(row.waiting)}</td></tr>;
  })}</tbody></table></div><p className="wu-table-note">Pools with ART assignments or waiting tasks, plus configured static pools.</p></>;
}

export function WorkerArchitectureTiles({ usage }) {
  return <div className="wu-grid">{workerArchitectures.map((architecture) => {
    const data = architectureUsage(usage, architecture);
    return <div className="wu-tile" key={architecture}><h3>{architecture}<small>all flavors · including local</small></h3><div className="wu-used"><strong>{count(data.assigned)}</strong><span>assigned tasks</span></div><p>{count(data.remoteAssigned)} remote · {count(data.localAssigned)} local</p><div className="wu-tile-footer">{count(data.waiting)} ART tasks waiting</div></div>;
  })}</div>;
}

export default function WorkerUsage({ usage, capacity, loading = false, isArtMember = false, namespace = '' }) {
  const [expanded, setExpanded] = useState(false);
  if (!canShowWorkerUsage(isArtMember, namespace)) return null;
  const partial = usage && !usage.coverage.complete;
  const assigned = usage?.available ? usage.assigned + usage.localAssigned : null;
  return <details className="worker-usage" aria-label="ART usage of shared workers">
    <summary className="wu-heading"><svg className="wu-chevron" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden="true"><path d="m6 9 6 6 6-6" /></svg><div className="wu-heading-title"><h2>ART usage of shared workers{partial ? ' · partial' : ''}</h2><p>{usage ? `${usage.coverage.available} / ${usage.coverage.configured}` : 'Tracked'} ART tenants readable · Other teams excluded{!usage?.available && (loading ? ' · Reading allocations…' : ' · Usage unavailable')}</p></div><span className="wu-heading-counts"><span><b>{count(assigned)}</b> assigned tasks</span><span className="wu-waiting"><b>{count(usage?.waiting)}</b> waiting</span></span></summary>
    <div className="wu-content">
      {!usage?.available ? <div className="wu-empty" role="status">{loading ? 'Reading worker allocations…' : 'Worker usage is unavailable. It will retry automatically.'}</div> : <>
        {partial && <div className="wu-warning" role="status">Usage includes readable tenants only. Unavailable tenants are not counted as zero.<details><summary>Unavailable tenants</summary><ul>{usage.errors.map((row) => <li key={row.name}>{row.name}: {row.error}</li>)}</ul></details></div>}
        {expanded ? <><div className="wu-overview"><span><b>{count(assigned)}</b> assigned tasks · {count(usage.assigned)} remote · {count(usage.localAssigned)} local</span><span>One build can have worker tasks on several architectures.</span></div><WorkerPoolTable usage={usage} /></> : <WorkerArchitectureTiles usage={usage} />}
        <div className="wu-actions"><span>{expanded ? 'Capacity ratios apply to each platform pool.' : 'All platform flavors and local tasks are grouped by architecture.'}</span><button type="button" onClick={() => setExpanded(!expanded)} aria-expanded={expanded}>{expanded ? 'Architecture overview' : 'Platform table'} <span aria-hidden="true">{expanded ? '↑' : '↓'}</span></button></div>
        <p className="wu-table-note">Assigned and waiting TaskRuns, not PipelineRun or VM counts. One build can occupy several worker slots.</p>
        {usage.byPlatform.some((row) => row.architecture === 'unreported' && (row.assigned || row.waiting)) && <p className="wu-table-note">Some TaskRuns have an unreported architecture; they are included in the platform table.</p>}
        {!capacity?.available && <p className="wu-table-note">Configured limits are unavailable. Worker allocation counts are still live.</p>}
      </>}
      <footer><p>Other teams may use the same shared workers. Cloud limits apply separately to each platform pool; local tasks use Kubernetes capacity.</p><p>Source: Konflux TaskRun allocations{capacity?.sourceUrl && <> · Limits: <a href={capacity.sourceUrl} target="_blank" rel="noopener noreferrer">Host configuration ↗</a></>}{capacity?.templateUrl && <> · <a href={capacity.templateUrl} target="_blank" rel="noopener noreferrer">Pool defaults ↗</a></>}</p></footer>
    </div>
  </details>;
}

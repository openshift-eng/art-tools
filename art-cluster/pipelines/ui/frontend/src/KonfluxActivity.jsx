import React, { useState } from 'react';
import './konfluxActivity.css';
import Alert from './CompactAlert';
import TimeDisplay, { TimezoneLabel } from './TimeDisplay';
import { matchesArchitecture, sortBuilds } from './konfluxActivityUtils';

export function age(seconds) {
  if (seconds == null) return '—';
  if (seconds < 60) return `${Math.floor(seconds)}s`;
  if (seconds < 3600) return `${Math.floor(seconds / 60)}m`;
  return `${Math.floor(seconds / 3600)}h ${Math.floor(seconds % 3600 / 60)}m`;
}

const count = (value) => value == null ? '—' : value.toLocaleString();

export function ActivitySummary({ data }) {
  const available = data?.coverage.available > 0;
  const summary = available ? data.summary : null;
  return <div className="ka-summary" aria-label="Build PipelineRun counts">
    <div><span>Active builds{data && !data.coverage.complete ? ' · partial' : ''}</span><strong>{count(summary?.active)}</strong><small>Running + pending{summary?.counts.Cancelling ? ' + cancelling' : ''} PipelineRuns</small></div>
    <div><span>Running</span><strong>{count(summary?.counts.Running)}</strong><small><i className="ka-dot" />Tekton running state</small></div>
    <div><span>Pending</span><strong>{count(summary?.counts.Pending)}</strong><small><i className="ka-dot ka-pending" />Waiting to start</small></div>
    <div><span>Oldest pending build</span><strong>{age(summary?.oldestPendingSeconds)}</strong><small>{available ? `${data.tenants.filter((tenant) => tenant.available && tenant.counts.Pending).length} tenants with pending builds` : 'No complete tenant reads yet'}</small></div>
  </div>;
}

export function TenantBuilds({ tenant, onClose }) {
  const [status, setStatus] = useState('');
  const [sort, setSort] = useState('priority-high');
  const [page, setPage] = useState(0);
  const [architecture, setArchitecture] = useState('all');
  const builds = sortBuilds((tenant.builds || []).filter((build) => (!status || build.status === status) && matchesArchitecture(build, architecture)), sort);
  const currentPage = Math.min(page, Math.max(0, Math.ceil(builds.length / 20) - 1));
  return <section className="ka-panel ka-details" aria-label="Selected tenant active builds">
    <div className="ka-panel-heading"><div><h2>{tenant.name} · active builds</h2><p>{tenant.namespace} · P1 is highest, P10 is lowest</p></div><div className="ka-build-controls"><label className="ka-sort">Targets<select aria-label="Target architectures" value={architecture} onChange={(event) => { setArchitecture(event.target.value); setPage(0); }}>{[['all', 'All targets'], ['x86-only', 'x86_64 only'], ['multi', 'Multiple architectures'], ['arm64', 'Includes arm64'], ['ppc64le', 'Includes ppc64le'], ['s390x', 'Includes s390x'], ['unknown', 'Not reported']].map(([key, name]) => <option key={key} value={key}>{name}</option>)}</select></label><label className="ka-sort">Sort by<select value={sort} onChange={(event) => { setSort(event.target.value); setPage(0); }}><option value="priority-high">Priority: highest first</option><option value="priority-low">Priority: lowest first</option><option value="oldest">Created: oldest first</option><option value="newest">Created: newest first</option></select></label></div>{onClose && <button type="button" className="ka-button" onClick={onClose}>Close</button>}</div>
    {!tenant.available ? <Alert variant="danger" title={tenant.error} /> : <>
      <div className="ka-status-tabs" aria-label="Filter builds by status">{[['', 'All active', tenant.active], ['Pending', 'Pending', tenant.counts.Pending], ['Running', 'Running', tenant.counts.Running], ...(tenant.counts.Cancelling || status === 'Cancelling' ? [['Cancelling', 'Cancelling', tenant.counts.Cancelling]] : [])].map(([key, label, total]) => <button type="button" key={key} aria-pressed={status === key} onClick={() => { setStatus(key); setPage(0); }}>{label} <span>{count(total)}</span></button>)}</div>
      {tenant.detailsTruncated && <Alert variant="warning" title="Showing the first 1,000 active runs">Tenant totals include all active builds.</Alert>}
      {builds.length ? <div className="ka-table-scroll"><table className="ka-table"><thead><tr><th>PipelineRun / component</th><th>Target architectures</th><th>Priority</th><th>Status</th><th>Created · <TimezoneLabel /></th><th>Started · <TimezoneLabel /></th></tr></thead><tbody>{builds.slice(currentPage * 20, currentPage * 20 + 20).map((build) => <tr key={build.uid}><td><a href={`${build.consoleUrl || tenant.consoleUrl}/${encodeURIComponent(build.name)}`} target="_blank" rel="noopener noreferrer">{build.name} ↗</a>{build.component && <small>{build.component}</small>}{build.application && <small>{build.application}</small>}{build.tenantName && <small>{build.tenantName}</small>}</td><td>{build.architectures?.length ? <span className="ka-architectures">{build.architectures.map((arch) => <span className="ka-arch" key={arch}>{arch}</span>)}</span> : <span className="ka-muted">Not reported</span>}</td><td>{build.priority != null ? <><b>P{build.priority}</b><small>{build.priorityClass}</small></> : <span className="ka-muted">Not labeled</span>}</td><td><span className={`ka-build-status ka-${build.status.toLowerCase()}`}>{build.status}</span>{build.reason && <small>{build.reason}</small>}</td><td><TimeDisplay value={build.created} /></td><td><TimeDisplay value={build.started} /></td></tr>)}</tbody></table></div> : <div className="ka-empty">No {status ? `${status.toLowerCase()} ` : 'active '}builds in this tenant.</div>}
      <div className="ka-panel-footer"><span>{builds.length ? currentPage * 20 + 1 : 0}–{Math.min(builds.length, currentPage * 20 + 20)} of {count(builds.length)} {architecture === 'all' ? 'builds' : 'matching builds'}</span><div><button type="button" className="ka-button" disabled={!currentPage} onClick={() => setPage(currentPage - 1)}>Previous</button> <button type="button" className="ka-button" disabled={(currentPage + 1) * 20 >= builds.length} onClick={() => setPage(currentPage + 1)}>Next</button></div></div>
      <p className="ka-architecture-note">Requested targets from build-platforms · Each PipelineRun counts once, including multi-architecture builds.</p>
    </>}
  </section>;
}

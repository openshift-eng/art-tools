import React, { useRef, useState } from 'react';
import { Alert } from '@patternfly/react-core';
import {
  buildAttempts, checkColumns, componentCounts, componentOutcome, componentResult,
  currentBuild, filterComponents, orderComponents, stageResult,
} from './componentResults';
import './components.css';

function StateIcon({ status }) {
  const paths = {
    Succeeded: 'm4 8 3 3 5-6', Failed: 'm5 5 6 6m0-6-6 6',
    Running: 'M8 3a5 5 0 1 1-5 5', Pending: 'M8 4v4l3 2', Waiting: 'M8 4v4l3 2',
    Unknown: 'M6.5 6a1.5 1.5 0 1 1 2.3 1.3L8 8v1m0 2h.01',
    Cancelled: 'm4.5 4.5 7 7', Blocked: 'M5 7V5a3 3 0 0 1 6 0v2M4 7h8v6H4z',
    Reused: 'M4 5a5 5 0 1 1-1 5m1-8v4h4',
  };
  return <svg className="component-state-icon" viewBox="0 0 16 16" fill="none" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
    <circle cx="8" cy="8" r="6.5" /><path d={paths[status] || 'M5 8h6'} />
  </svg>;
}

function Stage({ component, kind, label, build, history = false }) {
  const stage = stageResult(component, kind, build, history);
  const value = stage.status === 'DryRun' ? 'Dry run' : stage.status || 'Unknown';
  return <div className="component-stage" role="group" aria-label={`${label}: ${value}`}>
    <span className="component-stage-label">{label}</span>
    <span className={`component-stage-state component-state-${stage.status?.toLowerCase().replaceAll(' ', '-')}`}>
      <StateIcon status={stage.status} />
      {stage.url ? <a href={stage.url} target="_blank" rel="noopener noreferrer" aria-label={`${label}: ${value} in Konflux`}>{value}</a> : <span>{value}</span>}
    </span>
    {history && stage.reason && <small className="component-stage-reason">{stage.reason}</small>}
  </div>;
}

function ComponentRow({ component, columns, onParent, knownNames }) {
  const attempts = buildAttempts(component);
  const build = currentBuild(component);
  const outcome = componentOutcome(component);
  const result = componentResult(component);
  const stages = [{ kind: 'build', label: 'Build' }, ...columns];
  const failedCheck = (component.checks || []).find((check) =>
    ['conforma', 'release'].includes(check.kind) && ['Failed', 'Cancelled', 'Unknown'].includes(check.status));
  const reason = failedCheck?.reason || (component.status !== 'Succeeded' ? component.reason : '');
  const previousOnly = attempts.length > 0 && !build;
  const earlier = attempts.some((attempt) => attempt.status === 'Failed'
    || (attempt.checks || []).some((check) => ['conforma', 'release'].includes(check.kind) && ['Failed', 'Cancelled'].includes(check.status)));
  return <article className="component-card" data-component={component.name} aria-label={component.displayName || component.name}>
    <div className="component-stage-grid component-main-row">
      <div className="component-identity">
        <strong className="component-name" tabIndex={-1}>{component.displayName || component.name}</strong>
        <small>{component.type}{component.displayName && component.displayName !== component.name && ` · ${component.name}`}
          {build?.attempt != null && ` · Attempt ${build.attempt}`}{previousOnly && ' · No new build'}</small>
        <div className={`component-outcome component-state-${outcome === 'Blocked' ? 'blocked' : result?.toLowerCase()}`}>
          <StateIcon status={outcome === 'Blocked' ? 'Blocked' : result} />
          <span>{outcome}{outcome === 'Blocked' && <> by {component.blockedBy.map((name, index) => <React.Fragment key={name}>
            {index > 0 && ', '}{knownNames.has(name) ? <button type="button" className="component-parent-link" onClick={() => onParent(name)}>{name}</button> : name}
          </React.Fragment>)}</>}</span>
        </div>
        {result === 'Succeeded' && earlier && <small>Succeeded after retry</small>}
      </div>
      {stages.map(({ kind, label }) => <Stage key={kind} component={component} kind={kind} label={label} build={build} />)}
    </div>
    {reason && <p className={`component-result-reason ${result === 'Failed' ? 'component-failure-reason' : ''}`}>{reason}</p>}
    {attempts.length ? <details className="component-attempts">
      <summary>{previousOnly ? 'Earlier builds' : attempts.every((attempt) => attempt.attempt == null) ? 'Build history' : `${attempts.length} ${attempts.length === 1 ? 'attempt' : 'attempts'}`}</summary>
      <div className="component-attempt-list">{[...attempts].reverse().map((attempt) => <div className="component-stage-grid component-attempt" key={`${attempt.namespace || ''}/${attempt.name}`}>
        <div className="component-attempt-identity">
          <strong>{attempt.attempt != null ? `Attempt ${attempt.attempt}` : 'Build'}</strong>
          {attempt === build && <small>Latest</small>}
          {attempt.url ? <a href={attempt.url} target="_blank" rel="noopener noreferrer">{attempt.name}</a> : <span>{attempt.name}</span>}
        </div>
        {stages.map(({ kind, label }) => <Stage key={kind} component={component} kind={kind} label={label} build={attempt} history />)}
      </div>)}</div>
    </details> : <p className="component-no-build muted">No build PipelineRun triggered</p>}
  </article>;
}

export default function Components({ run, Status }) {
  const [search, setSearch] = useState('');
  const [result, setResult] = useState('');
  const panel = useRef(null);
  const components = run.components || [];
  const reporting = run.componentReporting || {};
  const counts = componentCounts(components);
  const visible = orderComponents(filterComponents(components, search, result));
  const columns = checkColumns(components);
  const knownNames = new Set(components.map((component) => component.name));
  const onParent = (name) => {
    setSearch('');
    setResult('');
    requestAnimationFrame(() => {
      const target = [...(panel.current?.querySelectorAll('.component-card') || [])].find((row) => row.dataset.component === name);
      target?.querySelector('.component-name')?.focus();
      target?.scrollIntoView({ block: 'nearest' });
    });
  };
  return <section className="panel components-panel" role="tabpanel" aria-label="Components" ref={panel} style={{ '--component-stage-count': columns.length + 1 }}>
    <div className="component-results-heading"><h2>Component results <span className="muted">{components.length}</span></h2>
      <div className="component-counts">{Object.entries(counts).map(([status, count]) => <span key={status}><Status value={status} /> {count}</span>)}</div>
    </div>
    {reporting.partial && <Alert variant="warning" isInline title="Some build or check results were not recorded">{reporting.reason || 'See the available PipelineRuns for details.'}</Alert>}
    {!reporting.available ? <p className="muted">Component build results were not recorded for this run.</p> : !components.length ?
      <p className="muted">{reporting.reason || 'Waiting for component selection.'}</p> : <>
        {components.some((component) => !component.checksRecorded) && <p className="muted">Check results were not recorded for some component reports.</p>}
        <div className="toolbar"><input aria-label="Search components" placeholder="Search component names" value={search} onChange={(event) => setSearch(event.target.value)} />
          <select aria-label="Filter component results" value={result} onChange={(event) => setResult(event.target.value)}>
            <option value="">All component results</option><option value="Has failed attempts">Has failed attempts</option>
            {Object.keys(counts).map((status) => <option key={status} value={status}>{status}</option>)}
          </select>
        </div>
        <div className="component-stage-grid component-column-head" aria-hidden="true"><span>Component / result</span><span>Build{columns.length > 0 && ' →'}</span>{columns.map(({ kind, label }, index) => <span key={kind}>{label}{index < columns.length - 1 && ' →'}</span>)}</div>
        <div className="component-list">{visible.map((component) => <ComponentRow key={component.id} component={component} columns={columns} onParent={onParent} knownNames={knownNames} />)}</div>
        {!visible.length && <p className="muted" role="status">No components match these filters.</p>}
        <p className="component-visible-count muted" aria-live="polite">{visible.length} of {components.length} components</p>
      </>}
  </section>;
}

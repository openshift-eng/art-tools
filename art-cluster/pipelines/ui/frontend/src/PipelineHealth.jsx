import React, { useEffect, useRef, useState } from 'react';
import { Button, Label, Spinner, Title } from '@patternfly/react-core';
import Alert from './CompactAlert';
import { viewHref } from './navigation';

const stageNames = ['Scan', 'Images', 'Bundle', 'FBC'];
const colors = { Succeeded: 'green', Failed: 'red', Running: 'blue', Cancelled: 'orange', Warning: 'orange' };
const symbols = { Succeeded: '✓', Failed: '✕', Running: '◷', Cancelled: '⊘', Warning: '!' };
const FilterNamespace = React.createContext('');
const groupKey = (item) => `${item.namespace}/${item.group}/${item.assembly}`;
import TimeDisplay, { useTimePreferences } from './TimeDisplay';
import { formatTime, formatRelativeTime, timezoneName } from './timeUtils';

const date = (value) => <TimeDisplay value={value} />;

function HealthStatus({ status, children }) {
  return <Label color={colors[status] || 'grey'}><span className="health-symbol" aria-hidden="true">{symbols[status] || '—'}</span>{children || status}</Label>;
}

function RunLink({ run, children, className = '' }) {
  const filterNamespace = React.useContext(FilterNamespace);
  return <a className={className} href={viewHref({ kind: 'run', ...run, filterNamespace })}>{children || run.name}</a>;
}

function RecoveryRequest({ run }) {
  if (!run.recoveryScan) return null;
  return <span className="health-subline">Requested by scan <RunLink run={{ namespace: run.namespace, name: run.recoveryScan }} /></span>;
}

const operatorStageLabels = {
  'not-applicable': 'N/A',
  'not-required': 'Not required',
  unknown: 'Applicability unknown',
};

function stageStatus(stage) {
  if (!stage.runs.length) return 'Not started';
  for (const status of ['Failed', 'Cancelled', 'Running', 'Unknown', 'Warning']) {
    if (stage.runs.some((run) => run.status === status)) return status;
  }
  return 'Succeeded';
}

const recoveryBundles = (chain) => (chain.attempts || [])
  .filter((run) => run.pipeline === 'olm-bundle-konflux' && run.recoveryScan);

function isRecoveryRun(run, bundles) {
  return run.recoveryScan || (run.pipeline === 'build-fbc' && bundles.some((bundle) =>
    run.parent === bundle.name || bundle.triggered?.includes(run.name)));
}

function successfulRecoveryStages(chain) {
  if (!chain || stageStatus(chain.stages[1]) !== 'Failed') return [];
  const bundles = recoveryBundles(chain);
  return chain.stages.slice(2).filter((stage) =>
    stageStatus(stage) === 'Succeeded' && stage.runs.some((run) => isRecoveryRun(run, bundles))
  ).map((stage) => stage.pipeline);
}

function restoredAttempt(run, attempts, retrySources) {
  const pending = [...(retrySources[run.uid] || [])];
  const visited = new Set();
  while (pending.length) {
    const uid = pending.pop();
    const attempt = attempts.get(uid);
    if (!attempt || attempt.dryRun || visited.has(uid)) continue;
    visited.add(uid);
    if (['Failed', 'Cancelled', 'Warning'].includes(attempt.status)) return true;
    pending.push(...(retrySources[uid] || []));
  }
  return false;
}

const newestFirst = (a, b) => (b.created || '').localeCompare(a.created || '') || b.uid.localeCompare(a.uid);
const recoveryOrder = ['Failed', 'Running', 'Cancelled', 'Warning', 'Unknown', 'Succeeded', 'History only'];

function recoveryRows(chain) {
  const retrySources = chain.retrySources || {};
  const rows = chain.stages.flatMap((stage, index) => {
    const fbc = stageNames[index] === 'FBC';
    const groups = new Map();
    const groupFor = (run) => {
      const target = fbc ? run.target || '' : '';
      if (!groups.has(target)) groups.set(target, { attempts: new Map(), effective: [] });
      return groups.get(target);
    };
    for (const run of chain.attempts) {
      if (run.pipeline === stage.pipeline) groupFor(run).attempts.set(run.uid, run);
    }
    for (const run of stage.runs) {
      const group = groupFor(run);
      group.effective.push(run);
      group.attempts.set(run.uid, run);
    }
    return [...groups].flatMap(([target, { attempts, effective }]) => {
      const status = effective.length ? stageStatus({ runs: effective }) : 'History only';
      // One successful upstream attempt is already visible in the stage cards.
      if (!fbc && status === 'Succeeded' && attempts.size === 1 && !effective[0].rebuiltFrom && !effective[0].recoveryScan) return [];
      const retrying = status === 'Running' && effective.some((run) => run.status === 'Running' &&
        (chain.retrySources ? retrySources[run.uid]?.length : run.rebuiltFrom));
      const recovered = status === 'Succeeded' && effective.some((run) =>
        !run.dryRun && restoredAttempt(run, attempts, retrySources));
      const history = [...attempts.values()].sort(newestFirst);
      return [{
        key: `${stage.pipeline}/${target}`,
        label: fbc ? `OCP ${target || 'default'}` : stageNames[index],
        index, target, fbc, status, attempts: history,
        latest: history[0],
        labelStatus: recovered ? 'Recovered' : retrying ? 'Retrying' : status,
      }];
    });
  });
  return rows.sort((a, b) => recoveryOrder.indexOf(a.status) - recoveryOrder.indexOf(b.status) ||
    a.index - b.index || a.target.localeCompare(b.target, undefined, { numeric: true }));
}

function RecoveryHistory({ chain, id }) {
  const rows = recoveryRows(chain);
  const bundles = recoveryBundles(chain);
  const targetCount = rows.filter((row) => row.fbc).length;
  const upstreamCount = rows.length - targetCount;
  const scope = [
    targetCount && `${targetCount} FBC ${targetCount === 1 ? 'target' : 'targets'}`,
    upstreamCount && `${upstreamCount} upstream ${upstreamCount === 1 ? 'stage' : 'stages'}`,
  ].filter(Boolean).join(' · ');
  const counts = [['Failed', 'failed'], ['Retrying', 'retrying'], ['Recovered', 'recovered']]
    .map(([status, label]) => ({ label, count: rows.filter((row) => row.labelStatus === status).length }))
    .filter(({ count }) => count);
  return <details id={id} className="health-history health-recovery">
    <summary>Recovery history</summary>
    <div className="health-recovery-totals">
      {scope && <strong>{scope}</strong>}
      {counts.map(({ label, count }) => <span key={label}>{count} {label}</span>)}
    </div>
    <div className="health-recovery-columns" aria-hidden="true">
      <span>Stage or target</span><span>Current status</span><span>Latest attempt</span><span>History</span>
    </div>
    {rows.map((row) => <details className="health-recovery-row" key={row.key}>
      <summary>
        <strong>{row.label}</strong>
        <span><HealthStatus status={row.status}>{row.labelStatus}</HealthStatus></span>
        <span className="health-recovery-time">{date(row.latest.started || row.latest.created)}</span>
        <span className="health-recovery-count">{row.attempts.length} {row.attempts.length === 1 ? 'attempt' : 'attempts'}</span>
        <span className="health-chevron" aria-hidden="true">▾</span>
      </summary>
      <ul className="health-recovery-attempts">
        {row.attempts.map((run) => <li className="health-attempt" key={run.uid}>
          <HealthStatus status={run.status} />
          <RunLink run={run} />
          <span className="health-recovery-time">{run.rebuiltFrom ? 'Retry' : isRecoveryRun(run, bundles) ? 'Recovery' : 'Original attempt'} · {date(run.started || run.created)}</span>
          <RecoveryRequest run={run} />
        </li>)}
      </ul>
    </details>)}
  </details>;
}

function ChainRail({ chain, onExpand, recoveryStages = [] }) {
  if (!chain) return <span className="health-subline">No downstream build chain observed</span>;
  const imagesFailed = stageStatus(chain.stages[1]) === 'Failed';
  return <div className="health-rail">{chain.stages.map((stage, index) => {
    if (recoveryStages.includes(stage.pipeline)) return <span key={stage.pipeline} className="health-rail-node">
      <span className="health-symbol" aria-hidden="true">—</span>{stageNames[index]}<span className="pf-v6-screen-reader"> results in recovery history</span>
    </span>;
    const operatorStageLabel = index >= 2 && !(imagesFailed && chain.operatorStages === 'unknown') && operatorStageLabels[chain.operatorStages];
    const status = stageStatus(stage);
    const passed = stage.runs.filter((run) => run.status === 'Succeeded').length;
    const recoveryCount = stage.runs.filter((run) => run.recoveryScan).length;
    const retryCount = stage.runs.filter((run) => run.rebuiltFrom && !run.recoveryScan).length;
    const work = [
      recoveryCount && (recoveryCount === 1 ? 'Recovery run' : `${recoveryCount} recovery runs`),
      retryCount && (retryCount === 1 ? 'Retry' : `${retryCount} retries`),
    ].filter(Boolean).join(' · ');
    const text = <><span className="health-symbol" aria-hidden="true">{symbols[status] || '—'}</span>{stageNames[index]}{!stage.runs.length && operatorStageLabel && ` (${operatorStageLabel})`}{index === 3 && stage.runs.length > 0 && ` ${passed}/${stage.runs.length}`}{work && <span className="health-rail-work">· {work}</span>}</>;
    const className = `health-rail-node health-${status.toLowerCase().replaceAll(' ', '-')}`;
    if (stage.runs.length === 1) return <RunLink key={stage.pipeline} run={stage.runs[0]} className={className}>{text}</RunLink>;
    if (stage.runs.length > 1) return <button key={stage.pipeline} type="button" className={className} onClick={onExpand} aria-label={`Show ${stageNames[index]} runs${work ? ` · ${work}` : ''}`}>{text}</button>;
    return <span key={stage.pipeline} className={className}>{text}</span>;
  })}</div>;
}

function E2EResult({ item }) {
  const result = item.lastCompletedChain;
  const timeLabel = { Failed: 'Failure at', Cancelled: 'Cancelled at', Warning: 'Warning at', Succeeded: 'Completed at' };
  const time = result?.completed && <>{timeLabel[result.status]} {date(result.completed)}</>;
  return <>
    <HealthStatus status={item.health}>{item.health === 'Succeeded' ? 'E2E green' : item.health === 'Unknown' ? 'No confirmed E2E' : `E2E ${item.health.toLowerCase()}`}</HealthStatus>
    <span className="health-subline">{item.incompleteHistory ? 'History unavailable in part' : time || (result ? 'Result time unavailable' : 'No completed build chain')}</span>
    {item.lastSuccessfulChain?.completed && item.health !== 'Succeeded' && <span className="health-subline">Previous green · {date(item.lastSuccessfulChain.completed)}</span>}
  </>;
}

export function ChainDetails({ chain, recoveryId }) {
  return <div className="health-chain-detail">
    <div className="health-chain-meta"><span>Scan-rooted chain · {date(chain.root.started || chain.root.created)}{chain.recovered && ' · Linked retries'}</span><RunLink run={chain.root}>Open root scan</RunLink></div>
    {chain.issues.length > 0 && <Alert variant="warning" title={chain.issues.join('. ')} className="notice" />}
    <div className="health-step-grid">{chain.stages.map((stage, index) => <section className="health-step" key={stage.pipeline} aria-label={stageNames[index]}>
      <div className="health-step-number">STAGE {index + 1}</div><h3>{stageNames[index]}</h3>
      {stage.runs.length === 0 ? <span className="health-subline">{(index >= 2 && operatorStageLabels[chain.operatorStages]) || (chain.stages.slice(index + 1).some((later) => later.runs.length) ? 'Not triggered by this scan' : chain.failures.length ? 'Blocked by upstream failure' : 'Not started')}</span> : index === 3 ? <div className="health-targets">{stage.runs.map((run) => <div className="health-target" key={run.uid}><div><RunLink run={run}>OCP {run.target || 'default'}{run.rebuiltFrom && ' · Retry'}</RunLink>{(run.parent === chain.root.name || chain.root.triggered?.includes(run.name)) && <span className="health-subline">Triggered directly by scan</span>}<RecoveryRequest run={run} /></div><HealthStatus status={run.status} /></div>)}</div> : stage.runs.map((run) => <div className="health-step-run" key={run.uid}><HealthStatus status={run.status} /><RunLink run={run} /><span className="health-subline">{date(run.started || run.created)}{run.rebuiltFrom && ' · Retry'}{index === 2 && (run.parent === chain.root.name || chain.root.triggered?.includes(run.name)) && ' · Triggered directly by scan'}</span><RecoveryRequest run={run} /></div>)}
    </section>)}</div>
    {(chain.recovered || chain.attempts?.some((run) => run.recoveryScan)) && <RecoveryHistory chain={chain} id={recoveryId} />}
  </div>;
}

function Attention({ item, onExpand, recoveryId, onShowRecovery }) {
  const chain = item.currentChain;
  const lastFailures = ['Failed', 'Cancelled'].includes(item.health) ? item.lastCompletedChain?.failures || [] : [];
  const failures = chain?.failures.length ? chain.failures : lastFailures;
  if (failures.length) return <div className="health-attention">
    {chain?.active.length > 0 && <RunLink run={chain.active[0]}>View current running stage</RunLink>}
    {failures.map((run) => {
      const recovery = run.recoveryScan && (run.pipeline === 'olm-bundle-konflux' ? 'Bundle recovery' :
        run.pipeline === 'build-fbc' ? `FBC${run.target ? ` target ${run.target}` : ''} recovery` : null);
      const label = recovery || `${run.pipeline}${run.target ? ` · OCP ${run.target}` : ''}`;
      return <div key={run.uid}>
        <RunLink run={run} className="health-failure-link">{!chain?.failures.length && 'Last failure: '}{label} {run.status.toLowerCase()}</RunLink>
        <RecoveryRequest run={run} />
      </div>;
    })}
    {recoveryId && <button className="health-text-button" type="button" aria-controls={recoveryId} onClick={onShowRecovery}>View recovery runs</button>}
  </div>;
  if (chain?.active.length) return <><RunLink run={chain.active[0]}>{chain.recovered ? 'View recovering chain' : 'View running stage'}</RunLink><span className="health-subline">{chain.active.length} active {chain.active.length === 1 ? 'run' : 'runs'}</span></>;
  if (chain?.status === 'Warning') return <div className="health-attention">{chain.stages.flatMap((stage) => stage.runs).filter((run) => run.status === 'Warning').map((run) => <RunLink key={run.uid} run={run}>{run.message || 'Images excluded after rebase failure'}</RunLink>)}</div>;
  if (chain?.status === 'Succeeded') {
    const fbc = chain.stages[3].runs[0];
    return fbc ? <RunLink run={fbc}>Open successful FBC</RunLink> : <RunLink run={chain.stages[1].runs[0]}>Open successful image build</RunLink>;
  }
  if (chain) return <button className="health-text-button" type="button" onClick={onExpand}>Inspect incomplete chain</button>;
  return <RunLink run={item.latestScan}>Open latest scan</RunLink>;
}

function BuildStatusRow({ item, namespace, expanded, onToggle, onExpand, request, refreshKey }) {
  const key = groupKey(item);
  const detailId = `health-${encodeURIComponent(key)}`;
  const chain = item.currentChain;
  const recoveryStages = successfulRecoveryStages(chain);
  const recoveryId = recoveryStages.length ? `${detailId}-recovery` : undefined;
  const showRecovery = () => {
    onExpand();
    // The detail row stays mounted while collapsed, so the native disclosure can be opened here.
    const history = document.getElementById(recoveryId);
    if (history) history.open = true;
  };
  return <><tr><td><button className="health-group-toggle" type="button" aria-expanded={expanded} aria-controls={detailId} onClick={onToggle}><span className={expanded ? 'health-chevron expanded' : 'health-chevron'} aria-hidden="true">▾</span>{item.group}</button><span className="health-subline">{item.assembly}{!namespace && ` · ${item.namespace}`}</span></td>
    <td><E2EResult item={item} /></td>
    <td><ChainRail chain={chain} onExpand={onExpand} recoveryStages={recoveryStages} /></td><td><Attention item={item} onExpand={onExpand} recoveryId={recoveryId} onShowRecovery={showRecovery} /></td></tr>
    <tr className="health-detail-row" id={detailId} hidden={!expanded}><td colSpan="4">{chain ? <ChainDetails chain={chain} recoveryId={recoveryId} /> : <div className="health-scan-only">Latest scan: {item.latestScan.status}. No linked downstream builds observed. <RunLink run={item.latestScan}>Open scan</RunLink></div>}<ChainHistory key={`${key}/${refreshKey}`} item={item} request={request} /></td></tr>
  </>;
}

export function ChainHistory({ item, request }) {
  const [older, setOlder] = useState([]);
  const [cursor, setCursor] = useState(undefined);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');
  const controller = useRef(null);
  useEffect(() => () => controller.current?.abort(), []);
  const nextCursor = cursor === undefined ? item.nextCursor : cursor;
  const chains = [...new Map([...older, ...item.history].map((chain) => [chain.root.uid, chain])).values()]
    .filter((chain) => chain.root.uid !== item.currentChain?.root.uid)
    .sort((a, b) => (b.root.created || '').localeCompare(a.root.created || '') || b.root.uid.localeCompare(a.root.uid));
  const showMore = async () => {
    const activeController = new AbortController();
    controller.current = activeController;
    setLoading(true); setError('');
    try {
      const params = new URLSearchParams({ namespace: item.namespace, group: item.group, before: nextCursor });
      const data = await request(`/api/pipeline-health?${params}`, { signal: activeController.signal });
      if (activeController.signal.aborted) return;
      if (data.errors?.length) throw new Error(data.errors.map((entry) => entry.message).join('. '));
      const page = data.items[0];
      setOlder((previous) => [...previous, ...(page?.history || [])]);
      setCursor(page?.nextCursor || null);
    } catch (cause) {
      if (!activeController.signal.aborted) setError(cause.message);
    } finally {
      if (!activeController.signal.aborted) setLoading(false);
    }
  };
  if (!chains.length && !nextCursor) return null;
  return <div className="health-history">
    {chains.map((chain) => <div key={chain.root.uid} className="health-earlier-chain"><HealthStatus status={chain.status} /><ChainDetails chain={chain} /></div>)}
    {error && <Alert variant="warning" title={error} className="notice" />}
    {nextCursor && <Button variant="secondary" size="sm" className="health-show-more" isLoading={loading} isDisabled={loading} onClick={showMore}>Show more chains</Button>}
  </div>;
}

export function HealthFreshness({ cache, updated, loading, onRefresh }) {
  if (cache?.warming) return <span className="count">Preparing health…</span>;
  const refreshing = Boolean(loading || cache?.refreshing);
  return <span className="health-freshness"><span className="count">{updated ? <>{cache ? 'Data as of' : 'Updated'} <TimeDisplay value={updated} /></> : 'Loading health…'}</span><button type="button" className="health-refresh" disabled={refreshing} aria-busy={refreshing} onClick={onRefresh}>{refreshing ? 'Refreshing…' : 'Refresh'}</button><HealthCacheWarning cache={cache} updated={updated} /></span>;
}

export function HealthCacheWarning({ cache, updated }) {
  const { displayTimezone, now } = useTimePreferences();
  if (!cache?.stale) return null;
  const message = `Cached health is out of date${updated ? ` (${formatTime(updated, displayTimezone)} ${timezoneName(updated, displayTimezone)}; ${formatRelativeTime(updated, now)})` : ''}. ${cache.refreshing ? 'Refreshing in the background.' : 'Use Refresh to retry.'}`;
  return <span className="health-cache-stale" role="status" title={message} aria-label={message}>Stale data</span>;
}

export default function PipelineHealth({ namespace, request }) {
  const [items, setItems] = useState([]);
  const [warnings, setWarnings] = useState([]);
  const [error, setError] = useState('');
  const [loading, setLoading] = useState(true);
  const [updated, setUpdated] = useState(null);
  const [cache, setCache] = useState(null);
  const [search, setSearch] = useState('');
  const [e2eStatus, setE2eStatus] = useState('');
  const [expanded, setExpanded] = useState(new Set());
  const [refreshKey, setRefreshKey] = useState(0);
  useEffect(() => { setExpanded(new Set()); setItems([]); setUpdated(null); setCache(null); }, [namespace]);
  useEffect(() => {
    const controller = new AbortController();
    let active = true;
    let timer;
    let forceRefresh = refreshKey > 0;
    setLoading(true);
    const load = async () => {
      let delay = 30000;
      try {
        const params = new URLSearchParams();
        if (namespace) params.set('namespace', namespace);
        if (forceRefresh) params.set('refresh', 'true');
        forceRefresh = false;
        const data = await request(`/api/pipeline-health${params.size ? `?${params}` : ''}`, { signal: controller.signal });
        if (!active) return;
        setItems(data.items); setWarnings(data.errors || []); setError(''); setCache(data.cache || null);
        setUpdated(data.cache ? (data.cache.updatedAt ? Date.parse(data.cache.updatedAt) : null) : Date.now());
        if (data.items.some((item) => item.active)) delay = 10000;
        if (data.cache?.refreshing || data.cache?.warming) delay = 1000;
      } catch (cause) {
        if (active && !controller.signal.aborted) setError(cause.message);
      } finally {
        if (active) {
          setLoading(false);
          timer = window.setTimeout(() => document.hidden ? schedule() : load(), delay);
        }
      }
    };
    const schedule = () => { timer = window.setTimeout(() => document.hidden ? schedule() : load(), 30000); };
    load();
    return () => { active = false; controller.abort(); window.clearTimeout(timer); };
  }, [namespace, request, refreshKey]);
  const filtered = items.filter((item) =>
    (!e2eStatus || item.health === e2eStatus) &&
    `${item.group} ${item.assembly} ${item.namespace}`.toLowerCase().includes(search.toLowerCase())
  );
  const toggle = (key) => setExpanded((previous) => { const next = new Set(previous); next.has(key) ? next.delete(key) : next.add(key); return next; });
  const expand = (key) => setExpanded((previous) => new Set([...previous, key]));
  return <FilterNamespace.Provider value={namespace}>
    <div className="page-heading"><div><div className="eyebrow">END-TO-END BUILD STATUS</div><Title headingLevel="h1" size="2xl">Build status</Title><p>From source scan to every FBC target. See what passed and where work stopped.</p></div><HealthFreshness cache={cache} updated={updated} loading={loading} onRefresh={() => setRefreshKey((value) => value + 1)} /></div>
    <div className="toolbar">
      <input className="search-input" placeholder="Find a group…" aria-label="Search group health" value={search} onChange={(event) => setSearch(event.target.value)} />
      <select aria-label="Last E2E status" value={e2eStatus} onChange={(event) => setE2eStatus(event.target.value)}>
        <option value="">All E2E statuses</option>
        <option value="Failed">Failed</option>
        <option value="Succeeded">Succeeded</option>
        <option value="Cancelled">Cancelled</option>
      </select>
      <div className="health-counts"><span>{items.length} groups</span><span>{items.filter((item) => item.health === 'Failed').length} failed</span><span>{items.filter((item) => item.currentChain?.active.length).length} running</span><span>{items.filter((item) => item.health === 'Succeeded').length} E2E green</span></div>
    </div>
    {error && <Alert variant="danger" title={error} className="notice" />}
    {warnings.length > 0 && <Alert variant="warning" title={`Some history could not be loaded (${[...new Set(warnings.map((item) => item.namespace))].join(', ')}). Health may be incomplete.`} className="notice" />}
    {(loading || cache?.warming) && !items.length ? <div className="loading"><Spinner size="lg" /></div> : filtered.length === 0 ? <div className="empty">No scan-rooted build groups match this view.</div> : <div className="table-wrap"><table className="data-table health-table"><thead><tr><th>Group</th><th>Last E2E result</th><th>Current build chain</th><th>Attention</th></tr></thead><tbody>{filtered.map((item) => {
      const key = groupKey(item);
      return <BuildStatusRow key={key} item={item} namespace={namespace} expanded={expanded.has(key)} onToggle={() => toggle(key)} onExpand={() => expand(key)} request={request} refreshKey={refreshKey} />;
    })}</tbody></table></div>}
    <p className="health-definition">Green requires a successful scan and image build, plus Bundle and every triggered FBC target for products with OLM operators. Current activity appears separately from the last completed result. Scans without builds do not replace E2E health. Expand a group to see target runs, retries, and earlier chains.{cache && <> Cached health refreshes in the background about every {cache.refreshIntervalSeconds || 60} seconds while this page is in use.</>} Displayed times follow the Time display setting in Preferences.</p>
  </FilterNamespace.Provider>;
}

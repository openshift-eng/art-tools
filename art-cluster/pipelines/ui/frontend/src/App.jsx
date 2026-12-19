import React, { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { Button, Label, Spinner, Title } from '@patternfly/react-core';
import Alert from './CompactAlert';
import { AuthenticationError, createApi } from './api';
import PipelineHealth from './PipelineHealth';
import ResourceUsage from './ResourceUsage';
import { RunListFreshness, useRunList } from './RunListCache';
import { DocumentationText, PipelineDocumentation, BeforeStarting, AfterStarting, ParameterFields } from './PipelineDocumentation';
import BuildHistory from './BuildHistory';
import BuildHealthWorkspace from './BuildHealthWorkspace';
import TimeDisplay, { useTimePreferences } from './TimeDisplay';
import NavigationGroups, { NavDropdown } from './NavDropdown';
import ClusterObservability from './ClusterObservability';
import Rightsizing from './Rightsizing';
import { PreferencesDialog } from './UserPreferences';
import { initialTenantView, isDefaultLanding, readDefaultTenant } from './preferences';
import ReleaseStatus from './ReleaseStatus';
import Components from './Components';
import Incidents from './Incidents';
import IncidentBanner from './IncidentBanner';
import TenantSelector from './TenantSelector';
import UserMenu, { ImpersonationBanner } from './Impersonation.jsx';
import { loadWorkspaceSession, watchImpersonation } from './impersonation';
import { CronJobDetail, CronJobs } from './CronJobs';
import { isPlainClick, navigateRow, hasReleaseStatus, openshiftResourceHref, parseHash, pipelineTabs, runTabs, viewHref, withTenantFilter } from './navigation';

const CLUSTER_NAME = 'artc2023';
const api = createApi();
const { request } = api;

function navigate(view) {
  window.location.hash = viewHref({ filterNamespace: parseHash().filterNamespace, ...view });
}

function DetailTabs({ view, tabs, labels, activeTab, onSelect, ariaLabel }) {
  return <div className="detail-tabs" role="tablist" aria-label={ariaLabel}>{tabs.map((tab) =>
    <a key={tab} href={viewHref({ ...view, tab })} role="tab" aria-selected={activeTab === tab} className={activeTab === tab ? 'active' : ''} onClick={(event) => {
      if (!isPlainClick(event)) return;
      event.preventDefault();
      onSelect(tab);
      window.history.replaceState(null, '', viewHref({ ...view, tab }));
    }}>{labels[tab]}</a>
  )}</div>;
}

function formatDate(value) {
  return <TimeDisplay value={value} />;
}

function formatDuration(started, completed, now) {
  if (!started) return '—';
  const seconds = Math.floor((new Date(completed).getTime() || now) / 1000 - new Date(started).getTime() / 1000);
  if (!Number.isFinite(seconds)) return '—';
  const elapsed = Math.max(0, seconds);
  const hours = Math.floor(elapsed / 3600);
  const minutes = Math.floor((elapsed % 3600) / 60);
  const remainder = elapsed % 60;
  return [hours && `${hours}h`, (hours || minutes) && `${minutes}m`, `${remainder}s`].filter(Boolean).join(' ');
}

function statusColor(status) {
  if (status === 'Succeeded') return 'green';
  if (status === 'Running') return 'blue';
  if (status === 'Failed' || status?.includes('Timeout')) return 'red';
  if (status === 'Cancelled' || status === 'Warning') return 'orange';
  return 'grey';
}

function Status({ value }) {
  return <Label color={statusColor(value)}>{value || 'Unknown'}</Label>;
}

function RunDetailField({ label, children }) {
  return <div className="run-detail-field"><strong>{label}</strong><div>{children ?? '—'}</div></div>;
}

function RunLabels({ labels }) {
  const entries = Object.entries(labels || {}).sort(([left], [right]) => left.localeCompare(right));
  if (!entries.length) return <span className="muted">None</span>;
  return <div className="metadata-chips">{entries.map(([key, value]) =>
    <span className="metadata-chip" key={key}><code>{key}</code><span>=</span><code>{String(value)}</code></span>
  )}</div>;
}

function RunDetails({ run, filterNamespace }) {
  const pipelineHref = run.pipeline
    ? viewHref({ kind: 'pipeline', namespace: run.namespace, name: run.pipeline, filterNamespace })
    : null;
  const parentHref = run.parentPipelineRun
    ? viewHref({ kind: 'run', namespace: run.namespace, name: run.parentPipelineRun, filterNamespace })
    : null;
  const consoleHref = openshiftResourceHref(run.namespace, 'tekton.dev~v1~PipelineRun', run.name);
  return <section className="panel run-details-panel" role="tabpanel" aria-label="PipelineRun details">
    <h2>PipelineRun details</h2>
    <div className="run-details-grid">
      <div className="run-detail-column">
        <RunDetailField label="Name">{run.name}</RunDetailField>
        <RunDetailField label="Namespace">{run.namespace}</RunDetailField>
        <RunDetailField label="Labels"><RunLabels labels={run.labels} /></RunDetailField>
        <RunDetailField label="Parent PipelineRun">{parentHref ? <a href={parentHref}>{run.parentPipelineRun}</a> : null}</RunDetailField>
        <RunDetailField label="OpenShift Console"><a href={consoleHref} target="_blank" rel="noopener noreferrer">View in OpenShift Console</a></RunDetailField>
      </div>
      <div className="run-detail-column">
        <RunDetailField label="Status"><Status value={run.status} />{run.message && <small className="run-detail-message">{run.message}</small>}</RunDetailField>
        <RunDetailField label="Pipeline">{pipelineHref ? <a href={pipelineHref}>{run.pipeline}</a> : null}</RunDetailField>
        <RunDetailField label="Created">{formatDate(run.created)}</RunDetailField>
        <RunDetailField label="Start time">{formatDate(run.started)}</RunDetailField>
        <RunDetailField label="Completion time">{formatDate(run.completed)}</RunDetailField>
        <RunDetailField label="Duration">{formatDuration(run.started, run.completed, Date.now())}</RunDetailField>
      </div>
    </div>
  </section>;
}

function Field({ label, children, hint }) {
  return <label className="field"><span className="field-label">{label}</span>{children}{hint && <span className="field-hint">{hint}</span>}</label>;
}

function LogText({ text, streaming }) {
  const logRef = useRef(null);
  const followTail = useRef(true);
  useLayoutEffect(() => {
    if (streaming && followTail.current && logRef.current) {
      logRef.current.scrollTop = logRef.current.scrollHeight;
    }
  }, [text, streaming]);
  const onScroll = () => {
    const element = logRef.current;
    if (element) followTail.current = element.scrollHeight - element.scrollTop - element.clientHeight < 48;
  };
  const content = useMemo(() => {
    const parts = [];
    const urlPattern = /https?:\/\/[^\s<>"'`]+/g;
    let cursor = 0;
    for (const match of text.matchAll(urlPattern)) {
      const url = match[0].replace(/[.,;:!?)}\]]+$/, '');
      parts.push(text.slice(cursor, match.index));
      parts.push(<a key={match.index} href={url} target="_blank" rel="noopener noreferrer">{url}</a>);
      cursor = match.index + url.length;
    }
    parts.push(text.slice(cursor));
    return parts;
  }, [text]);
  return <pre ref={logRef} onScroll={onScroll}>{content}</pre>;
}

function ThemeIcon({ theme }) {
  return <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
    {theme === 'dark' ? <><circle cx="12" cy="12" r="4" /><path d="M12 2v2m0 16v2M4.93 4.93l1.42 1.42m11.3 11.3 1.42 1.42M2 12h2m16 0h2M4.93 19.07l1.42-1.42m11.3-11.3 1.42-1.42" /></> : <path d="M20.985 12.486A9 9 0 0 1 11.514 3.015 9 9 0 1 0 20.985 12.486Z" />}
  </svg>;
}

function App() {
  const [requestedView, setView] = useState(parseHash);
  const [namespaces, setNamespaces] = useState(null);
  const view = withTenantFilter(requestedView, namespaces);
  const [initialized, setInitialized] = useState(() => !isDefaultLanding(window.location.hash));
  const [startupAttempt, setStartupAttempt] = useState(0);
  const [preferencesOpen, setPreferencesOpen] = useState(false);
  const [defaultTenant, setDefaultTenant] = useState('');
  const [preferenceNotice, setPreferenceNotice] = useState(null);
  const [releaseCapability, setReleaseCapability] = useState(null);
  const namespace = view.filterNamespace;
  const [session, setSession] = useState(null);
  const [error, setError] = useState('');
  const [authenticationError, setAuthenticationError] = useState(null);
  const [theme, setTheme] = useState(() => document.documentElement.dataset.theme || 'light');
  const [incidentFeed, setIncidentFeed] = useState({ incidents: [], canManage: false, error: '' });
  const activeIncidents = incidentFeed.incidents.filter((incident) => !['resolved', 'deleted'].includes(incident.status));
  const showReleaseStatus = releaseCapability?.namespace === namespace && releaseCapability.enabled;
  useEffect(() => {
    if (!preferenceNotice?.autoDismiss) return undefined;
    const timer = window.setTimeout(() => setPreferenceNotice(null), 5000);
    return () => window.clearTimeout(timer);
  }, [preferenceNotice]);

  useEffect(() => {
    if (!initialized || view === requestedView) return;
    window.history.replaceState(null, '', viewHref(view));
    setView(view);
  }, [view, requestedView, initialized]);

  useEffect(() => {
    if (!namespaces?.length) return;
    let active = true;
    if (!initialized) return undefined;
    const controller = new AbortController();
    const check = async () => {
      if (document.hidden) return;
      try {
        const data = await request(`/api/pipelines?q=release-from-fbc${namespace ? `&namespace=${encodeURIComponent(namespace)}` : ''}`, { signal: controller.signal });
        if (active) setReleaseCapability({ namespace, enabled: hasReleaseStatus(data.items, namespace) });
      } catch (cause) {
        if (active) setReleaseCapability({ namespace, enabled: false, error: cause.message });
      }
    };
    check();
    const timer = window.setInterval(check, 60000);
    return () => { active = false; controller.abort(); window.clearInterval(timer); };
  }, [namespace, namespaces, initialized]);


  useEffect(() => {
    let active = true;
    const refreshIncidents = () => request('/api/incidents')
      .then((data) => { if (active) setIncidentFeed({ incidents: data.incidents || [], canManage: data.canManage === true, error: '' }); })
      .catch((cause) => { if (active) setIncidentFeed({ incidents: [], canManage: false, error: cause.message }); });
    refreshIncidents();
    const timer = window.setInterval(refreshIncidents, 30000);
    return () => { active = false; window.clearInterval(timer); };
  }, []);

  useEffect(() => {
    document.documentElement.dataset.theme = theme;
    document.documentElement.classList.toggle('pf-v6-theme-dark', theme === 'dark');
    try { window.localStorage.setItem('art-pipelines-theme', theme); } catch { /* Browser storage may be unavailable. */ }
  }, [theme]);

  useEffect(() => {
    let active = true;
    let identity = null;
    const stopWatching = watchImpersonation(request, () => identity);
    setError('');
    const unsubscribe = api.subscribeAuthentication(setAuthenticationError);
    const onHashChange = () => {
      setView(parseHash());
      if (!isDefaultLanding(window.location.hash)) setInitialized(true);
    };
    window.addEventListener('hashchange', onHashChange);
    let availableNamespaces = null;
    const initialize = () => {
      if (!active || !identity || !availableNamespaces) return;
      let preferred = '';
      try { preferred = readDefaultTenant(window.localStorage, identity.user, CLUSTER_NAME); } catch { /* Storage may be unavailable. */ }
      const resolved = initialTenantView(window.location.hash, preferred, availableNamespaces);
      setDefaultTenant(availableNamespaces.includes(preferred) ? preferred : '');
      if (resolved.unavailable) setPreferenceNotice({ message: 'Your saved default tenant is no longer accessible. Choose another in Preferences.' });
      setView(resolved.view);
      setInitialized(true);
    };
    loadWorkspaceSession(request, {
      onSession: (next) => { if (active) { identity = next; setSession(next); initialize(); } },
      onNamespaces: (next) => { if (active) { availableNamespaces = next; setNamespaces(next); initialize(); } },
      onError: (cause) => { if (active) setError(cause.message); },
    });
    return () => { active = false; unsubscribe(); stopWatching(); window.removeEventListener('hashchange', onHashChange); };
  }, [startupAttempt]);

  const selectTenant = (tenant) => {
    const current = parseHash();
    const next = { ...(['build-history', 'build-health'].includes(current.kind) && namespace !== tenant ? { kind: current.kind, ...(current.kind === 'build-health' ? { healthView: current.healthView } : {}) } : current), filterNamespace: tenant };
    window.history.replaceState(null, '', viewHref(next));
    setView(next);
  };

  return <div className="app-shell">
    <IncidentBanner incidents={incidentFeed.incidents} error={incidentFeed.error} />
    <header className="topbar">
      <a className="brand" href={viewHref({ kind: 'pipelines', filterNamespace: namespace })}>
        <span className="brand-mark">ART</span><span>Pipelines</span><span className="beta-badge">Beta</span>
      </a>
      <nav className="topnav" aria-label="Workspace navigation">
        <NavigationGroups kind={view.kind === 'konflux-activity' ? 'build-health' : view.kind} namespace={namespace} />
        {session?.resourceDashboard && <NavDropdown label="Observability" id="observability-navigation" kind={view.kind} namespace={namespace} items={[
          { kind: 'pod-usage', label: 'Pod Usage' },
          { kind: 'node-usage', label: 'Node Usage' },
          { kind: 'scaling-scheduling', label: 'Scaling & Scheduling' },
          { kind: 'rightsizing', label: 'Rightsizing' },
        ]} />}
        {showReleaseStatus && <a className={view.kind === 'release-status' ? 'nav active' : 'nav'} href={viewHref({ kind: 'release-status', filterNamespace: namespace })}>ReleaseStatus</a>}
        <a className={view.kind === 'incidents' ? 'nav active' : 'nav'} href={viewHref({ kind: 'incidents', filterNamespace: namespace })}>Incidents{activeIncidents.length > 0 && <Label color="orange" className="incident-count">{activeIncidents.length}</Label>}</a>
      </nav>
      <div className="topbar-right">
        <div className="tenant-control">{['node-usage', 'scaling-scheduling'].includes(view.kind)
          ? <span>Cluster-wide</span>
          : <TenantSelector namespaces={namespaces} namespace={namespace} error={error} disabled={!initialized} onChange={(event) => selectTenant(event.target.value)} />}</div>
        <span className="cluster-name">{CLUSTER_NAME}</span>
        <button className="theme-toggle" type="button" aria-label={theme === 'dark' ? 'Switch to light theme' : 'Switch to dark theme'} onClick={() => setTheme(theme === 'dark' ? 'light' : 'dark')}><ThemeIcon theme={theme} /></button>
        <UserMenu session={session} request={request} disabled={!session} onPreferences={() => setPreferencesOpen(true)} />
      </div>
    </header>
    <ImpersonationBanner session={session} request={request} />
    {preferencesOpen && <PreferencesDialog user={session.user} cluster={CLUSTER_NAME} namespaces={namespaces || []} loading={namespaces === null} defaultTenant={defaultTenant} onClose={() => setPreferencesOpen(false)} onSave={(tenant, { tenantChanged, partial = false }) => {
      setDefaultTenant(tenant);
      if (partial) return;
      if (tenantChanged) selectTenant(tenant);
      setPreferencesOpen(false);
      setPreferenceNotice({ message: 'Preferences saved.', autoDismiss: true });
    }} />}
    <main className="content">
      {authenticationError ? (
        <Alert variant="danger" title={authenticationError.message} className="notice" actionLinks={<Button variant="link" onClick={api.signIn}>Sign in again</Button>} />
      ) : <>
        {error && <Alert variant="danger" title={error} className="notice" actionLinks={!initialized || namespaces === null ? <Button variant="link" onClick={() => setStartupAttempt((attempt) => attempt + 1)}>Retry</Button> : undefined} />}
        {preferenceNotice && <Alert variant="info" title={preferenceNotice.message} className="notice" /> }
        {!initialized || (view.kind !== 'incidents' && namespaces === null) ? (!error && <div className="loading"><Spinner size="lg" /></div>)
          : view.kind !== 'incidents' && namespaces.length === 0 ? <div className="empty">No accessible tenants.</div> : <>
        {view.kind === 'pipelines' && <Pipelines namespace={namespace} />}
        {view.kind === 'runs' && <Runs namespace={namespace} />}
        {view.kind === 'cronjobs' && <CronJobs namespace={namespace} request={request} formatDate={formatDate} />}
        {view.kind === 'cronjob' && <CronJobDetail view={view} request={request} formatDate={formatDate} Status={Status} />}
        {['build-health', 'konflux-activity'].includes(view.kind) && <BuildHealthWorkspace namespace={namespace} namespaces={namespaces} request={request} view={view} onSelectTenant={selectTenant} isArtMember={session?.isArtMember === true && !session?.impersonatingGroup} />}
        {view.kind === 'build-history' && <BuildHistory key={`${namespace}:${session?.isArtMember === true}`} namespace={namespace} view={view} request={request} isArtMember={session?.isArtMember === true} />}
        {['node-usage', 'scaling-scheduling'].includes(view.kind) && (session?.resourceDashboard
          ? <ClusterObservability kind={view.kind} request={request} />
          : <div className="empty">Observability is available to ART members.</div>)}
        {view.kind === 'pod-usage' && (session?.resourceDashboard
          ? <ResourceUsage key={namespace} namespace={namespace} request={request} formatDate={formatDate} />
          : <div className="empty">Resource usage is unavailable for this session.</div>)}
        {view.kind === 'rightsizing' && (session?.resourceDashboard
          ? <Rightsizing key={namespace} namespace={namespace} request={request} />
          : <div className="empty">Rightsizing is available only to ART members.</div>)}
        {view.kind === 'health' && <PipelineHealth namespace={namespace} request={request} />}
        {view.kind === 'release-status' && (showReleaseStatus ? <ReleaseStatus namespace={namespace} request={request} /> : <div className="empty">{releaseCapability?.namespace !== namespace ? 'Checking release pipeline availability…' : releaseCapability.error || 'ReleaseStatus is available for tenants with a release-from-fbc pipeline.'}</div>)}
        {view.kind === 'incidents' && <Incidents
          incidents={incidentFeed.incidents}
          canManage={incidentFeed.canManage}
          csrfToken={session?.csrfToken}
          error={incidentFeed.error}
          onChange={(data) => setIncidentFeed({ incidents: data.incidents || [], canManage: data.canManage === true, error: '' })}
          request={request}
        />}
        {view.kind === 'pipeline' && <PipelineDetail view={view} csrfToken={session?.csrfToken} />}
        {view.kind === 'run' && <RunDetail view={view} csrfToken={session?.csrfToken} />}
        </>}
      </>}
    </main>
  </div>;
}

function Pipelines({ namespace }) {
  const [items, setItems] = useState([]);
  const [search, setSearch] = useState('');
  const [refreshKey, setRefreshKey] = useState(0);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState('');
  const latestUrl = `/api/pipelines/latest-runs${namespace ? `?namespace=${encodeURIComponent(namespace)}` : ''}`;
  const { data: latestData, loading: latestLoading, error: latestFailure } = useRunList(latestUrl, request, refreshKey);
  const latestRuns = Object.fromEntries((latestData?.items || []).map((item) => [`${item.namespace}/${item.pipeline}`, item]));
  const latestError = latestFailure || (latestData?.errors?.length ? `Some latest runs could not be loaded (${[...new Set(latestData.errors.map((item) => item.namespace))].join(', ')})` : '');
  useEffect(() => {
    let active = true;
    setLoading(true);
    setError('');
    request(`/api/pipelines${namespace ? `?namespace=${encodeURIComponent(namespace)}` : ''}`)
      .then((data) => { if (active) setItems(data.items); })
      .catch((cause) => { if (active) setError(cause.message); })
      .finally(() => { if (active) setLoading(false); });
    return () => { active = false; };
  }, [namespace, refreshKey]);
  const filtered = items.filter((item) => item.name.toLowerCase().includes(search.toLowerCase()));
  return <>
    <div className="page-heading"><div><div className="eyebrow">PIPELINE CATALOG</div><Title headingLevel="h1" size="2xl">Pipelines</Title><p>Start a pipeline with its current parameters.</p></div><span className="count">{filtered.length} pipelines</span></div>
    <div className="toolbar"><input className="search-input" placeholder="Search pipeline names" value={search} onChange={(event) => setSearch(event.target.value)} aria-label="Search pipelines" />{!latestData?.cache && <Button variant="secondary" onClick={() => setRefreshKey((value) => value + 1)}>Refresh</Button>}</div>
    {latestData?.cache && <RunListFreshness cache={latestData.cache} loading={latestLoading} onRefresh={() => setRefreshKey((value) => value + 1)} />}
    {error && <Alert variant="danger" title={error} className="notice" />}
    {latestError && <Alert variant="warning" title={latestError} className="notice" />}
    {loading ? <div className="loading"><Spinner size="lg" /></div> : filtered.length === 0 ? <div className="empty">No pipelines match this search.</div> :
      <div className="table-wrap"><table className="data-table"><thead><tr><th>Pipeline</th><th>Namespace</th><th>Last run</th><th>Last run status</th><th>Last run time</th></tr></thead><tbody>
        {filtered.map((item) => {
          const latest = latestRuns[`${item.namespace}/${item.name}`];
          const href = viewHref({ kind: 'pipeline', ...item, filterNamespace: namespace });
          const onNavigate = (event) => navigateRow(event, href);
          return <tr key={`${item.namespace}/${item.name}`} onClick={onNavigate} onAuxClick={onNavigate} tabIndex={0} onKeyDown={onNavigate}>
            <td className="primary-cell"><a href={href}>{item.name}</a></td><td>{item.namespace}</td>
            <td>{latest ? <a href={viewHref({ kind: 'run', ...latest, filterNamespace: namespace })}>{latest.name}</a> : latestLoading ? 'Loading…' : '—'}</td>
            <td>{latest ? <Status value={latest.status} /> : '—'}</td><td>{latest ? formatDate(latest.created) : '—'}</td>
          </tr>;
        })}
      </tbody></table></div>}
  </>;
}

function Runs({ namespace, pipeline = '', embedded = false, filterNamespace = namespace }) {
  const { displayTimezone } = useTimePreferences();
  const [page, setPage] = useState(1);
  const [search, setSearch] = useState('');
  const [status, setStatus] = useState('');
  const [since, setSince] = useState('');
  const [until, setUntil] = useState('');
  const [submitted, setSubmitted] = useState({ search: '', status: '', since: '', until: '' });
  const [refreshKey, setRefreshKey] = useState(0);
  const [now, setNow] = useState(Date.now());
  useEffect(() => {
    const interval = window.setInterval(() => setNow(Date.now()), 30000);
    return () => window.clearInterval(interval);
  }, []);
  const params = new URLSearchParams({ page: String(page), page_size: '50' });
  if (namespace) params.set('namespace', namespace);
  if (pipeline) params.set('pipeline', pipeline);
  if (submitted.search) params.set('q', submitted.search);
  if (submitted.status) params.set('status', submitted.status);
  if (submitted.since) params.set('since', new Date(`${submitted.since}T00:00:00${submitted.timezone === 'UTC' ? 'Z' : ''}`).toISOString());
  if (submitted.until) params.set('until', new Date(`${submitted.until}T23:59:59${submitted.timezone === 'UTC' ? 'Z' : ''}`).toISOString());
  const { data, loading, error } = useRunList(`/api/runs?${params}`, request, refreshKey);
  const items = data?.items || [];
  const total = data?.total || 0;
  const warnings = data?.errors || [];
  const searchRuns = (event) => {
    event.preventDefault(); setPage(1); setSubmitted({ search, status, since, until, timezone: displayTimezone }); setRefreshKey((value) => value + 1);
  };
  return <>
    {embedded ? <div className="embedded-runs-heading"><h2>PipelineRuns</h2><span className="count">{total} runs</span></div> : <div className="page-heading"><div><div className="eyebrow">EXECUTION HISTORY</div><Title headingLevel="h1" size="2xl">PipelineRuns</Title><p>Find runs, inspect logs, or rebuild with new values.</p></div><span className="count">{total} runs</span></div>}
    <RunListFreshness cache={data?.cache} loading={loading} onRefresh={() => setRefreshKey((value) => value + 1)} />
    <form className="toolbar run-filters" onSubmit={searchRuns}>
      <input className="search-input" placeholder={pipeline ? 'Search run names' : 'Pipeline or run name'} value={search} onChange={(event) => setSearch(event.target.value)} aria-label="Search runs" />
      <select value={status} onChange={(event) => setStatus(event.target.value)} aria-label="Status"><option value="">All statuses</option>{['Succeeded', 'Warning', 'Failed', 'Running', 'Cancelled', 'PipelineRunTimeout'].map((item) => <option key={item}>{item}</option>)}</select>
      <input type="date" value={since} onChange={(event) => setSince(event.target.value)} aria-label={`From date (${displayTimezone === 'UTC' ? 'UTC' : 'Local'})`} />
      <input type="date" value={until} onChange={(event) => setUntil(event.target.value)} aria-label={`To date (${displayTimezone === 'UTC' ? 'UTC' : 'Local'})`} />
      <Button type="submit" variant="primary">Search</Button>
    </form>
    {(submitted.since || submitted.until) && <p className="field-hint">Applied date filter: {submitted.timezone === 'UTC' ? 'UTC' : 'Local'}{submitted.timezone !== displayTimezone ? ' · Search again to apply the current time preference.' : ''}</p>}
    {error && <Alert variant="danger" title={error} className="notice" />}
    {warnings.length > 0 && <Alert variant="warning" title={`Some history could not be loaded (${warnings.map((item) => item.namespace).join(', ')})`} className="notice" />}
    {!items.length && (loading || data?.cache?.warming) ? <div className="loading"><Spinner size="lg" /></div> : items.length === 0 ? <div className="empty">No runs match these filters.</div> : <div className="table-wrap"><table className="data-table"><thead><tr><th>PipelineRun</th><th>Pipeline</th><th>Namespace</th><th>Status</th><th>Run state</th><th>Started</th><th>Duration</th></tr></thead><tbody>
      {items.map((item) => {
        const href = viewHref({ kind: 'run', ...item, filterNamespace });
        const onNavigate = (event) => navigateRow(event, href);
        return <tr key={`${item.namespace}/${item.uid}`} onClick={onNavigate} onAuxClick={onNavigate} tabIndex={0} onKeyDown={onNavigate}>
          <td className="primary-cell"><a href={href}>{item.name}</a></td><td>{item.pipeline ? <a href={viewHref({ kind: 'pipeline', namespace: item.namespace, name: item.pipeline, filterNamespace })}>{item.pipeline}</a> : '—'}</td><td>{item.namespace}</td><td><Status value={item.status} /></td><td><span className={`run-state-bar ${statusColor(item.status)}`} role="img" aria-label={`${item.status} run state`} /></td><td>{formatDate(item.started || item.created)}</td><td>{formatDuration(item.started, item.completed, now)}</td>
        </tr>;
      })}</tbody></table></div>}
    <div className="pagination"><span>{total === 0 ? '0' : (page - 1) * 50 + 1}–{Math.min(page * 50, total)} of {total}</span><Button variant="secondary" isDisabled={page <= 1 || loading} onClick={() => setPage(page - 1)}>Previous</Button><Button variant="secondary" isDisabled={page * 50 >= total || loading} onClick={() => setPage(page + 1)}>Next</Button></div>
  </>;
}

function PipelineParameters({ parameters }) {
  return <div className="definition-list">{parameters.map((param) => <div key={param.name}><strong>{param.name}</strong><span><DocumentationText text={param.description || 'No description'} /></span><small>{param.type || 'string'} · {Object.hasOwn(param, 'default') ? 'Has default' : 'Required'}</small></div>)}</div>;
}

function PipelineDetail({ view, csrfToken }) {
  const [pipeline, setPipeline] = useState(null);
  const [activeTab, setActiveTab] = useState(view.tab);
  const [form, setForm] = useState(false);
  const [error, setError] = useState('');
  useEffect(() => {
    request(`/api/pipelines/${view.namespace}/${view.name}`).then(setPipeline).catch((cause) => setError(cause.message));
  }, [view.namespace, view.name]);
  useEffect(() => { setActiveTab(view.tab); }, [view.namespace, view.name, view.tab]);
  return <>
    <Button component="a" variant="link" className="back" href={viewHref({ kind: 'pipelines', filterNamespace: view.filterNamespace })}>← Pipelines</Button>
    {error && <Alert variant="danger" title={error} className="notice" />}
    {!pipeline ? <div className="loading"><Spinner size="lg" /></div> : <>
      <div className="page-heading detail-heading"><div><div className="eyebrow">{pipeline.namespace}</div><Title headingLevel="h1" size="2xl">{pipeline.name}</Title><p className="pipeline-summary"><DocumentationText text={pipeline.documentation?.summary || pipeline.description || 'Tekton Pipeline'} /></p></div><Button variant="primary" onClick={() => setForm(true)}>Start pipeline</Button></div>
      <DetailTabs view={view} tabs={pipelineTabs} labels={{ details: 'Details', runs: 'PipelineRuns' }} activeTab={activeTab} onSelect={setActiveTab} ariaLabel="Pipeline views" />
      {activeTab === 'details' ? <section className="panel"><PipelineDocumentation documentation={pipeline.documentation} />{pipeline.documentation ? <details className="pipeline-parameter-group"><summary>Parameters · {pipeline.parameters.length}</summary><PipelineParameters parameters={pipeline.parameters} /></details> : <><h2>Parameters <span className="muted">{pipeline.parameters.length}</span></h2><PipelineParameters parameters={pipeline.parameters} /></>}</section> : <Runs namespace={view.namespace} pipeline={view.name} filterNamespace={view.filterNamespace} embedded />}
      {form && <RunForm namespace={view.namespace} pipeline={view.name} csrfToken={csrfToken} onClose={() => setForm(false)} />}
    </>}
  </>;
}

function RunDetail({ view, csrfToken }) {
  const [run, setRun] = useState(null);
  const [children, setChildren] = useState(null);
  const [childrenError, setChildrenError] = useState('');
  const [logs, setLogs] = useState(null);
  const [logsError, setLogsError] = useState('');
  const [fullLogs, setFullLogs] = useState(null);
  const [fullLogsError, setFullLogsError] = useState('');
  const [loadingFullLogs, setLoadingFullLogs] = useState(false);
  const [streamKey, setStreamKey] = useState(0);
  const [events, setEvents] = useState(null);
  const [eventsError, setEventsError] = useState('');
  const [activeTab, setActiveTab] = useState(() => runTabs.includes(view.tab) ? view.tab : 'details');
  const [form, setForm] = useState(false);
  const [error, setError] = useState('');
  const runKey = `${view.namespace}/${view.name}/${view.uid || ''}`;
  const currentRun = useRef(null);
  const pending = useRef({});
  const url = `/api/runs/${view.namespace}/${view.name}?uid=${encodeURIComponent(view.uid || '')}`;
  const childrenUrl = `/api/runs/${view.namespace}/${view.name}/children`;
  const logsUrl = `/api/runs/${view.namespace}/${view.name}/logs?uid=${encodeURIComponent(view.uid || '')}`;
  const streamUrl = `/api/runs/${view.namespace}/${view.name}/logs/stream?uid=${encodeURIComponent(view.uid || '')}`;
  const eventsUrl = `/api/runs/${view.namespace}/${view.name}/events?uid=${encodeURIComponent(view.uid || '')}`;
  const selectedRun = run?.namespace === view.namespace && run?.name === view.name && (!view.uid || run.uid === view.uid);
  const liveRun = selectedRun && run.source === 'live' && !run.completed && !run.componentReporting?.terminal;
  const fullLogsUrl = selectedRun && run.uid && run.started && run.completed
    ? `/api/runs/${encodeURIComponent(run.namespace)}/${encodeURIComponent(run.name)}/logs/full?uid=${encodeURIComponent(run.uid)}`
    : null;
  const tryFullLogs = Boolean(fullLogsUrl && activeTab === 'logs' &&
    (logs?.source === 'archive' || logs?.truncated || logs?.missing || logs?.available === false || logsError));
  const fullLogText = fullLogs?.url === fullLogsUrl ? fullLogs.text : null;
  const displayedLog = selectedRun ? (fullLogText ?? logs?.text ?? '') : '';
  const logPlaceholder = (logsError || fullLogsError) && !loadingFullLogs ? 'Logs are not available.' : 'Loading logs…';
  useLayoutEffect(() => {
    currentRun.current = runKey;
    return () => {
      currentRun.current = null;
      Object.values(pending.current).forEach((controller) => controller.abort());
      pending.current = {};
    };
  }, [runKey]);
  const load = useCallback((kind, path, onSuccess, onFailure) => {
    pending.current[kind]?.abort();
    const controller = new AbortController();
    pending.current[kind] = controller;
    request(path, { signal: controller.signal })
      .then((data) => {
        if (currentRun.current === runKey && !controller.signal.aborted) onSuccess(data);
      })
      .catch((cause) => {
        if (currentRun.current === runKey && !controller.signal.aborted) onFailure(cause);
      });
  }, [runKey]);
  const refresh = useCallback(() => {
    setError('');
    load('run', url, setRun, (cause) => setError(cause.message));
  }, [load, url]);
  const refreshChildren = useCallback(() => {
    setChildrenError('');
    load('children', childrenUrl, setChildren, (cause) => setChildrenError(cause.message));
  }, [load, childrenUrl]);
  const refreshEvents = useCallback(() => {
    setEventsError('');
    load('events', eventsUrl, setEvents, (cause) => setEventsError(cause.message));
  }, [load, eventsUrl]);
  useEffect(() => { setActiveTab(view.tab); }, [runKey, view.tab]);
  useEffect(() => { setRun(null); setChildren(null); setChildrenError(''); setLogs(null); setLogsError(''); setEvents(null); setEventsError(''); setForm(false); refresh(); refreshChildren(); }, [refresh, refreshChildren]);
  useEffect(() => {
    if (!selectedRun || liveRun) return undefined;
    setLogsError('');
    load('logs', logsUrl, setLogs, (cause) => setLogsError(cause.message));
    return undefined;
  }, [selectedRun, liveRun, logsUrl, load]);
  useEffect(() => {
    setFullLogs(null);
    setFullLogsError('');
    setLoadingFullLogs(tryFullLogs);
    if (!tryFullLogs) return undefined;
    const controller = new AbortController();
    request(fullLogsUrl, { signal: controller.signal, responseType: 'text' })
      .then((text) => { if (!controller.signal.aborted) setFullLogs({ url: fullLogsUrl, text }); })
      .catch((cause) => { if (!controller.signal.aborted) setFullLogsError(cause.message); })
      .finally(() => { if (!controller.signal.aborted) setLoadingFullLogs(false); });
    return () => controller.abort();
  }, [tryFullLogs, fullLogsUrl, logs]);
  useEffect(() => {
    if (!liveRun) return undefined;
    let sections = new Map();
    let truncated = false;
    let flushTimer = null;
    const source = new EventSource(streamUrl);
    const update = () => {
      if (flushTimer) return;
      flushTimer = window.setTimeout(() => {
        flushTimer = null;
        setLogs({ source: 'live', text: [...sections.values()].map((section) => `${section.title}\n${section.text}`).join('\n\n'), truncated });
      }, 100);
    };
    source.addEventListener('reset', () => { window.clearTimeout(flushTimer); flushTimer = null; sections = new Map(); truncated = false; setLogsError(''); setLogs({ source: 'live', text: '', truncated: false }); });
    source.addEventListener('chunk', (event) => {
      const { key, title, text } = JSON.parse(event.data);
      const section = sections.get(key) || { title, text: '' };
      sections.set(key, { title, text: section.text + text });
      update();
    });
    source.addEventListener('truncated', () => { truncated = true; update(); });
    source.addEventListener('failure', (event) => {
      const failure = JSON.parse(event.data);
      setLogsError(failure.message);
      if (failure.status === 401) {
        source.close();
        api.checkSession().catch((cause) => setLogsError(cause.message));
      }
    });
    source.addEventListener('done', () => {
      source.close();
      window.clearTimeout(flushTimer);
      load('logs', logsUrl, (data) => { setLogs(data); setLogsError(''); }, (cause) => setLogsError(cause.message));
    });
    source.onerror = () => {
      setLogsError('Log stream interrupted. Reconnecting…');
      api.checkSession().catch((cause) => {
        if (cause instanceof AuthenticationError) source.close();
        setLogsError(cause.message);
      });
    };
    return () => { source.close(); window.clearTimeout(flushTimer); };
  }, [liveRun, streamKey, streamUrl, logsUrl, load]);
  useEffect(() => { if (activeTab === 'events') refreshEvents(); }, [activeTab, refreshEvents]);
  useEffect(() => {
    if (!liveRun) return undefined;
    const interval = window.setInterval(() => { refresh(); if (activeTab === 'events') refreshEvents(); }, 10000);
    return () => window.clearInterval(interval);
  }, [liveRun, activeTab, refresh, refreshEvents]);
  useEffect(() => {
    if (!liveRun) return undefined;
    const interval = window.setInterval(refreshChildren, 30000);
    return () => window.clearInterval(interval);
  }, [liveRun, refreshChildren]);
  const refreshVisible = () => { refresh(); refreshChildren(); if (liveRun) setStreamKey((value) => value + 1); else load('logs', logsUrl, setLogs, (cause) => setLogsError(cause.message)); if (activeTab === 'events') refreshEvents(); };
  return <>
    <Button component="a" variant="link" className="back" href={viewHref({ kind: 'runs', filterNamespace: view.filterNamespace })}>← PipelineRuns</Button>
    {error && <Alert variant="danger" title={error} className="notice" />}
    {!run ? <div className="loading"><Spinner size="lg" /></div> : <>
      <div className="page-heading detail-heading">
        <div>
          <div className="eyebrow">{run.namespace} / {run.pipeline || 'PipelineRun'}</div>
          <Title headingLevel="h1" size="2xl">{run.name}</Title>
          <div className="detail-meta">
            <Status value={run.status} />
            <span>Created {formatDate(run.created)}</span>
            {run.parentPipelineRun && <span>Parent PipelineRun: <a href={viewHref({ kind: 'run', namespace: run.namespace, name: run.parentPipelineRun, filterNamespace: view.filterNamespace })}>{run.parentPipelineRun}</a></span>}
            {run.schedulerJob && <span>Scheduler Job <a href={openshiftResourceHref(run.schedulerJob.namespace, 'batch~v1~Job', run.schedulerJob.name)}>{run.schedulerJob.name}</a></span>}
            {run.rebuiltFrom && <span>Rebuilt from <a href={viewHref({ kind: 'run', namespace: run.namespace, name: run.rebuiltFrom.name, uid: run.rebuiltFrom.uid, filterNamespace: view.filterNamespace })}>{run.rebuiltFrom.name}</a></span>}
          </div>
          {children?.items.length > 0 && <div className="related-runs"><strong>Triggered PipelineRuns</strong><div>{children.items.map((child) => <a key={child.uid} href={viewHref({ kind: 'run', namespace: run.namespace, name: child.name, uid: child.uid, filterNamespace: view.filterNamespace })}>{child.name}</a>)}</div></div>}
        </div>
        <div className="detail-actions">
          <Button variant="secondary" onClick={refreshVisible}>Refresh</Button>
          {run.pipeline && <Button variant="primary" onClick={() => setForm(true)}>Rebuild with parameters</Button>}
        </div>
      </div>
      {childrenError && <Alert variant="warning" title={`Child PipelineRuns could not be loaded: ${childrenError}`} className="notice" />}
      {children?.errors?.length > 0 && <Alert variant="warning" title="Some child PipelineRuns could not be loaded" className="notice" />}
      <DetailTabs view={view} tabs={runTabs} labels={{ details: 'Details', components: `Components (${run.components?.length || 0})`, logs: 'Logs', events: 'Events', parameters: `Parameters (${run.parameters.length})`, tasks: `Task runs (${run.tasks.length})` }} activeTab={activeTab} onSelect={setActiveTab} ariaLabel="PipelineRun views" />
      {activeTab === 'details' && <RunDetails run={run} filterNamespace={view.filterNamespace} />}
      {activeTab === 'logs' && <section className="panel logs-panel" role="tabpanel">
        <div className="section-heading">
          <h2>Logs</h2>
        </div>
        {loadingFullLogs && <p role="status" className="muted">Loading full console from Loki…</p>}
        {fullLogsError && <Alert variant="warning" title="Could not load the full console from Loki" className="notice">{fullLogsError}</Alert>}
        {fullLogText === null && logsError && <Alert variant="warning" title={logsError} className="notice" />}
        {fullLogText === null && logs?.truncated && <Alert variant="warning" title="Log preview is limited to 8 MB per step or archive" className="notice" />}
        {fullLogText === null && logs?.available !== false && (logs?.source === 'archive' || logs?.missing) &&
          <p className="muted">The displayed log may be incomplete.</p>}
        <LogText text={displayedLog || logPlaceholder} streaming={liveRun} />
      </section>}
      {activeTab === 'events' && <section className="panel events-panel" role="tabpanel"><div className="section-heading"><h2>Events</h2></div><p className="muted">Updates every 10 seconds while the run is active.</p>{eventsError && <Alert variant="danger" title={eventsError} className="notice" />}{!events && !eventsError ? <div className="loading"><Spinner size="lg" /></div> : events?.items.length ? <div className="table-wrap"><table className="data-table events-table"><thead><tr><th>Last seen</th><th>Type</th><th>Resource</th><th>Reason</th><th>Message</th><th>Count</th></tr></thead><tbody>{events.items.map((event) => <tr key={event.uid}><td>{formatDate(event.lastSeen)}</td><td><Label color={event.type === 'Warning' ? 'red' : 'grey'}>{event.type}</Label></td><td><strong>{event.kind}</strong><small>{event.object}</small></td><td>{event.reason || '—'}</td><td className="event-message">{event.message || '—'}</td><td>{event.count}</td></tr>)}</tbody></table></div> : !eventsError && <p className="muted">No events are available for this run.</p>}</section>}
      {activeTab === 'components' && <Components run={run} Status={Status} />}
      {activeTab === 'parameters' && <section className="panel" role="tabpanel"><h2>Parameters <span className="muted">{run.parameters.length}</span></h2>{run.parameters.length ? <div className="value-list">{run.parameters.map((param) => <div key={param.name}><span>{param.name}</span><code>{typeof param.value === 'string' ? param.value : JSON.stringify(param.value)}</code></div>)}</div> : <p className="muted">This run did not specify parameters.</p>}</section>}
      {activeTab === 'tasks' && <section className="panel" role="tabpanel">{run.message && <Alert variant="warning" className="run-message" title={run.message} />}<h2>Task runs</h2>{run.tasks.length ? <div className="task-list">{run.tasks.map((task) => <div key={task.name}><strong>{task.pipelineTaskName || task.name}</strong><small>{task.name}</small></div>)}</div> : <p className="muted">No task runs recorded.</p>}</section>}
      {form && <RunForm namespace={run.namespace} pipeline={run.pipeline} sourceRun={{ name: run.name, uid: run.uid }} csrfToken={csrfToken} onClose={() => setForm(false)} />}
    </>}
  </>;
}

function RunForm({ namespace, pipeline, sourceRun, csrfToken, onClose }) {
  const [form, setForm] = useState(null);
  const [values, setValues] = useState({});
  const [workspaces, setWorkspaces] = useState('[]');
  const [error, setError] = useState('');
  const [saving, setSaving] = useState(false);
  const params = new URLSearchParams();
  if (sourceRun) { params.set('source_run', sourceRun.name); params.set('source_uid', sourceRun.uid); }
  useEffect(() => {
    request(`/api/pipelines/${namespace}/${pipeline}/form?${params}`)
      .then((data) => {
        setForm(data);
        setValues(Object.fromEntries(data.parameters.map((item) => {
          const value = item.enum?.length && !item.enum.includes(item.value) ? '' : item.value ?? '';
          return [item.name, item.type === 'string' ? value : JSON.stringify(item.value ?? (item.type === 'array' ? [] : {}), null, 2)];
        })));
        setWorkspaces(JSON.stringify(data.workspaces, null, 2));
      }).catch((cause) => setError(cause.message));
  }, [namespace, pipeline, sourceRun?.uid]);
  const submit = async (event) => {
    event.preventDefault(); setError(''); setSaving(true);
    try {
      const typedValues = {};
      for (const item of form.parameters) typedValues[item.name] = item.type === 'string' ? values[item.name] : JSON.parse(values[item.name]);
      const bindings = JSON.parse(workspaces);
      if (!Array.isArray(bindings)) throw new Error('Workspace bindings must be a JSON array.');
      const created = await request('/api/runs', {
        method: 'POST', headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': csrfToken },
        body: JSON.stringify({ namespace, pipeline, resourceVersion: form.resourceVersion, values: typedValues, workspaces: bindings, sourceRun: sourceRun || null }),
      });
      onClose(); navigate({ kind: 'run', ...created });
    } catch (cause) { setError(cause.message); }
    finally { setSaving(false); }
  };
  return <div className="modal-backdrop" role="presentation" onMouseDown={(event) => event.target === event.currentTarget && onClose()}><div className="modal" role="dialog" aria-modal="true" aria-label={sourceRun ? 'Rebuild PipelineRun' : 'Start PipelineRun'}>
    <div className="modal-header"><div><div className="eyebrow">{namespace} / {pipeline}</div><h2>{sourceRun ? 'Rebuild with parameters' : 'Start pipeline'}</h2><p>{sourceRun ? `Values from ${sourceRun.name} are prefilled. Current pipeline defaults fill any missing values.` : 'Review parameters before creating a new PipelineRun.'}</p></div><button className="close" type="button" onClick={onClose} aria-label="Close">×</button></div>
    {!form ? <div className="loading"><Spinner size="lg" /></div> : <form onSubmit={submit}>
      <div className="modal-body">
        {form.removedParameters.length > 0 && <Alert variant="warning" title={`These old parameters are no longer in the pipeline and will be omitted: ${form.removedParameters.join(', ')}`} className="notice" />}
        <BeforeStarting documentation={form.documentation} />
        <ParameterFields parameters={form.parameters} documentation={form.documentation} showAll={Boolean(error)} renderField={(item) => <Field key={item.name} label={<>{item.name} <span className="origin">{item.source === 'run' ? 'Previous run' : item.source === 'default' ? 'Pipeline default' : 'Required'}</span></>} hint={<DocumentationText text={item.description || (item.type !== 'string' ? `Enter a JSON ${item.type}` : '')} />}>
          {item.enum?.length ? <select value={values[item.name] ?? ''} onChange={(event) => setValues({ ...values, [item.name]: event.target.value })} required={!item.enum.includes('')}>{!item.enum.includes('') && <option value="" disabled>Select a value</option>}{item.enum.map((option) => <option key={option} value={option}>{option}</option>)}</select> :
            <textarea rows={item.type === 'string' ? 2 : 5} value={values[item.name] ?? ''} onChange={(event) => setValues({ ...values, [item.name]: event.target.value })} required={item.source === 'required'} />}
        </Field>} />
        <AfterStarting documentation={form.documentation} />
        {form.workspaceDefinitions.length > 0 && <Field label="Workspace bindings" hint="JSON array of Tekton workspace bindings; required workspace names must be present."><textarea rows={7} value={workspaces} onChange={(event) => setWorkspaces(event.target.value)} /></Field>}
        {error && <Alert variant="danger" title={error} className="notice" />}
      </div>
      <div className="modal-footer"><Button variant="secondary" onClick={onClose}>Cancel</Button><Button type="submit" variant="primary" isDisabled={saving || !csrfToken}>{saving ? 'Starting…' : 'Start PipelineRun'}</Button></div>
    </form>}
  </div></div>;
}

export default App;

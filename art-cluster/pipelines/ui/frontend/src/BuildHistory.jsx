import React, { useEffect, useMemo, useRef, useState } from 'react';
import { Alert, Button, Label, Spinner, Title } from '@patternfly/react-core';
import { viewHref } from './navigation';
import { downloadJson, matchesBuild, outcomeName, safeUrl, stageResults } from './buildHistoryUtils';
import HistoryFilters from './HistoryFilters';
import './buildHistory.css';

const columns = [['name', 'Name'], ['outcome', 'Outcome'], ['type', 'Type'], ['nvr', 'NVR'], ['source_repo', 'Source'], ['assembly', 'Assembly'], ['group', 'Group'], ['start_time', 'Time'], ['stages', 'Pipelines'], ['links', 'Links']];
const color = (value) => ({ Success: 'green', Failure: 'red', Cancelled: 'orange', Pending: 'blue' }[outcomeName(value)] || 'grey');
const dateInput = (date) => date.toISOString().slice(0, 16);
export function formatTime(value, displayTimezone = 'local') {
  if (!value) return '—';
  const date = new Date(value);
  if (!Number.isFinite(date.getTime())) return '—';
  const zone = displayTimezone === 'UTC' ? { timeZone: 'UTC' } : {};
  const day = date.toLocaleDateString(undefined, { month: 'short', day: 'numeric', ...zone });
  const time = date.toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23', ...zone });
  return `${day} · ${time}`;
}

export function formatRelativeTime(value, now = Date.now()) {
  if (!value) return '';
  const seconds = (new Date(value).getTime() - Number(now)) / 1000;
  if (!Number.isFinite(seconds)) return '';
  if (Math.abs(seconds) < 60) return 'just now';
  for (const [unit, size] of [['year', 31536000], ['month', 2592000], ['week', 604800], ['day', 86400], ['hour', 3600], ['minute', 60]]) {
    if (Math.abs(seconds) >= size) return new Intl.RelativeTimeFormat(undefined, { numeric: 'always' }).format(Math.trunc(seconds / size), unit);
  }
  return '';
}

export function BuildTime({ value, displayTimezone = 'local', now }) {
  const date = new Date(value);
  const valid = value && Number.isFinite(date.getTime());
  const relative = formatRelativeTime(value, now);
  return <time dateTime={valid ? value : undefined} title={valid ? date.toLocaleString(undefined, { dateStyle: 'full', timeStyle: 'long', ...(displayTimezone === 'UTC' ? { timeZone: 'UTC' } : {}) }) : undefined}>
    {formatTime(value, displayTimezone)}{relative && <small className="muted history-relative-time">({relative})</small>}
  </time>;
}

function TimezoneSwitch({ value, onChange }) {
  return <div className="history-timezone" role="group" aria-label="Display time zone">
    <button type="button" aria-pressed={value === 'local'} title="Show browser-local time" onClick={() => onChange('local')}>Local</button>
    <button type="button" aria-pressed={value === 'UTC'} title="Show UTC time" onClick={() => onChange('UTC')}>UTC</button>
  </div>;
}

export function defaults(search = '', isArtMember = false) {
  const params = new URLSearchParams(search);
  const period = params.get('period');
  const assembly = params.get('assembly') ?? 'stream';
  return {
    name: params.get('name') || '', assembly, assemblyChoice: ['stream', 'test'].includes(assembly) ? assembly : 'other', group: params.get('group') || '',
    outcome: params.getAll('outcome'), build_type: params.getAll('build_type'), nvr: params.get('nvr') || '',
    hermetic: isArtMember && ['true', 'false', 'both'].includes(params.get('hermetic')) ? params.get('hermetic') : 'true',
    ...Object.fromEntries(['image_sha_tag', 'source_repo', 'commitish', 'art_job_url'].map((key) => [key, isArtMember ? params.get(key) || '' : ''])),
    period: ['24h', '7d', '30d', 'custom'].includes(period) ? period : params.has('after') || params.has('before') ? 'custom' : '7d',
    after: params.get('after')?.slice(0, 16) || dateInput(new Date(Date.now() - 7 * 86400000)),
    before: params.get('before')?.slice(0, 16) || dateInput(new Date()),
  };
}

export function fetchForm(form, now = new Date()) {
  const days = { '24h': 1, '7d': 7, '30d': 30 }[form.period];
  return days ? { ...form, after: dateInput(new Date(now.getTime() - days * 86400000)), before: dateInput(now) } : form;
}

export function searchForm(search, groups, isArtMember = false) {
  const form = defaults(search, isArtMember);
  return { ...form, group: form.group || groups[0] || '' };
}

export function formParams(form, isArtMember = false) {
  const params = new URLSearchParams({ engine: 'konflux', hermetic: isArtMember ? form.hermetic || 'true' : 'true' });
  for (const key of ['group', 'name', 'assembly', 'outcome', 'nvr', 'build_type', 'after', 'before', 'period', ...(isArtMember ? ['image_sha_tag', 'source_repo', 'commitish', 'art_job_url'] : [])]) {
    const value = form[key];
    if (Array.isArray(value)) value.forEach((item) => params.append(key, item));
    else if (value) params.set(key, ['after', 'before'].includes(key) ? `${value}:00Z` : value);
  }
  return params;
}

export function ExternalLink({ href, children }) {
  const url = safeUrl(href);
  return url ? <a href={url} target="_blank" rel="noopener noreferrer">{children}</a> : <span>{children}</span>;
}

function StageIcon({ status }) {
  return <svg className="history-stage-icon" viewBox="0 0 16 16" fill="none" stroke="currentColor" strokeWidth="1.4" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
    {status === 'Pending' ? <path d="M8 2a6 6 0 1 0 6 6" /> : <circle cx="8" cy="8" r="6" />}
    {status === 'Succeeded' && <path d="m5 8 2 2 4-4" />}
    {status === 'Failed' && <path d="m5.5 5.5 5 5m0-5-5 5" />}
    {status === 'Cancelled' && <path d="m4 12 8-8" />}
    {status === 'Not run' && <path d="M5 8h6" />}
    {status === 'Not recorded' && <><path d="M6.5 6a1.5 1.5 0 0 1 3 0c0 1-1.5 1-1.5 2" /><circle cx="8" cy="10.5" r=".3" fill="currentColor" stroke="none" /></>}
  </svg>;
}

export function BuildStages({ build }) {
  return <div className="history-stages">{stageResults(build).map((stage) => {
    const className = `history-stage stage-${stage.status.toLowerCase().replaceAll(' ', '-')}`;
    const label = `${stage.name}: ${stage.status}`;
    const content = <><StageIcon status={stage.status} /><span>{stage.name}</span></>;
    return stage.url
      ? <a key={stage.name} className={className} title={label} aria-label={label} href={stage.url} target="_blank" rel="noopener noreferrer">{content}</a>
      : <span key={stage.name} className={className} title={label} aria-label={label}>{content}</span>;
  })}</div>;
}

function PackageList({ title, items = [] }) {
  const [query, setQuery] = useState('');
  const values = typeof items === 'string' ? items.split('\n') : items || [];
  const visible = values.filter((item) => String(item).toLowerCase().includes(query.toLowerCase()));
  return <details className="panel history-packages"><summary>{title} <span className="muted">{values.length}</span></summary>
    <input aria-label={`Filter ${title.toLowerCase()}`} value={query} onChange={(event) => setQuery(event.target.value)} placeholder="Filter packages" />
    <pre>{visible.join('\n') || 'No packages recorded'}</pre>
  </details>;
}

function DetailField({ label, value }) {
  if (value === null || value === undefined || value === '') return null;
  return <div><dt>{label}</dt><dd>{typeof value === 'object' ? JSON.stringify(value) : String(value)}</dd></div>;
}

export function BuildRecord({ build, displayTimezone = 'local' }) {
  return <>
    <div className="page-heading history-build-heading"><div className="history-build-identity"><div className="eyebrow">{build.group} / {build.type}</div><Title headingLevel="h1" size="2xl">{build.name}</Title><p className="history-detail-nvr" title={build.nvr}>{build.nvr}</p></div>
      <div className="history-actions"><Label color={color(build.outcome)}>{build.outcome}</Label><Button variant="secondary" className="history-download" onClick={() => downloadJson(build, `${build.record_id}.json`)}>Download JSON</Button></div>
    </div>
    <section className="panel"><h2>Build details</h2><dl className="history-details">{[
      ['Group', build.group], ['Assembly', build.assembly],
      ['Engine', build.engine], ['Hermetic', build.hermetic], ['Version', build.version], ['Release', build.release],
      ['Started', formatTime(build.start_time, displayTimezone)], ['Completed', formatTime(build.end_time, displayTimezone)],
      ['Image pullspec', build.image_pullspec], ['Image tag', build.image_tag], ['Source commit', build.commitish],
    ].map(([label, value]) => <DetailField key={label} label={label} value={value} />)}</dl>
      <div className="history-actions"><ExternalLink href={build.source_repo}>Source repository</ExternalLink><ExternalLink href={build.art_job_url}>ART job</ExternalLink><BuildStages build={build} /></div>
    </section>
    <PackageList title="Installed packages" items={build.installed_packages} />
    <PackageList title="Installed RPMs" items={build.installed_rpms} />
    <details className="panel history-packages"><summary>All recorded fields</summary><pre>{JSON.stringify(build, null, 2)}</pre></details>
  </>;
}

function BuildDetail({ namespace, view, request, displayTimezone, onTimezoneChange }) {
  const [build, setBuild] = useState(null);
  const [error, setError] = useState('');
  useEffect(() => {
    const controller = new AbortController();
    setBuild(null); setError('');
    const path = `/api/build-history/${encodeURIComponent(view.buildType)}/${encodeURIComponent(view.recordId)}`;
    request(`${path}?namespace=${encodeURIComponent(namespace)}`, { signal: controller.signal }).then((data) => { if (!controller.signal.aborted) setBuild(data); }).catch((cause) => { if (!controller.signal.aborted) setError(cause.message); });
    return () => controller.abort();
  }, [namespace, view.recordId, view.buildType, request]);
  return <>
    <div className="history-detail-toolbar"><Button variant="link" component="a" className="back" href={viewHref({ kind: 'build-history', filterNamespace: namespace, historySearch: view.historySearch })}>← BuildHistory</Button><TimezoneSwitch value={displayTimezone} onChange={onTimezoneChange} /></div>
    {error && <Alert variant="danger" title={error} className="notice" />}
    {!error && !build && <div className="loading"><Spinner aria-label="Loading build" /></div>}
    {build && <BuildRecord build={build} displayTimezone={displayTimezone} />}
  </>;
}

export default function BuildHistory({ namespace, view, request, isArtMember = false }) {
  const [now, setNow] = useState(Date.now);
  useEffect(() => {
    const timer = window.setInterval(() => setNow(Date.now()), 60000);
    return () => window.clearInterval(timer);
  }, []);
  const [displayTimezone, setDisplayTimezone] = useState(() => {
    try { return window.localStorage.getItem('art-build-history-timezone') === 'UTC' ? 'UTC' : 'local'; } catch { return 'local'; }
  });
  useEffect(() => {
    try { window.localStorage.setItem('art-build-history-timezone', displayTimezone); } catch { /* Browser storage may be unavailable. */ }
  }, [displayTimezone]);
  const [form, setForm] = useState(() => defaults(view.historySearch, isArtMember));
  const [groups, setGroups] = useState([]);
  const [groupsLoading, setGroupsLoading] = useState(false);
  const [result, setResult] = useState(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');
  const [groupError, setGroupError] = useState('');
  const [localFilter, setLocalFilter] = useState(null);
  const [sort, setSort] = useState({ key: 'start_time', descending: true });
  const [visible, setVisible] = useState(() => columns.map(([key]) => key));
  const [page, setPage] = useState(0);
  const refresh = useRef(0);
  const [revision, setRevision] = useState(0);
  useEffect(() => {
    const controller = new AbortController();
    setGroupError(''); setGroupsLoading(true);
    request(`/api/build-history/groups${namespace ? `?namespace=${encodeURIComponent(namespace)}` : ''}`, { signal: controller.signal })
      .then((data) => { if (controller.signal.aborted) return; setGroups(data.groups); setForm((current) => ({ ...current, group: data.groups.includes(current.group) ? current.group : data.groups[0] || '' })); }).catch((cause) => { if (!controller.signal.aborted) setGroupError(cause.message); })
      .finally(() => { if (!controller.signal.aborted) setGroupsLoading(false); });
    return () => controller.abort();
  }, [namespace, request]);
  useEffect(() => {
    if (!view.historySearch) {
      setLoading(false); setError(''); setResult(null); setLocalFilter(null); setPage(0);
      return;
    }
    if (view.recordId || groupsLoading || !groups.length) return;
    const controller = new AbortController();
    setLoading(true); setError(''); setLocalFilter(null); setPage(0); setResult(null);
    const nextForm = searchForm(view.historySearch, groups, isArtMember);
    if (!groups.includes(nextForm.group)) {
      setLoading(false); setError('Build group is not configured for this tenant');
      return () => controller.abort();
    }
    setForm(nextForm);
    const params = formParams(nextForm, isArtMember);
    params.delete('period');
    params.set('namespace', namespace);
    request(`/api/build-history?${params}`, { signal: controller.signal })
      .then((data) => { if (!controller.signal.aborted) setResult(data); }).catch((cause) => { if (!controller.signal.aborted) setError(cause.message); })
      .finally(() => { if (!controller.signal.aborted) setLoading(false); });
    return () => controller.abort();
  }, [namespace, view.historySearch, view.recordId, request, revision, groups, groupsLoading, isArtMember]);
  const rows = useMemo(() => {
    const items = (result?.items || []).filter((build) => !localFilter || matchesBuild(build, localFilter));
    const value = (build) => sort.key === 'start_time' ? build.end_time || build.start_time || '' : String(build[sort.key] ?? '');
    return items.sort((left, right) => value(left).localeCompare(value(right), undefined, { numeric: true }) * (sort.descending ? -1 : 1));
  }, [result, localFilter, sort]);
  const update = (key, value) => setForm((current) => ({ ...current, [key]: value }));
  const toggleType = (value) => update('build_type', form.build_type.includes(value) ? form.build_type.filter((item) => item !== value) : [...form.build_type, value]);
  const toggleOutcome = (value) => update('outcome', form.outcome.includes(value) ? form.outcome.filter((item) => item !== value) : [...form.outcome, value]);
  const timeRange = (period) => {
    setForm((current) => fetchForm({ ...current, period }));
  };
  const submit = (event) => {
    event.preventDefault();
    const nextForm = fetchForm(form);
    setForm(nextForm);
    const historySearch = formParams(nextForm, isArtMember).toString();
    if (view.historySearch === historySearch) { refresh.current += 1; setRevision(refresh.current); }
    else window.location.hash = viewHref({ kind: 'build-history', filterNamespace: namespace, historySearch });
  };
  if (view.recordId) return <BuildDetail namespace={namespace} view={view} request={request} displayTimezone={displayTimezone} onTimezoneChange={setDisplayTimezone} />;
  return <>
    <div className="page-heading"><div><div className="eyebrow">{namespace || 'All accessible tenants'}</div><Title headingLevel="h1" size="2xl">BuildHistory</Title><p>Search builds, trace sources, and inspect pipeline results {namespace ? 'for this product' : 'across your accessible tenants'}.</p></div><span className="count">{rows.length} results{localFilter && ` / ${result?.items.length || 0} fetched`}</span></div>
    <p className="history-availability" role="note">For builds before Dec 7, 2026, use <ExternalLink href="https://art-build-history-art-build-history.apps.artc2023.pc3z.p1.openshiftapps.com/">ART Build History</ExternalLink>.</p>
    {groupError && <Alert variant="danger" title={groupError} className="notice" />}
    {error && <Alert variant="danger" title={error} className="notice" />}
    <div className="history-workspace">
      <HistoryFilters isArtMember={isArtMember} onToggleType={toggleType} form={form} groups={groups} groupsLoading={groupsLoading} loading={loading} hasResults={Boolean(result)}
        onUpdate={update} onAssemblyChoice={(choice) => setForm((current) => ({ ...current, assemblyChoice: choice, assembly: choice === 'other' ? '' : choice }))} onToggleOutcome={toggleOutcome} onTimeRange={timeRange} onSubmit={submit}
        onFilter={() => { setLocalFilter(formParams(form, isArtMember)); setPage(0); }}
        onReset={() => { setForm((current) => ({ ...defaults('', isArtMember), group: current.group })); setLocalFilter(null); setPage(0); }} />
      <section className="history-results" aria-label="Build results" aria-busy={loading}>
        <div className="toolbar"><span className="count" role="status">{loading ? 'Fetching build records…' : result ? `${rows.length} matching builds` : 'Choose filters, then fetch builds'}</span><div className="history-actions">
          {localFilter && <Button variant="link" onClick={() => { setLocalFilter(null); setPage(0); }}>Clear view filter</Button>}
          <Button variant="secondary" className="history-download" isDisabled={!result || loading} onClick={() => downloadJson(rows, `${namespace || 'accessible-tenants'}-build-history.json`)}>Download results</Button>
          <details className="history-columns"><summary>Columns</summary><div>{columns.map(([key, label]) => <label className="history-check" key={key}><input type="checkbox" checked={visible.includes(key)} onChange={() => setVisible((current) => current.includes(key) ? current.filter((item) => item !== key) : [...current, key])} />{label}</label>)}</div></details>
        </div></div>
        {result?.truncated && <Alert variant="warning" isInline className="notice" title={`Showing the newest ${result.limit} builds. Narrow your filters to see more specific results.`} />}
        {localFilter && <Alert variant="info" isInline className="notice" title="Filtering fetched results only. Fetch builds to search outside this snapshot." />}
        {loading ? <div className="loading"><Spinner aria-label="Fetching build records" /></div> : !result ? <div className="empty"><h2>Explore your build history</h2><p>{groupsLoading ? 'Loading product groups…' : groupError ? 'Enabled groups could not be loaded. Reload to retry.' : !groups.length ? 'No build groups are configured for this tenant.' : 'Choose filters and select Fetch builds to search this product’s build history.'}</p></div> : !rows.length ? <div className="empty">No matching builds. Adjust your filters or date range.</div> : <>
          <div className="table-wrap history-table-scroll" role="region" aria-label="Scrollable build history" tabIndex={0}><table className="data-table history-table"><thead><tr>{columns.filter(([key]) => visible.includes(key)).map(([key, label]) => <th key={key} title={key === 'start_time' ? displayTimezone === 'UTC' ? 'Times are shown in UTC.' : "Times are shown in your browser's local timezone." : undefined} aria-sort={sort.key === key ? sort.descending ? 'descending' : 'ascending' : undefined}>{['stages', 'links'].includes(key) ? label : <div className={key === 'start_time' ? 'history-time-header' : undefined}><button onClick={() => { setSort({ key, descending: sort.key === key ? !sort.descending : false }); setPage(0); }}>{label}{sort.key === key && (sort.descending ? ' ↓' : ' ↑')}</button>{key === 'start_time' && <TimezoneSwitch value={displayTimezone} onChange={setDisplayTimezone} />}</div>}</th>)}</tr></thead><tbody>{rows.slice(page * 50, (page + 1) * 50).map((build) => {
            const detailView = { kind: 'build-history', filterNamespace: namespace, historySearch: view.historySearch, recordId: build.record_id, buildType: build.type };
            const href = viewHref(detailView);
            const cells = {
              name: <a href={href}>{build.name}</a>, outcome: <Label color={color(build.outcome)}>{build.outcome}</Label>, type: build.type === 'fbc' ? 'FBC' : build.type,
              nvr: <a className="history-nvr" href={href}>{build.nvr}</a>, source_repo: <ExternalLink href={safeUrl(build.source_repo) && build.commitish ? `${build.source_repo.replace(/\/$/, '').replace(/\.git$/, '')}/commit/${encodeURIComponent(build.commitish)}` : build.source_repo}>{build.source_repo?.replace('https://github.com/', '').replace(/\.git$/, '') || '—'}{build.commitish && <small className="muted">{build.commitish.slice(0, 8)}</small>}</ExternalLink>,
              assembly: build.assembly, group: build.group, start_time: <BuildTime value={build.end_time || build.start_time} displayTimezone={displayTimezone} now={now} />, stages: <BuildStages build={build} />,
              links: safeUrl(build.art_job_url) ? <ExternalLink href={build.art_job_url}>Logs</ExternalLink> : '—',
            };
            return <tr key={`${build.type}/${build.record_id}`}>{columns.filter(([key]) => visible.includes(key)).map(([key]) => <td key={key}>{cells[key] || '—'}</td>)}</tr>;
          })}</tbody></table></div>
          <div className="pagination"><span>{page * 50 + 1}–{Math.min((page + 1) * 50, rows.length)} of {rows.length}</span><Button variant="secondary" isDisabled={page === 0} onClick={() => setPage(page - 1)}>Previous</Button><Button variant="secondary" isDisabled={(page + 1) * 50 >= rows.length} onClick={() => setPage(page + 1)}>Next</Button></div>
        </>}
      </section>
    </div>
  </>;
}

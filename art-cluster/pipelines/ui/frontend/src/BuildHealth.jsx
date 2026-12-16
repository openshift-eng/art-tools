import React, { useEffect, useMemo, useState } from 'react';
import { Button, Spinner } from '@patternfly/react-core';
import Alert from './CompactAlert';
import { viewHref } from './navigation';
import { series, outcomeFilters, buildTypes, readFilters, readRange, viewSearch, queryParams, duration, count, stamp, bucketRange, areaGeometry } from './buildHealthUtils';
import BuildHealthComponents from './BuildHealthComponents';
import TimeDisplay, { TimezoneLabel, useTimePreferences } from './TimeDisplay';
import { timezoneOptions } from './timeUtils';
import './buildHealth.css';

const pretty = (value) => series.find(([key]) => key === value)?.[1] || value;
const outcomeKey = (value = '') => ({ Success: 'success', Pending: 'pending', BuildError: 'build_error', PostBuildError: 'post_build_error', ItsError: 'its_error', ReleaseError: 'release_error', Cancelled: 'cancelled', Canceled: 'cancelled', canceled: 'cancelled', failure: 'build_error' }[value] || value);

export function Summary({ summary }) {
  return <div className="bh-summary" aria-label="Build statistics"><span><b>{count(summary.total)}</b> builds</span><span><b className="bh-good">{summary.successRate == null ? '—' : `${summary.successRate.toFixed(1)}%`}</b> success</span><span><b className="bh-bad">{count(summary.counts.Failure)}</b> failed</span><span><b>{count(summary.counts.Pending)}</b> pending</span><span><b>{duration(summary.medianSeconds)}</b> median</span><span className="bh-summary-note">Latest outcome per build attempt</span></div>;
}

export function OutcomeChart({ data, activeOutcome = '', onOutcome = () => {}, onBucket = () => {}, selection }) {
  const { displayTimezone } = useTimePreferences();
  const [hovered, setHovered] = useState(null);
  const keys = series.filter(([key]) => (data.summary.detailCounts?.[key] || 0) > 0).map(([key]) => key);
  const chart = areaGeometry(data.timeline, keys);
  const active = hovered == null ? null : data.timeline[hovered];
  const tickEvery = Math.max(1, Math.ceil(data.timeline.length / 8));
  const label = (row) => data.granularity === 'hour' ? new Date(row.time).toLocaleString('en-US', { hour: '2-digit', minute: '2-digit', hourCycle: 'h23', ...timezoneOptions(displayTimezone) }) : new Date(row.time).toLocaleDateString('en-US', { month: 'short', day: 'numeric', timeZone: 'UTC' });
  return <section className="bh-chart-section" aria-label="Build outcomes over time"><div className="bh-chart-title"><h2>Builds over time</h2><span>{data.granularity === 'hour' ? <>Hourly · <TimezoneLabel /></> : 'Daily · UTC day buckets'} · builds started</span></div>
    <div className="bh-legend" aria-label="Filter by outcome"><button type="button" className={!activeOutcome ? 'active' : ''} onClick={() => onOutcome('')}>All outcomes</button>{series.filter(([key]) => !['timeout', 'unknown'].includes(key) || data.summary.detailCounts?.[key] || activeOutcome === key).map(([key, name]) => <button key={key} type="button" aria-pressed={activeOutcome === key} className={activeOutcome === key ? 'active' : ''} onClick={() => onOutcome(activeOutcome === key ? '' : key)}><i className={`bh-dot bh-${key}`} />{name}<span>{count(data.summary.detailCounts?.[key])}</span></button>)}</div>
    <div className="bh-plot" onMouseLeave={() => setHovered(null)}>
      <svg viewBox="0 0 1200 245" role="group" aria-label={`${data.granularity === 'hour' ? 'Hourly' : 'Daily'} build outcomes. Select a time interval to drill down.`}>
        <g transform="translate(58,12)">{[0, .25, .5, .75, 1].map((fraction) => <g key={fraction}><line x1="0" x2={chart.width} y1={chart.height * fraction} y2={chart.height * fraction} className="bh-grid" /><text x="-12" y={chart.height * fraction + 4} textAnchor="end">{count(Math.round(chart.ceiling * (1 - fraction)))}</text></g>)}
          {chart.areas.map((area) => <path key={area.key} d={area.path} className={`bh-area bh-${area.key}`} />)}
          {data.timeline.map((row, index) => (index % tickEvery === 0 || index === data.timeline.length - 1) && <text key={row.time} x={chart.x[index]} y={chart.height + 26} textAnchor={index === 0 ? 'start' : index === data.timeline.length - 1 ? 'end' : 'middle'}>{label(row)}</text>)}
          {data.timeline.map((row, index) => {
            const left = index === 0 ? 0 : (chart.x[index - 1] + chart.x[index]) / 2;
            const right = index === data.timeline.length - 1 ? chart.width : (chart.x[index] + chart.x[index + 1]) / 2;
            return <rect key={row.time} x={left} y="0" width={Math.max(2, right - left)} height={chart.height} className={`bh-hit ${selection && Date.parse(selection.after) === Date.parse(row.time) ? 'is-selected' : ''}`} role="button" tabIndex="0" aria-label={`${stamp(row.time, timezoneOptions(displayTimezone))}, ${row.total} builds. Drill into ${data.granularity === 'day' ? 'hours' : 'builds'}.`} onMouseEnter={() => setHovered(index)} onFocus={() => setHovered(index)} onBlur={() => setHovered(null)} onClick={() => onBucket(row)} onKeyDown={(event) => { if (['Enter', ' '].includes(event.key)) { event.preventDefault(); onBucket(row); } }} />;
          })}
          {active && <line x1={chart.x[hovered]} x2={chart.x[hovered]} y1="0" y2={chart.height} className="bh-guide" />}
        </g>
      </svg>
      {active && <div role="tooltip" className="bh-tooltip" style={{ left: `${Math.min(78, Math.max(2, (chart.x[hovered] + 58) / 12))}%` }}><strong><TimeDisplay value={data.granularity === 'day' ? bucketRange(active, data).after : active.time} />{data.granularity === 'day' && <> – <TimeDisplay value={bucketRange(active, data).before} /> <small>End exclusive</small></>}</strong><span>{count(active.total)} builds</span>{series.filter(([key]) => active.detailCounts?.[key]).map(([key, name]) => <span key={key}><i className={`bh-dot bh-${key}`} />{name}<b>{count(active.detailCounts[key])}</b></span>)}<small>Select to inspect {data.granularity === 'day' ? 'hours' : 'builds'}</small></div>}
    </div>
  </section>;
}

export function BuildTable({ data, namespace, label, loading, error, onPage, outcome = '', onOutcome = () => {} }) {
  return <section className="bh-build-list" aria-label="Matching builds"><div className="bh-list-heading"><h2>Matching builds</h2><span>{label} · <TimezoneLabel /></span><small>{data ? `${count(data.summary.total)} builds` : ''}</small><label className="bh-table-outcome">Outcome<select value={outcome} onChange={(event) => onOutcome(event.target.value)}><option value="">All outcomes</option>{outcomeFilters.map(([key, name]) => <option key={key} value={key}>{name}</option>)}</select></label></div>
    {error ? <Alert variant="danger" title={error} /> : loading || !data ? <div className="bh-table-loading"><Spinner aria-label="Loading matching builds" /></div> : !data.builds?.length ? <div className="bh-table-empty">No builds match this interval.</div> : <><div className="bh-table-scroll"><table className="data-table"><thead><tr><th>Started · <TimezoneLabel /></th><th>Component / group</th><th>Type</th><th>Outcome</th><th>Duration</th><th /></tr></thead><tbody>{data.builds.map((build) => {
      const href = viewHref({ kind: 'build-history', filterNamespace: namespace, recordId: build.record_id, buildType: build.type });
      const key = outcomeKey(build.outcome);
      return <tr key={`${build.type}/${build.record_id}`}><td><TimeDisplay value={build.start_time} /></td><td><a href={href}>{build.name}</a><small>{build.group}{build.nvr && ` · ${build.nvr}`}</small></td><td>{build.type === 'fbc' ? 'FBC' : build.type}</td><td><span className={`bh-build-status bh-${key}`}><i />{pretty(key)}</span></td><td>{duration(build.end_time && build.start_time ? Math.max(0, (new Date(build.end_time) - new Date(build.start_time)) / 1000) : null)}</td><td><a href={href}>View build ↗</a></td></tr>;
    })}</tbody></table></div><div className="bh-pagination"><span>{data.page * data.pageSize + 1}–{Math.min((data.page + 1) * data.pageSize, data.summary.total)} of {count(data.summary.total)}</span><button type="button" disabled={!data.page} onClick={() => onPage(data.page - 1)}>Previous</button><button type="button" disabled={!data.hasMore} onClick={() => onPage(data.page + 1)}>Next</button></div></>}
  </section>;
}

export default function BuildHealth(props) {
  const [navigation, setNavigation] = useState({ view: props.view, version: 0 });
  // Reset transient state for each incoming navigation, including a bare page link.
  if (navigation.view !== props.view) setNavigation({ view: props.view, version: navigation.version + 1 });
  return <BuildHealthPage key={navigation.version} {...props} />;
}

function BuildHealthPage({ namespace, request, view = {}, embedded = false, onSearchChange }) {
  const { displayTimezone } = useTimePreferences();
  const saved = new URLSearchParams(view.healthSearch || '');
  const [activeTab, setActiveTab] = useState(() => saved.get('tab') === 'components' ? 'components' : 'overview');
  const [filters, setFilters] = useState(() => readFilters(view.healthSearch));
  const [draft, setDraft] = useState(filters);
  const [range, setRange] = useState(() => readRange(view.healthSearch));
  const [selection, setSelection] = useState(null);
  const [open, setOpen] = useState(false);
  const [page, setPage] = useState(0);
  const [revision, setRevision] = useState(0);
  const [data, setData] = useState(null);
  const [details, setDetails] = useState(null);
  const [loading, setLoading] = useState(false);
  const [detailLoading, setDetailLoading] = useState(false);
  const [error, setError] = useState('');
  const [detailError, setDetailError] = useState('');
  const [groups, setGroups] = useState([]);
  const params = useMemo(() => queryParams(namespace, filters, range).toString(), [namespace, filters, range]);
  const needsDetails = open && (selection !== null || page > 0);
  useEffect(() => {
    const controller = new AbortController();
    setLoading(true); setError(''); setData(null);
    request(`/api/build-health?${params}`, { signal: controller.signal }).then((result) => {
      if (!controller.signal.aborted) { setData(result); setGroups(result.availableGroups); }
    }).catch((cause) => { if (!controller.signal.aborted) setError(cause.message); }).finally(() => { if (!controller.signal.aborted) setLoading(false); });
    return () => controller.abort();
  }, [namespace, params, request, revision]);
  useEffect(() => {
    const healthSearch = viewSearch(filters, range, activeTab);
    window.history.replaceState(null, '', viewHref({ kind: 'build-health', filterNamespace: namespace, healthSearch, ...(embedded ? { healthView: 'outcomes' } : {}) }));
    onSearchChange?.(healthSearch);
  }, [namespace, filters, range, activeTab, embedded, onSearchChange]);
  useEffect(() => {
    if (!needsDetails) { setDetails(null); setDetailError(''); return undefined; }
    const controller = new AbortController();
    setDetailLoading(true); setDetailError(''); setDetails(null);
    request(`/api/build-health?${queryParams(namespace, filters, selection || range, page)}`, { signal: controller.signal }).then((result) => { if (!controller.signal.aborted) setDetails(result); }).catch((cause) => { if (!controller.signal.aborted) setDetailError(cause.message); }).finally(() => { if (!controller.signal.aborted) setDetailLoading(false); });
    return () => controller.abort();
  }, [namespace, filters, range, selection, page, needsDetails, request, revision]);
  const resetDetail = () => { setSelection(null); setPage(0); };
  const apply = (event) => { event.preventDefault(); setFilters(draft); setRange(null); resetDetail(); setOpen(false); };
  const selectBucket = (row) => {
    const next = bucketRange(row, data);
    resetDetail(); setOpen(true);
    if (data.granularity === 'day') setRange(next);
    else setSelection(next);
  };
  const label = selection ? `${stamp(selection.after, timezoneOptions(displayTimezone))}–${new Date(selection.before).toLocaleTimeString('en-US', { hour: '2-digit', minute: '2-digit', hourCycle: 'h23', ...timezoneOptions(displayTimezone) })}` : range ? `${stamp(range.after, timezoneOptions(displayTimezone))} – ${stamp(range.before, timezoneOptions(displayTimezone))}` : 'Selected period';
  const selectTab = (value) => { setActiveTab(value); resetDetail(); setOpen(false); };
  const selectOutcome = (outcome) => { setFilters((current) => ({ ...current, outcome })); setDraft((current) => ({ ...current, outcome })); setPage(0); };
  const update = (key, value) => setDraft((current) => ({ ...current, [key]: value }));
  return <div className="build-health"><div className="bh-heading">{embedded ? <h2>Build outcomes</h2> : <h1>Build Health</h1>}<div>{!namespace && <span>All accessible tenants</span>}{data?.latestBuildTime && <span>Latest build · <TimeDisplay value={data.latestBuildTime} /></span>}<button type="button" disabled={loading} onClick={() => { resetDetail(); setRevision(revision + 1); }}>Refresh</button></div></div>
    <>
      <form className="bh-filter-row" onSubmit={apply}><label>Period<select value={draft.days} onChange={(event) => update('days', event.target.value)}><option value="1">Last 24 hours</option><option value="7">Last 7 days</option><option value="30">Last 30 days</option></select></label><label>Group<select value={draft.group} onChange={(event) => update('group', event.target.value)}><option value="">All groups</option>{groups.map((group) => <option key={group}>{group}</option>)}</select></label><label>Assembly<select value={draft.assembly} onChange={(event) => update('assembly', event.target.value)}><option value="">All assemblies</option><option value="stream">stream</option><option value="test">test</option></select></label><label className="bh-name-filter">Component<input placeholder="All components" value={draft.name} onChange={(event) => update('name', event.target.value)} /></label><fieldset className="bh-type-filter"><legend>Build type <span>{!draft.build_type.length && '· All'}</span></legend><div>{buildTypes.map(([value, name]) => <label key={value} className={draft.build_type.includes(value) ? 'is-selected' : ''}><input type="checkbox" checked={draft.build_type.includes(value)} onChange={() => update('build_type', draft.build_type.includes(value) ? draft.build_type.filter((type) => type !== value) : [...draft.build_type, value])} />{name}</label>)}</div></fieldset><label>Outcome<select value={draft.outcome} onChange={(event) => update('outcome', event.target.value)}><option value="">All outcomes</option>{outcomeFilters.map(([key, name]) => <option key={key} value={key}>{name}</option>)}</select></label><button type="submit" disabled={loading}>Apply</button></form>
      {error && <Alert variant="danger" title={error} className="notice" actionLinks={<Button variant="link" onClick={() => setRevision(revision + 1)}>Retry</Button>} />}
      {loading ? <div className="loading"><Spinner aria-label="Loading build statistics" /></div> : data && <><Summary summary={data.summary} /><div className="bh-view-tabs" role="tablist" aria-label="Build Health views">{[['overview', 'Overview'], ['components', 'Components']].map(([key, name]) => <button key={key} id={`build-health-${key}-tab`} type="button" role="tab" aria-selected={activeTab === key} aria-controls={`build-health-${key}-panel`} onClick={() => selectTab(key)}>{name}{key === 'components' && <span>{count(data.components.length)}</span>}</button>)}</div>
      {activeTab === 'overview' ? <div id="build-health-overview-panel" role="tabpanel" aria-labelledby="build-health-overview-tab"><div className="bh-chart-panel"><div className="bh-drill-bar"><div className="bh-breadcrumb"><button type="button" onClick={() => { setRange(null); resetDetail(); setOpen(false); }}>Last {filters.days === '1' ? '24 hours' : `${filters.days} days`}</button>{range && <><span>/</span><button type="button" onClick={resetDetail}>{stamp(range.after, { hour: undefined, minute: undefined, ...timezoneOptions(displayTimezone) })}</button></>}{selection && <><span>/</span><span>{new Date(selection.after).toLocaleTimeString('en-US', { hour: '2-digit', minute: '2-digit', hourCycle: 'h23', ...timezoneOptions(displayTimezone) })} <TimezoneLabel /></span></>}</div><div className="bh-granularity" role="group" aria-label="Chart interval">{['day', 'hour'].map((value) => <button key={value} type="button" aria-pressed={data.granularity === value} onClick={() => { setFilters((current) => ({ ...current, bucket: value })); setDraft((current) => ({ ...current, bucket: value })); setRange(null); resetDetail(); }}>{value === 'day' ? 'Daily' : 'Hourly'}</button>)}</div></div><OutcomeChart data={data} selection={selection} activeOutcome={filters.outcome} onOutcome={selectOutcome} onBucket={selectBucket} /><div className="bh-chart-footer"><span>{data.granularity === 'day' ? 'Select a day to inspect hourly outcomes.' : 'Select an hour to see its builds.'}</span><div className="bh-chart-actions"><button type="button" onClick={() => selectTab('components')}>Explore components →</button><button type="button" onClick={() => setOpen(!open)}>{open ? 'Hide builds' : 'Show latest builds'}</button></div></div></div>
      {open && <BuildTable data={needsDetails ? details : data} namespace={namespace} label={label} loading={needsDetails && detailLoading} error={detailError} onPage={setPage} outcome={filters.outcome} onOutcome={selectOutcome} />}</div> : <div id="build-health-components-panel" role="tabpanel" aria-labelledby="build-health-components-tab"><BuildHealthComponents data={data} namespace={namespace} request={request} filters={filters} range={range} revision={revision} /></div>}
      <p className="bh-method">Firestore · Results may be cached for up to 60 seconds. Available since Dec 7, 2026. Success rate excludes pending, cancelled, and unknown outcomes. Daily/hourly bucket boundaries use UTC; timestamp labels follow Time display in Preferences.</p></>}
    </>
  </div>;
}

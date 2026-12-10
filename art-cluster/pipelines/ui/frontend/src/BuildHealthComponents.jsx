import React, { useEffect, useMemo, useState } from 'react';
import { Alert, Spinner } from '@patternfly/react-core';
import { viewHref } from './navigation';
import { count, duration, queryParams, series } from './buildHealthUtils';
import TimeDisplay, { TimezoneLabel } from './TimeDisplay';

const percent = (value) => value == null ? '—' : `${value.toFixed(1)}%`;
const keyOf = (row) => `${row.group}/${row.type}/${row.name}`;
const outcomeKey = (value) => ({ Success: 'success', Pending: 'pending', BuildError: 'build_error', PostBuildError: 'post_build_error', ItsError: 'its_error', ReleaseError: 'release_error', Cancelled: 'cancelled', Canceled: 'cancelled', canceled: 'cancelled', failure: 'build_error' }[value] || value);

export default function BuildHealthComponents({ data, namespace, request, filters, range, revision }) {
  const [selectedKey, setSelectedKey] = useState('');
  const [query, setQuery] = useState('');
  const [failedOnly, setFailedOnly] = useState(false);
  const [page, setPage] = useState(0);
  const [detail, setDetail] = useState(null);
  const [error, setError] = useState('');
  const [retry, setRetry] = useState(0);
  const [loading, setLoading] = useState(false);
  const rows = useMemo(() => [...data.components]
    .filter((row) => (!failedOnly || row.counts.Failure) && `${row.name} ${row.group}`.toLowerCase().includes(query.toLowerCase()))
    .sort((a, b) => b.counts.Failure - a.counts.Failure || b.total - a.total || a.name.localeCompare(b.name)), [data.components, query, failedOnly]);
  const selected = rows.find((row) => keyOf(row) === selectedKey) || rows[0];
  const maximum = Math.max(1, ...rows.map((row) => row.counts.Failure));
  const params = useMemo(() => selected ? queryParams(namespace, {
    ...filters, name: '', component: selected.name, group: selected.group, build_type: [selected.type],
  }, { after: range?.after || data.after, before: range?.before || data.before, bucket: 'hour' }, page).toString() : '', [namespace, filters, selected, range, data.after, data.before, page]);
  useEffect(() => {
    if (!params) { setDetail(null); setError(''); setLoading(false); return undefined; }
    const controller = new AbortController();
    setDetail(null); setError(''); setLoading(true);
    request(`/api/build-health?${params}`, { signal: controller.signal })
      .then((result) => { if (!controller.signal.aborted) setDetail(result); })
      .catch((cause) => { if (!controller.signal.aborted) setError(cause.message); })
      .finally(() => { if (!controller.signal.aborted) setLoading(false); });
    return () => controller.abort();
  }, [params, request, revision, retry]);
  const resetPage = () => setPage(0);
  return <section className="bh-component-explorer" aria-label="Component health explorer">
    <div className="bh-component-list"><div className="bh-component-toolbar"><div><h2>Components</h2><span>{count(rows.length)} · most failures first</span></div><div><input aria-label="Find a component" placeholder="Find a component…" value={query} onChange={(event) => { setQuery(event.target.value); resetPage(); }} /><label><input type="checkbox" checked={failedOnly} onChange={(event) => { setFailedOnly(event.target.checked); resetPage(); }} />Failures only</label></div></div>
      <div className="bh-component-row bh-component-columns"><span>Component</span><span>Failed attempts</span><span>Success</span><span>Median</span></div>
      <div className="bh-component-rows">{rows.map((row) => <button type="button" key={keyOf(row)} className={`bh-component-row ${selected && keyOf(selected) === keyOf(row) ? 'is-selected' : ''}`} aria-pressed={selected && keyOf(selected) === keyOf(row)} aria-label={`Inspect ${row.name} ${row.group} ${row.type}`} onClick={() => { setSelectedKey(keyOf(row)); resetPage(); }}>
        <span><b>{row.name}</b><small>{row.group} · {row.type === 'fbc' ? 'FBC' : row.type} · {count(row.total)} builds</small></span><span className="bh-component-failures"><i><span style={{ width: `${100 * row.counts.Failure / maximum}%` }} /></i><b>{count(row.counts.Failure)}</b></span><span>{percent(row.successRate)}</span><span>{duration(row.medianSeconds)}</span>
      </button>)}{!rows.length && <div className="bh-component-empty">No matching components.</div>}</div>
    </div>
    <aside className="bh-component-detail" aria-label="Selected component">{selected ? <><div className="bh-component-eyebrow">Selected component</div><h2>{selected.name}</h2><p>{selected.group} / {selected.type === 'fbc' ? 'FBC' : selected.type}</p><div className="bh-component-numbers"><div><b className="bh-component-bad">{count(selected.counts.Failure)}</b><span>failed</span></div><div><b>{percent(selected.successRate)}</b><span>success</span></div><div><b>{duration(selected.p95Seconds)}</b><span>P95 duration</span></div></div>
      <div className="bh-component-outcomes" role="img" aria-label={Object.entries(selected.counts).map(([key, value]) => `${value} ${key}`).join(', ')}>{Object.entries(selected.counts).filter(([, value]) => value > 0).map(([key, value]) => <i key={key} className={`bh-component-${key.toLowerCase()}`} style={{ width: `${100 * value / selected.total}%` }} />)}</div>
      <div className="bh-component-attempts-title"><h3>Build attempts</h3><span><TimezoneLabel /></span></div>
      {error ? <div><Alert isInline variant="danger" title={error} /><button type="button" className="bh-component-link" onClick={() => setRetry(retry + 1)}>Retry</button></div> : loading || !detail ? <div className="bh-component-loading"><Spinner aria-label="Loading component builds" /></div> : <><div className="bh-component-attempts" key={`${keyOf(selected)}/${page}`}>
        {detail.builds.map((build) => { const key = outcomeKey(build.outcome); return <a key={`${build.type}/${build.record_id}`} href={viewHref({ kind: 'build-history', filterNamespace: namespace, recordId: build.record_id, buildType: build.type })} className="bh-component-attempt" title={build.nvr || build.name}><TimeDisplay value={build.start_time} /><span className={`bh-build-status bh-${key}`}><i />{series.find(([value]) => value === key)?.[1] || build.outcome}</span><span aria-hidden="true">›</span></a>; })}
        {!detail.builds.length && <p>No builds match this component.</p>}
      </div><div className="bh-component-pagination"><span>{detail.builds.length ? `${page * detail.pageSize + 1}–${Math.min((page + 1) * detail.pageSize, detail.summary.total)} of ${count(detail.summary.total)}` : '0 builds'}</span><button type="button" disabled={!page} onClick={() => setPage(page - 1)}>Previous</button><button type="button" disabled={!detail.hasMore} onClick={() => setPage(page + 1)}>Next</button></div></>}
    </> : <div className="bh-component-empty">Select a component to inspect its builds.</div>}</aside>
  </section>;
}

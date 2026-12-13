import React from 'react';
import TimeDisplay from './TimeDisplay';
import Alert from './CompactAlert';
import useKonfluxActivity from './useKonfluxActivity';
import { age } from './KonfluxActivity';
import './sharedClusterLoad.css';

const count = (value) => value == null ? '—' : value.toLocaleString();

export function SharedClusterSummary({ data, loading = false, error = '' }) {
  const summary = data?.coverage.available > 0 ? data.summary : null;
  const running = summary?.counts.Running;
  const limit = data?.capacity?.available ? data.capacity.minimum : null;
  const ratio = <>{count(running)} <span className="scl-denominator">/ {count(limit)}</span></>;
  return <section className="shared-cluster-load" aria-label="Shared cluster load">
    {error && <Alert variant="danger" title={error}>{data && 'Showing the previous shared snapshot. '}Retrying automatically.</Alert>}
    {data && !data.coverage.complete && <Alert variant="warning" title={`Partial shared coverage · Builds: ${data.coverage.available} / ${data.coverage.configured} tenants`}>Unavailable reads are not counted as zero.</Alert>}
    <details className="scl-disclosure">
      <summary className="scl-heading">
        <div className="scl-label"><h2>Shared cluster load</h2><p>Across all tracked ART tenants · Includes your builds</p></div>
        <div className="scl-total"><strong>{ratio}</strong><span>builds running</span></div>
        <span className="scl-chevron" aria-hidden="true">⌄</span>
      </summary>
      <div className="scl-body">
        <div className="scl-metrics" aria-label="Shared cluster build counts">{[['Running', running], ['Pending', summary?.counts.Pending], ['Active builds', summary?.active]].map(([label, value]) => <div key={label}><span>{label}</span><strong>{label === 'Running' ? ratio : count(value)}</strong>{label === 'Active builds' && summary?.counts.Cancelling > 0 && <small>{count(summary.counts.Cancelling)} cancelling included</small>}</div>)}<div><span>Oldest pending</span><strong>{age(summary?.oldestPendingSeconds)}</strong></div></div>
        {limit > 0 && running != null && <><progress className="scl-progress" max={limit} value={running} aria-label="Shared build capacity" /><div className="scl-context"><span>{Math.round(running / limit * 100)}% of shared build capacity</span><span>Capacity: lowest limit across 4 architectures</span></div></>}
        {data && limit == null && <p className="scl-source">Configured capacity is unavailable. Build counts are still live.</p>}
        <div className="scl-context"><span>{data ? <>Updated <TimeDisplay value={data.fetchedAt} /></> : loading ? 'Reading cluster load…' : 'No shared snapshot available'}</span><span>Shared cluster capacity · Other teams may also use these workers</span></div>
        <p className="scl-source">Source: Konflux cluster API · Shared totals only; build details stay within your tenant access.{data?.capacity?.sourceUrl && <> · <a href={data.capacity.sourceUrl} target="_blank" rel="noopener noreferrer">Capacity configuration</a></>}</p>
      </div>
    </details>
  </section>;
}

export default function SharedClusterLoad({ request, accessNamespace }) {
  const state = useKonfluxActivity(request, Boolean(accessNamespace), { namespace: accessNamespace, sharedLoad: true });
  return <SharedClusterSummary {...state} />;
}

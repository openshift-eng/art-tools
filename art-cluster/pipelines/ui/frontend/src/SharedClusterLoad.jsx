import React from 'react';
import TimeDisplay from './TimeDisplay';
import WorkerUsage from './WorkerUsage';
import useKonfluxActivity from './useKonfluxActivity';
import { age } from './KonfluxActivity';
import './sharedClusterLoad.css';

const count = (value) => value == null ? '—' : value.toLocaleString();

export function SharedClusterSummary({ data, loading = false, error = '' }) {
  const summary = data?.coverage.available > 0 ? data.summary : null;
  return <section className="shared-cluster-load" aria-label="Shared cluster load">
    <div className="scl-heading"><div><h2>Shared cluster load</h2><p>Across all tracked ART tenants · Includes your builds</p></div><span>{data ? <>Updated <TimeDisplay value={data.fetchedAt} /></> : loading ? 'Reading cluster load…' : 'No shared snapshot available'}</span></div>
    {error && <div className="ka-error" role="alert">{error}{data && ' · Showing the previous shared snapshot.'} Retrying automatically.</div>}
    {data && (!data.coverage.complete || !data.workerUsage.coverage.complete) && <p className="ka-warning" role="status">Partial shared coverage · Builds: {data.coverage.available} / {data.coverage.configured} tenants · Workers: {data.workerUsage.coverage.available} / {data.workerUsage.coverage.configured} tenants. Unavailable reads are not counted as zero.</p>}
    <div className="scl-metrics" aria-label="Shared cluster build counts">{[['Running', summary?.counts.Running], ['Pending', summary?.counts.Pending], ['Active builds', summary?.active]].map(([label, value]) => <div key={label}><span>{label}</span><strong>{count(value)}</strong>{label === 'Active builds' && summary?.counts.Cancelling > 0 && <small>{count(summary.counts.Cancelling)} cancelling included</small>}</div>)}<div><span>Oldest pending</span><strong>{age(summary?.oldestPendingSeconds)}</strong></div></div>
    <WorkerUsage usage={data?.workerUsage} capacity={data?.capacity} loading={loading} />
    <p className="scl-source">Source: Konflux cluster API · Shared totals only; build details stay within your tenant access.</p>
  </section>;
}

export default function SharedClusterLoad({ request, accessNamespace }) {
  const state = useKonfluxActivity(request, Boolean(accessNamespace), { namespace: accessNamespace, sharedLoad: true });
  return <SharedClusterSummary {...state} />;
}

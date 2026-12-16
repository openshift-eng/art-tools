import React from 'react';
import TimeDisplay from './TimeDisplay';
import Alert from './CompactAlert';
import useKonfluxActivity from './useKonfluxActivity';
import { age } from './KonfluxActivity';
import './sharedClusterLoad.css';

const count = (value) => value == null ? '—' : value.toLocaleString();

export function SharedClusterSummary({ data, loading = false, error = '' }) {
  const summary = data?.coverage.available > 0 ? data.summary : null;
  const limit = data?.capacity?.available ? data.capacity.ibmMinimum : null;
  const usage = data?.workerUsage;
  const ibmPools = usage?.byPlatform.filter((row) => ['ppc64le', 's390x'].includes(row.architecture) && !row.local) || [];
  const unreported = summary?.byBuildType?.unreported;
  return <section className="shared-cluster-load" aria-label="Shared cluster load">
    {error && <Alert variant="danger" title={error}>{data && 'Showing the previous shared snapshot. '}Retrying automatically.</Alert>}
    {data && !data.coverage.complete && <Alert variant="warning" title={`Partial shared coverage · Builds: ${data.coverage.available} / ${data.coverage.configured} tenants`}>Unavailable reads are not counted as zero.</Alert>}
    <details className="scl-disclosure">
      <summary className="scl-heading">
        <div className="scl-label"><h2>Shared cluster load</h2><p>Across all tracked ART tenants · Includes your builds</p></div>
        <div className="scl-total"><strong>{count(summary?.counts.Running)}</strong><span>builds running</span></div>
        <span className="scl-chevron" aria-hidden="true">⌄</span>
      </summary>
      <div className="scl-body">
        <div className="scl-metrics" aria-label="Shared cluster build counts">{[['Active builds', summary?.active], ['Pending', summary?.counts.Pending], ['Oldest pending', age(summary?.oldestPendingSeconds)]].map(([label, value]) => <div key={label}><span>{label}</span><strong>{typeof value === 'string' ? value : count(value)}</strong>{label === 'Active builds' && summary?.counts.Cancelling > 0 && <small>{count(summary.counts.Cancelling)} cancelling included</small>}</div>)}</div>
        <div className="scl-build-types">
          {[['multiArch', 'Multi-arch builds', 'Two or more target architectures', 'IBM targets share the ppc64le and s390x pools.'], ['singleArch', 'Single-arch builds', 'One target architecture', 'Capacity depends on the target architecture.']].map(([key, label, description, context]) => <section key={key} aria-label={label}>
            <h3>{label}</h3><p>{description}</p>
            <div className="scl-build-counts">{['Running', 'Pending'].map((state) => <div key={state}><strong>{count(summary?.byBuildType?.[key]?.[state])}</strong><span>{state}</span></div>)}</div>
            <p>{context}</p>
          </section>)}
        </div>
        {unreported && Object.values(unreported).some((value) => value > 0) && <p className="scl-source">Targets not reported: {count(unreported.Running)} running · {count(unreported.Pending)} pending{unreported.Cancelling > 0 && ` · ${count(unreported.Cancelling)} cancelling`}. Included in shared totals.</p>}
        {summary && !summary.byBuildType && <p className="scl-source">Build architecture breakdown is unavailable.</p>}
        <div className="scl-capacity"><strong>{count(limit)}</strong><div><h3>IBM capacity reference · worker slots</h3><p>Lowest configured limit across ppc64le and s390x.</p><p>Shared by multi-arch and single-arch builds targeting IBM.</p></div></div>
        {data && limit == null && <p className="scl-source">Configured IBM capacity is unavailable. Build counts are still live.</p>}
        <details className="scl-workers">
          <summary>IBM worker usage</summary>
          {usage && !usage.coverage.complete && <Alert variant="warning" title={`Partial worker coverage · ${usage.coverage.available} / ${usage.coverage.configured} tenants`}>Unavailable worker reads are not counted as zero.</Alert>}
          {usage?.available && ibmPools.length > 0 ? <div className="scl-worker-table"><table aria-label="IBM worker allocations"><thead><tr><th>Platform</th><th>Allocated / limit</th><th>Waiting tasks</th></tr></thead><tbody>{ibmPools.map((row) => <tr key={row.platform}><td>{row.platform}</td><td>{count(row.assigned)} / {count(row.limit)}</td><td>{count(row.waiting)}</td></tr>)}</tbody></table></div> : <p className="scl-source">{usage?.available ? 'No IBM worker allocations or waiting tasks observed.' : 'IBM worker usage is unavailable.'}</p>}
          <p className="scl-source">Allocated slots count worker tasks. Running builds count PipelineRuns.</p>
        </details>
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

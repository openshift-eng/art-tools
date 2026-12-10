import React, { useEffect, useState } from 'react';
import BuildHealth from './BuildHealth';
import { ActivitySummary, TenantBuilds } from './KonfluxActivity';
import TimeDisplay from './TimeDisplay';
import useKonfluxActivity from './useKonfluxActivity';
import WorkerUsage from './WorkerUsage';
import { canShowWorkerUsage } from './workerUsageUtils';
import { sortTenantNamespaces } from './konfluxActivityUtils';
import { isPlainClick, parseHash, viewHref } from './navigation';
import './buildHealthWorkspace.css';

const tenantName = (namespace) => ({ 'art-openshift-tenant': 'OpenShift', 'art-acm-tenant': 'ACM / MCE', 'art-quay-tenant': 'Quay', 'art-logging-tenant': 'Logging', 'art-rhosdt-tenant': 'Distributed Tracing', 'art-mta-tenant': 'MTA', 'art-mtc-tenant': 'MTC', 'art-coo-tenant': 'Cluster Observability', 'art-oap-tenant': 'OAP', 'art-oadp-tenant': 'OADP', 'art-oc-mirror-tenant': 'oc-mirror', 'art-installer-agent-tenant': 'Agent Installer', 'art-kueue-tenant': 'Kueue', 'art-osus-tenant': 'Update Service' }[namespace] || namespace);

function SourceIcon({ live }) {
  return <svg className="bhw-source-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.6" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true" focusable="false">
    {live ? <><circle cx="12" cy="12" r="2" /><path d="M16.24 7.76a6 6 0 0 1 0 8.48M7.76 16.24a6 6 0 0 1 0-8.48M19.07 4.93a10 10 0 0 1 0 14.14M4.93 19.07a10 10 0 0 1 0-14.14" /></> : <><ellipse cx="12" cy="5" rx="9" ry="3" /><path d="M3 5v14c0 1.66 4.03 3 9 3s9-1.34 9-3V5M3 12c0 1.66 4.03 3 9 3s9-1.34 9-3" /></>}
  </svg>;
}

export function TenantSidebar({ namespaces, namespace, data, live, onSelect }) {
  const rows = new Map(data?.tenants.map((tenant) => [tenant.artNamespace, tenant]));
  const ordered = live ? sortTenantNamespaces(namespaces, data?.tenants) : namespaces;
  return <aside className="bhw-sidebar" aria-label="Build Health tenants">
    <div className="bhw-sidebar-heading"><span>Tenants</span><span>{namespaces.length}</span></div>
    <p>{live ? 'Active Konflux PipelineRuns' : 'ART tenants · Firestore scope'}</p>
    <div className="bhw-tenants">{[...(namespaces.length > 1 ? [''] : []), ...ordered].map((tenant) => {
      const row = rows.get(tenant);
      const total = tenant ? row?.available ? row.active.toLocaleString() : '—' : data?.coverage.available ? `${data.summary.active.toLocaleString()}${data.coverage.complete ? '' : ' *'}` : '—';
      return <button type="button" key={tenant} aria-pressed={namespace === tenant} onClick={() => onSelect(tenant)}><span>{tenant ? tenantName(tenant) : 'All tenants'}</span>{live && <span aria-label={row && !row.available ? 'Unavailable' : 'Active PipelineRuns'}>{total}</span>}</button>;
    })}</div>
  </aside>;
}

export default function BuildHealthWorkspace({ namespace, namespaces, request, view, onSelectTenant, isArtMember = false }) {
  const tab = view.kind === 'konflux-activity' || view.healthView === 'live' ? 'live' : 'outcomes';
  const live = tab === 'live';
  const [healthSearch, setHealthSearch] = useState(view.healthSearch);
  useEffect(() => { setHealthSearch(view.healthSearch); }, [view.healthSearch]);
  const { data, error, loading } = useKonfluxActivity(request, live, { includeWorkerUsage: canShowWorkerUsage(isArtMember, namespace), workerNamespace: namespace, namespace: namespaces.length === 1 ? namespace : '' });
  const row = data?.tenants.find((tenant) => tenant.artNamespace === namespace);
  const tenant = namespace ? row : data && {
    ...data.summary, name: 'All tenants', namespace: '', available: data.coverage.available > 0,
    error: 'No complete tenant reads are available.',
    builds: data.tenants.filter((item) => item.available).flatMap((item) => item.builds.map((build) => ({ ...build, consoleUrl: item.consoleUrl, tenantName: item.name }))),
  };
  const title = namespace ? tenantName(namespace) : 'All accessible tenants';
  const summaryData = namespace ? row && { coverage: { configured: 1, available: Number(row.available), complete: row.available }, summary: row, tenants: [row] } : data;
  return <div className="build-health-workspace">
    <div className="bhw-heading"><h1>Build Health</h1><p>Build outcomes and current Konflux activity</p></div>
    <div className="bhw-workspace"><TenantSidebar namespaces={namespaces} namespace={namespace} data={data} live={live} onSelect={onSelectTenant} />
      <section className="bhw-pane" aria-label={`${title} build workspace`}>
        <div className="bhw-tenant-heading"><h2>{title}</h2><p>{live ? row?.namespace || (namespace === 'art-openshift-tenant' ? 'ocp-art-tenant' : namespace) || 'All monitored Konflux tenants' : namespace || 'All accessible ART tenants'}</p></div>
        <div className="bhw-tabs" role="tablist" aria-label="Build Health sources">{[['outcomes', 'Build outcomes', 'Firestore · build records'], ['live', 'Live builds', 'Konflux API · PipelineRuns']].map(([key, name, source]) => <a key={key} id={`bhw-${key}-tab`} href={viewHref({ ...view, healthSearch, kind: 'build-health', healthView: key })} role="tab" tabIndex={tab === key ? 0 : -1} onKeyDown={(event) => {
          if (!['ArrowLeft', 'ArrowRight', 'Home', 'End'].includes(event.key)) return;
          event.preventDefault();
          const next = event.key === 'Home' ? 'outcomes' : event.key === 'End' ? 'live' : key === 'live' ? 'outcomes' : 'live';
          document.getElementById(`bhw-${next}-tab`)?.focus();
          window.location.hash = viewHref({ ...parseHash(), kind: 'build-health', healthView: next });
        }} aria-selected={tab === key} aria-controls="bhw-content" onClick={(event) => {
          if (!isPlainClick(event)) return;
          event.preventDefault();
          window.location.hash = viewHref({ ...parseHash(), kind: 'build-health', healthView: key });
        }}>{name}<small>{source}</small></a>)}</div>
        <div className="bhw-body" id="bhw-content" role="tabpanel" aria-labelledby={`bhw-${tab}-tab`}>
          <div className="bhw-source"><span className="bhw-source-label"><SourceIcon live={live} />Source: <b>{live ? 'Konflux cluster API' : 'Firestore'}</b></span><span>{live ? 'kflux-ocp-p01 · current PipelineRun state' : 'Tenant-authorized image, bundle, and FBC build records'}</span></div>
          {live ? <div className="konflux-activity">
            <div className="ka-toolbar"><span>Refreshes every 30s</span><span className="ka-updated" role="status">{data ? <>Last snapshot · <TimeDisplay value={data.fetchedAt} /></> : loading ? 'Reading Konflux…' : 'No snapshot available'}</span></div>
            {error && <div className="ka-error" role="alert">{error}{data && ' · Showing the previous snapshot.'} Retrying automatically.</div>}
            {summaryData && !summaryData.coverage.complete && <div className="ka-warning" role="status">Incomplete coverage · {summaryData.coverage.available} / {summaryData.coverage.configured} tenants readable. Totals include readable tenants only; unavailable tenants are not counted as zero.</div>}
            <ActivitySummary data={summaryData} />
            <WorkerUsage key={`workers:${namespace || 'all'}`} usage={data?.workerUsage} capacity={data?.capacity} loading={loading} isArtMember={isArtMember} namespace={namespace} tenantLabel={title} />
            {tenant ? <TenantBuilds key={namespace} tenant={tenant} /> : data && <div className="ka-empty">No Konflux tenant mapping is configured for this tenant.</div>}
            <div className="ka-footnote"><span>Nonterminal build PipelineRuns · integration and release runs excluded</span><span>Running runs can still wait for worker pods</span></div>
          </div> : <BuildHealth key={namespace} namespace={namespace} request={request} view={view} onSearchChange={setHealthSearch} embedded />}
        </div>
      </section>
    </div>
  </div>;
}

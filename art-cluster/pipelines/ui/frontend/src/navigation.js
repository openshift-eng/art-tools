export const pipelineTabs = ['details', 'runs'];
export const runTabs = ['details', 'components', 'logs', 'events', 'parameters', 'tasks'];
const listRoutes = ['runs', 'cronjobs', 'health', 'release-status', 'incidents', 'build-history', 'build-health', 'konflux-activity', 'pod-usage', 'node-usage', 'scaling-scheduling', 'rightsizing'];

export function withTenantFilter(view, namespaces) {
  if (namespaces?.length !== 1 || view.filterNamespace === namespaces[0]) return view;
  return { ...view, filterNamespace: namespaces[0] };
}

export function parseHash(hash = window.location.hash) {
  const [path, search] = hash.replace(/^#\/?/, '').split('?');
  const [route, namespace, name] = path.split('/');
  const kind = route === 'releases' ? 'release-status' : route === 'resource-usage' ? 'pod-usage' : route;
  const params = new URLSearchParams(search);
  const filterNamespace = params.get('namespace') || '';
  if (kind === 'build-health') return { kind, filterNamespace,
    ...(params.has('search') ? { healthSearch: params.get('search') } : {}),
    ...(params.has('view') ? { healthView: params.get('view') === 'live' ? 'live' : 'outcomes' } : {}),
  };
  if (kind === 'build-history') return { kind, filterNamespace, historySearch: params.get('search') || '', recordId: params.get('record') || '', buildType: ['image', 'bundle', 'fbc'].includes(params.get('type')) ? params.get('type') : 'image' };
  if (kind === 'cronjob' && namespace && name) {
    return { kind, namespace: decodeURIComponent(namespace), name: decodeURIComponent(name), filterNamespace };
  }
  if ((kind === 'pipeline' || kind === 'run') && namespace && name) {
    const tabs = kind === 'pipeline' ? pipelineTabs : runTabs;
    return {
      kind, namespace: decodeURIComponent(namespace), name: decodeURIComponent(name), filterNamespace,
      ...(kind === 'run' ? { uid: params.get('uid') } : {}),
      tab: tabs.includes(params.get('tab')) ? params.get('tab') : 'details',
    };
  }
  return { kind: listRoutes.includes(kind) ? kind : 'pipelines', filterNamespace };
}

export function viewHref(view) {
  const params = new URLSearchParams();
  let path = listRoutes.includes(view.kind) ? view.kind : 'pipelines';
  if (['pipeline', 'run', 'cronjob'].includes(view.kind)) {
    path = `${view.kind}/${encodeURIComponent(view.namespace)}/${encodeURIComponent(view.name)}`;
    if (view.kind === 'run' && view.uid) params.set('uid', view.uid);
    if (view.tab) params.set('tab', view.tab);
  }
  if (view.kind === 'build-health' && view.healthSearch) params.set('search', view.healthSearch);
  if (view.kind === 'build-health' && view.healthView) params.set('view', view.healthView);
  if (view.kind === 'build-history') {
    if (view.historySearch) params.set('search', view.historySearch);
    if (view.recordId) {
      params.set('record', view.recordId);
      params.set('type', view.buildType || 'image');
    }
  }
  if (view.filterNamespace || (path === 'pipelines' && view.filterNamespace === '')) params.set('namespace', view.filterNamespace);
  return `#/${path}${params.size ? `?${params}` : ''}`;
}

export function isPlainClick(event) {
  return event.button === 0 && !event.ctrlKey && !event.metaKey && !event.shiftKey && !event.altKey && !event.defaultPrevented;
}

export function openshiftResourceHref(namespace, resource, name) {
  const consoleBase = 'https://console-openshift-console.apps.artc2023.pc3z.p1.openshiftapps.com';
  return `${consoleBase}/k8s/ns/${encodeURIComponent(namespace)}/${resource}/${encodeURIComponent(name)}`;
}

export function navigateRow(event, href, browser = window) {
  if (event.defaultPrevented || event.target.closest('a, button, input, select, textarea, summary, [role="button"]')) return;
  if (event.type === 'keydown' ? event.key !== 'Enter' : ![0, 1].includes(event.button)) return;
  if (event.altKey) return;
  event.preventDefault();
  if (event.ctrlKey || event.metaKey || event.shiftKey || event.button === 1) browser.open(href, '_blank', 'noopener,noreferrer');
  else browser.location.hash = href;
}

export function hasReleaseStatus(pipelines, namespace = '') {
  return pipelines.some((pipeline) => pipeline.name === 'release-from-fbc' && (!namespace || pipeline.namespace === namespace));
}

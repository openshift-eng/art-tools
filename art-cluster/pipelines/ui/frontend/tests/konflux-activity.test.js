import assert from 'node:assert/strict';
import test from 'node:test';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { build } from 'vite';

const bundled = await build({ configFile: false, logLevel: 'silent', plugins: [{
  name: 'konflux-activity-render', enforce: 'pre',
  resolveId(id) { if (id === 'react') return { id: import.meta.resolve('react'), external: true }; },
}], build: { ssr: new URL('../src/KonfluxActivity.jsx', import.meta.url).pathname, write: false } });
const components = await import(`data:text/javascript;base64,${Buffer.from(bundled.output.find((item) => item.type === 'chunk').code).toString('base64')}`);
const tenant = { namespace: 'ocp-art-tenant', artNamespace: 'art-openshift-tenant', name: 'OpenShift', available: true,
  counts: { Running: 3, Pending: 2, Cancelling: 0 }, active: 5, oldestPendingSeconds: 1870,
  consoleUrl: 'https://console-openshift-console.apps.kflux-ocp-p01.7ayg.p1.openshiftapps.com/k8s/ns/ocp-art-tenant/tekton.dev~v1~PipelineRun', builds: [] };
const data = { tenants: [tenant], summary: tenant, coverage: { configured: 1, available: 1, complete: true } };

test('pipeline statistics never turn running builds into a worker-capacity ratio', () => {
  const markup = renderToStaticMarkup(createElement(components.ActivitySummary, { data: { ...data, capacity: { available: true, minimum: 104 } } }));
  assert.match(markup, /<strong>3<\/strong>/);
  assert.doesNotMatch(markup, /ka-capacity|worker capacity|104/);
});

test('summary has unknown totals until at least one complete tenant read succeeds', () => {
  const markup = renderToStaticMarkup(createElement(components.ActivitySummary, { data: { ...data, coverage: { available: 0, complete: false } } }));
  assert.match(markup, /No complete tenant reads yet/);
  assert.doesNotMatch(markup, /<strong>0<\/strong>/);
  assert.equal(components.age(null), '—');
  assert.equal(components.age(3661), '1h 1m');
});

test('tenant drill-down links to actual PipelineRuns and shows missing detail coverage', () => {
  const current = { ...tenant, detailsTruncated: true, builds: [{ name: 'build-1', uid: 'uid-1', status: 'Pending', ageSeconds: 61, component: 'operator', application: 'openshift-4-23' }] };
  const markup = renderToStaticMarkup(createElement(components.TenantBuilds, { tenant: current, onClose: () => {} }));
  assert(markup.includes(`href="${tenant.consoleUrl}/build-1"`));
  assert.match(markup, /Tenant totals include all active builds/);
  assert.match(markup, /openshift-4-23/);
});

test('all-tenant PipelineRun links use each build’s Konflux tenant and the Kubernetes resource path', () => {
  const name = 'fbc-mtc-1-8-openshift-migration-operator-8lf52';
  const consoleUrl = 'https://console-openshift-console.apps.kflux-ocp-p01.7ayg.p1.openshiftapps.com/k8s/ns/art-mtc-tenant/tekton.dev~v1~PipelineRun';
  const current = { ...tenant, name: 'All tenants', namespace: '', consoleUrl: undefined,
    builds: [{ name, uid: 'mtc-uid', status: 'Running', consoleUrl }] };
  const markup = renderToStaticMarkup(createElement(components.TenantBuilds, { tenant: current }));
  assert(markup.includes(`href="${consoleUrl}/${name}"`));
  assert.doesNotMatch(markup, /\/pipelines\/ns\/|undefined/);
});

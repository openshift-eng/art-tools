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

test('snapshot validation rejects malformed data and accepts an empty readable scope', async () => {
  const { validateSnapshot } = await import('../src/konfluxActivityUtils.js');
  const empty = { tenants: [], coverage: { configured: 0, available: 0, complete: true }, summary: { counts: { Running: null, Pending: null, Cancelling: null } } };
  assert.equal(validateSnapshot(empty), empty);
  for (const invalid of [{}, null, { ...empty, tenants: [{}] }, { ...empty, summary: {} }, { ...empty, workerUsage: {} }]) assert.throws(() => validateSnapshot(invalid), /invalid snapshot/);
});

test('snapshot deadlines abort stalled attempts and allow the next request', async () => {
  const { requestSnapshot } = await import('../src/konfluxActivityUtils.js');
  const controller = new AbortController();
  let signal;
  await assert.rejects(requestSnapshot((_path, options) => { signal = options.signal; return new Promise(() => {}); }, '/snapshot', controller.signal, 5), /timed out/);
  assert.equal(signal.aborted, true);
  const result = { ...data, tenants: [tenant] };
  assert.equal(await requestSnapshot(async () => result, '/snapshot', controller.signal, 100), result);
});

test('view cleanup cancels an outstanding request without waiting for its deadline', async () => {
  const { requestSnapshot } = await import('../src/konfluxActivityUtils.js');
  const controller = new AbortController();
  const pending = requestSnapshot(() => new Promise(() => {}), '/snapshot', controller.signal, 10000);
  controller.abort();
  await assert.rejects(pending, { name: 'AbortError' });
});

test('readable snapshots require finite totals and supported build statuses', async () => {
  const { validateSnapshot } = await import('../src/konfluxActivityUtils.js');
  for (const invalid of [
    { ...data, tenants: [{ ...tenant, active: undefined }] },
    { ...data, summary: { ...tenant, active: undefined } },
    ...[undefined, 'Unexpected', null].map((status) => ({ ...data, tenants: [{ ...tenant, builds: [{ name: 'build', status }] }] })),
  ]) assert.throws(() => validateSnapshot(invalid), /invalid snapshot/);
  for (const status of ['Running', 'Pending', 'Cancelling']) assert(validateSnapshot({ ...data, tenants: [{ ...tenant, builds: [{ name: 'build', status }] }] }));
});


test('unavailable tenant builds and supplied display text are validated before publication', async () => {
  const { validateSnapshot } = await import('../src/konfluxActivityUtils.js');
  for (const builds of [{}, 'invalid', null, [null], [{ name: 'bad', status: 'Unexpected' }]]) {
    assert.throws(() => validateSnapshot({ ...data, tenants: [{ ...tenant, available: false, builds }] }), /invalid snapshot/);
  }
  assert(validateSnapshot({ ...data, tenants: [{ artNamespace: 'art-acm-tenant', available: false, error: 'Unavailable' }] }));
  for (const key of ['reason', 'component', 'application', 'priorityClass', 'tenantName', 'consoleUrl', 'created', 'started', 'uid']) {
    assert.throws(() => validateSnapshot({ ...data, tenants: [{ ...tenant, builds: [{ name: 'bad', status: 'Running', [key]: {} }] }] }), /invalid snapshot/);
  }
  for (const reason of [undefined, null, '', 'Running']) assert(validateSnapshot({ ...data, tenants: [{ ...tenant, builds: [{ name: 'valid', status: 'Running', reason }] }] }));
});

test('a caller abort queued after a successful response prevents validation and publication', async () => {
  const { requestSnapshot } = await import('../src/konfluxActivityUtils.js');
  const controller = new AbortController();
  let validated = false;
  await assert.rejects(requestSnapshot(() => {
    queueMicrotask(() => controller.abort());
    return Promise.resolve(data);
  }, '/snapshot', controller.signal, 100, (value) => { validated = true; return value; }), { name: 'AbortError' });
  assert.equal(validated, false);
});

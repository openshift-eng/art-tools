import assert from 'node:assert/strict';
import test from 'node:test';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { build } from 'vite';
import { architectureUsage, canShowWorkerUsage, workerTableRows } from '../src/workerUsageUtils.js';

const bundled = await build({ configFile: false, logLevel: 'silent', plugins: [{
  name: 'worker-usage-render', enforce: 'pre',
  resolveId(id) { if (id === 'react') return { id: import.meta.resolve('react'), external: true }; },
}], build: { ssr: new URL('../src/WorkerUsage.jsx', import.meta.url).pathname, write: false } });
const components = await import(`data:text/javascript;base64,${Buffer.from(bundled.output.find((item) => item.type === 'chunk').code).toString('base64')}`);
const usage = { namespace: '', available: true, coverage: { configured: 14, available: 14, complete: true }, errors: [], assigned: 20, localAssigned: 4, waiting: 3, byPlatform: [
  { architecture: 'x86_64', platform: 'linux/x86_64', local: true, assigned: 4, waiting: 0, limit: null, kind: 'local' },
  { architecture: 'x86_64', platform: 'linux-m2xlarge/amd64', local: false, assigned: 10, waiting: 0, limit: 250, kind: 'cloud' },
  { architecture: 'x86_64', platform: 'linux-m4xlarge/amd64', local: false, assigned: 5, waiting: 0, limit: 20, kind: 'cloud' },
  { architecture: 'ppc64le', platform: 'linux/ppc64le', local: false, assigned: 5, waiting: 3, limit: 104, kind: 'static' },
  { architecture: 'arm64', platform: 'linux/arm64', local: false, assigned: 0, waiting: 0, limit: 250, kind: 'cloud' },
] };

test('selected tenants can show worker usage while shared ART scope remains restricted', () => {
  assert.equal(canShowWorkerUsage(false, ''), false);
  assert.equal(renderToStaticMarkup(createElement(components.default, { usage, isArtMember: false })), '');
  for (const isArtMember of [true, false]) assert(canShowWorkerUsage(isArtMember, 'art-acm-tenant'));
  assert(canShowWorkerUsage(true, ''));
  const tenantUsage = { ...usage, namespace: 'art-acm-tenant', coverage: { configured: 1, available: 1, complete: true } };
  const markup = renderToStaticMarkup(createElement(components.default, { usage: tenantUsage, namespace: 'art-acm-tenant', tenantLabel: 'ACM / MCE' }));
  assert.match(markup, /ACM \/ MCE worker usage/);
  assert.match(markup, /Selected tenant only · art-acm-tenant/);
  assert.doesNotMatch(markup, /ART usage of shared workers|14 \/ 14/);
  const table = renderToStaticMarkup(createElement(components.WorkerPoolTable, { usage: tenantUsage, scopeLabel: 'Tenant' }));
  assert.match(table, /Tenant assigned/);
  assert.match(table, /Tenant share/);
});

test('worker data from another scope never appears during tenant switches', () => {
  for (const [namespace, incoming] of [['art-acm-tenant', usage], ['art-quay-tenant', { ...usage, namespace: 'art-acm-tenant' }], ['', { ...usage, namespace: 'art-acm-tenant' }]]) {
    const markup = renderToStaticMarkup(createElement(components.default, { usage: incoming, namespace, isArtMember: true }));
    assert.doesNotMatch(markup, /24<\/b> assigned tasks|19<\/strong>|wu-tile/);
    assert.match(markup, /Usage unavailable/);
  }
});

test('architecture totals include all remote flavors and local tasks without combining capacity limits', () => {
  const x86 = architectureUsage(usage, 'x86_64');
  assert.deepEqual(x86, { assigned: 19, remoteAssigned: 15, localAssigned: 4, waiting: 0 });
  assert.equal(workerTableRows(usage).length, 4);
  assert.deepEqual(architectureUsage(usage, 's390x'), { assigned: 0, remoteAssigned: 0, localAssigned: 0, waiting: 0 });
  const mixed = { ...usage, byPlatform: [...usage.byPlatform,
    { architecture: 'x86_64', platform: 'linux-d160-c8xlarge/amd64', local: false, assigned: 3, waiting: 2, limit: null },
    { architecture: 'x86_64', platform: 'local/x86_64', local: true, assigned: 2, waiting: 1, limit: null },
  ] };
  assert.deepEqual(architectureUsage(mixed, 'x86_64'), { assigned: 24, remoteAssigned: 18, localAssigned: 6, waiting: 3 });
});

test('architecture overview shows grouped TaskRun counts with no capacity ratios', () => {
  const markup = renderToStaticMarkup(createElement(components.WorkerArchitectureTiles, { usage }));
  assert.match(markup, /19<\/strong><span>assigned tasks/);
  assert.match(markup, /15 remote · 4 local/);
  assert.match(markup, /all flavors · including local/);
  assert.doesNotMatch(markup, /wu-track|wu-share|%|250|104|busiest|NaN|Infinity/);
});

test('worker usage starts collapsed and keeps the platform drill-down inside the dropdown', () => {
  const markup = renderToStaticMarkup(createElement(components.default, { usage, isArtMember: true }));
  assert.match(markup, /^<details class="worker-usage"/);
  assert.doesNotMatch(markup.split('>')[0], /open/);
  assert.match(markup, /<summary class="wu-heading">/);
  assert.match(markup, /14 \/ 14 ART tenants readable/);
  assert.match(markup, /Other teams excluded/);
  assert.match(markup, /24<\/b> assigned tasks/);
  assert.match(markup, /19<\/strong><span>assigned tasks/);
  assert.match(markup, /Platform table/);
  assert.match(markup, /Assigned and waiting TaskRuns/);
  assert.doesNotMatch(markup, /NaN|Infinity|5,000|busiest VM pool|wu-track/);
});

test('platform table preserves exact cloud limits and leaves local VM limits blank', () => {
  const markup = renderToStaticMarkup(createElement(components.WorkerPoolTable, { usage }));
  assert.match(markup, /Local Kubernetes workers · no VM pool limit/);
  assert.match(markup, /<td class="wu-number">4<\/td><td class="wu-number">—<\/td>/);
  assert.match(markup, /linux-m2xlarge\/amd64/);
  assert.match(markup, /250/);
});

test('unavailable reads never appear as zero worker usage and partial coverage stays visible', () => {
  const missing = renderToStaticMarkup(createElement(components.default, { usage: { ...usage, available: false, assigned: null, waiting: null }, isArtMember: true }));
  assert.match(missing, /Worker usage is unavailable/);
  assert.doesNotMatch(missing, /class="wu-tile"/);
  const partial = renderToStaticMarkup(createElement(components.default, { usage: { ...usage, coverage: { configured: 14, available: 13, complete: false }, errors: [{ name: 'Quay', error: 'Unavailable' }] }, isArtMember: true }));
  assert.match(partial, /partial/);
  assert.match(partial, /13 \/ 14 ART tenants readable/);
  assert.match(partial, /Quay: Unavailable/);
});

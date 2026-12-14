import assert from 'node:assert/strict';
import test from 'node:test';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { build } from 'vite';
import { requestSnapshot, validateSharedLoad } from '../src/konfluxActivityUtils.js';

const bundled = await build({ configFile: false, logLevel: 'silent', plugins: [{
  name: 'shared-load-render', enforce: 'pre',
  resolveId(id) { if (id === 'react') return { id: import.meta.resolve('react'), external: true }; },
}], build: { ssr: new URL('../src/SharedClusterLoad.jsx', import.meta.url).pathname, write: false } });
const components = await import(`data:text/javascript;base64,${Buffer.from(bundled.output.find((item) => item.type === 'chunk').code).toString('base64')}`);
const data = { scope: 'tracked-art-tenants', fetchedAt: '2026-12-10T18:00:00Z', coverage: { configured: 14, available: 14, complete: true }, summary: { active: 353, counts: { Running: 112, Pending: 241, Cancelling: 0 }, oldestPendingSeconds: 600 }, workerUsage: { namespace: '', available: true, coverage: { configured: 14, available: 14, complete: true }, errors: [], assigned: 100, localAssigned: 20, waiting: 5, byPlatform: [] }, capacity: { available: false } };

test('every tenant sees shared running and pending counts without workload drill-down links', () => {
  assert.equal(validateSharedLoad(data), data);
  const markup = renderToStaticMarkup(createElement(components.SharedClusterSummary, { data }));
  assert.match(markup, /Shared cluster load/);
  assert.match(markup, /Across all tracked ART tenants/);
  assert.match(markup, /Running<\/span><strong>112/);
  assert.match(markup, /Pending<\/span><strong>241/);
  assert.match(markup, /<details class="scl-disclosure">/);
  assert.doesNotMatch(markup, /Shared worker usage|assigned tasks|Platform table|all flavors/);
  assert.match(markup, /build details stay within your tenant access/);
  assert.doesNotMatch(markup, /Selected tenant only|PipelineRun\//);
});

test('shared payload validation rejects detailed tenant snapshots and wrong scopes', () => {
  for (const invalid of [{}, { ...data, tenants: [] }, { ...data, scope: 'selected-tenant' }, { ...data, workerUsage: undefined }, { ...data, workerUsage: { ...data.workerUsage, namespace: 'art-acm-tenant' } }]) assert.throws(() => validateSharedLoad(invalid), /invalid shared cluster load/);
});

test('incomplete shared coverage remains explicit and unknown totals never look idle', () => {
  const partial = { ...data, coverage: { configured: 14, available: 0, complete: false }, summary: { active: null, counts: { Running: null, Pending: null, Cancelling: null } } };
  const markup = renderToStaticMarkup(createElement(components.SharedClusterSummary, { data: partial }));
  assert.match(markup, /Partial shared coverage/);
  assert.match(markup, /Running<\/span><strong>—/);
  assert.doesNotMatch(markup, /Running<\/span><strong>0/);
});

test('shared active counts explain cancelling builds when present', () => {
  const current = { ...data, summary: { active: 1, counts: { Running: 0, Pending: 0, Cancelling: 1 } } };
  const markup = renderToStaticMarkup(createElement(components.SharedClusterSummary, { data: current }));
  assert.match(markup, /1 cancelling included/);
});


test('malformed coverage errors fail a refresh before replacing its previous snapshot', async () => {
  let current = data;
  for (const error of [null, [], 'invalid', {}, { name: 'Coverage', error: 1 }, { name: 1, error: 'Unavailable' }]) {
    const invalid = { ...data, workerUsage: { ...data.workerUsage, errors: [error] } };
    await assert.rejects(async () => { current = await requestSnapshot(async () => invalid, '/shared-load', new AbortController().signal, 100, validateSharedLoad); }, /invalid snapshot/);
    assert.equal(current, data);
  }
  const partial = { ...data, workerUsage: { ...data.workerUsage, errors: [{ name: 'Coverage', error: '1 worker read unavailable' }] } };
  assert.equal(validateSharedLoad(partial), partial);
});


test('shared running builds use the configured minimum once, without summing architecture variants', () => {
  const current = { ...data, summary: { ...data.summary, active: 25, counts: { Running: 25, Pending: 0, Cancelling: 0 } }, capacity: { available: true, minimum: 104 } };
  assert.equal(validateSharedLoad(current), current);
  const markup = renderToStaticMarkup(createElement(components.SharedClusterSummary, { data: current }));
  assert.match(markup, /25 <span class="scl-denominator">\/ 104/);
  assert.match(markup, /24% of shared build capacity/);
  assert.match(markup, /max="104" value="25"/);
  assert.doesNotMatch(markup, /x86_64|arm64|ppc64le|s390x|Shared worker usage/);
});

test('unknown capacity is explicit and never replaced with a hardcoded denominator', () => {
  const markup = renderToStaticMarkup(createElement(components.SharedClusterSummary, { data }));
  assert.match(markup, /Configured capacity is unavailable/);
  assert.doesNotMatch(markup, /104|<progress/);
  for (const minimum of [undefined, null, -1, 1.5, '104', Infinity]) {
    assert.throws(() => validateSharedLoad({ ...data, capacity: { available: true, minimum } }), /invalid shared cluster capacity/);
  }
});


test('refresh failures keep snapshot context in a compact alert and partial coverage stays polite', () => {
  const failed = renderToStaticMarkup(createElement(components.SharedClusterSummary, { data, error: 'Refresh failed' }));
  assert.match(failed, /compact-alert-danger/);
  assert.match(failed, /role="alert"/);
  assert.match(failed, /Refresh failed/);
  assert.match(failed, /Showing the previous shared snapshot/);
  assert.match(failed, /Retrying automatically/);
  assert.match(failed, /Running<\/span><strong>112/);
  const partial = renderToStaticMarkup(createElement(components.SharedClusterSummary, { data: { ...data, coverage: { configured: 14, available: 13, complete: false } } }));
  assert.match(partial, /compact-alert-warning/);
  assert.match(partial, /role="status"/);
  assert.match(partial, /Unavailable reads are not counted as zero/);
});

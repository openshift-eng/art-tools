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
  assert.match(markup, /scl-total"><strong>112/);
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
  assert.match(markup, /scl-total"><strong>—/);
  assert.doesNotMatch(markup, /scl-total"><strong>0/);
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


test('build types and IBM capacity stay separate inside collapsed dropdowns', () => {
  const current = { ...data, summary: { ...data.summary, active: 300, counts: { Running: 150, Pending: 150, Cancelling: 0 }, byBuildType: { multiArch: { Running: 90, Pending: 120, Cancelling: 0 }, singleArch: { Running: 60, Pending: 30, Cancelling: 0 }, unreported: { Running: 0, Pending: 0, Cancelling: 0 } } }, capacity: { available: true, minimum: 40, ibmMinimum: 104 }, workerUsage: { ...data.workerUsage, byPlatform: [{ platform: 'linux/ppc64le', architecture: 'ppc64le', assigned: 76, waiting: 12, limit: 104, local: false }, { platform: 'linux/s390x', architecture: 's390x', assigned: 88, waiting: 24, limit: 120, local: false }] } };
  assert.equal(validateSharedLoad(current), current);
  const markup = renderToStaticMarkup(createElement(components.SharedClusterSummary, { data: current }));
  assert.match(markup, /scl-total"><strong>150<\/strong>/);
  assert.match(markup, /aria-label="Multi-arch builds"[\s\S]*?<strong>90<\/strong><span>Running/);
  assert.match(markup, /aria-label="Single-arch builds"[\s\S]*?<strong>60<\/strong><span>Running/);
  assert.match(markup, /scl-capacity"><strong>104/);
  assert.match(markup, /76 \/ 104/);
  assert.match(markup, /88 \/ 120/);
  assert.match(markup, /<details class="scl-disclosure">/);
  assert.match(markup, /<details class="scl-workers">/);
  assert.doesNotMatch(markup, /<details[^>]*open|scl-denominator|% of shared build capacity|<progress|Targets not reported|No IBM worker allocations|IBM worker usage is unavailable/);
});

test('missing targets and partial worker coverage stay visible without inventing usage', () => {
  const current = { ...data, summary: { ...data.summary, byBuildType: { multiArch: { Running: 0, Pending: 0, Cancelling: 0 }, singleArch: { Running: 0, Pending: 0, Cancelling: 0 }, unreported: { ...data.summary.counts } } }, workerUsage: { ...data.workerUsage, available: false, coverage: { configured: 14, available: 0, complete: false } } };
  assert.equal(validateSharedLoad(current), current);
  const markup = renderToStaticMarkup(createElement(components.SharedClusterSummary, { data: current }));
  assert.match(markup, /Targets not reported: 112 running · 241 pending/);
  assert.match(markup, /Partial worker coverage/);
  assert.match(markup, /IBM worker usage is unavailable/);
  assert.doesNotMatch(markup, /0 \/ 104|No IBM worker allocations/);
});

test('successful reads without IBM pools report no observed work and retain partial coverage warnings', () => {
  for (const complete of [true, false]) {
    const current = { ...data, workerUsage: { ...data.workerUsage, assigned: 0, localAssigned: 0, waiting: 0, coverage: { configured: 14, available: complete ? 14 : 13, complete }, byPlatform: [] } };
    assert.equal(validateSharedLoad(current), current);
    const markup = renderToStaticMarkup(createElement(components.SharedClusterSummary, { data: current }));
    assert.match(markup, /No IBM worker allocations or waiting tasks observed\./);
    assert.match(markup, /Configured IBM capacity is unavailable/);
    assert.doesNotMatch(markup, /IBM worker usage is unavailable|aria-label="IBM worker allocations"/);
    if (!complete) assert.match(markup, /Partial worker coverage · 13 \/ 14 tenants/);
  }
});

test('architecture breakdown validation rejects inconsistent totals and invalid values', () => {
  for (const value of [null, {}, { multiArch: {} }, ...[-1, 1.5, '112', Infinity, null, 111].map((Running) => ({ multiArch: { Running, Pending: 241, Cancelling: 0 }, singleArch: { Running: 0, Pending: 0, Cancelling: 0 }, unreported: { Running: 0, Pending: 0, Cancelling: 0 } }))]) {
    assert.throws(() => validateSharedLoad({ ...data, summary: { ...data.summary, byBuildType: value } }), /invalid shared build architecture counts/);
  }
  const unavailable = { ...data, coverage: { configured: 14, available: 0, complete: false }, summary: { active: null, counts: { Running: null, Pending: null, Cancelling: null }, byBuildType: Object.fromEntries(['multiArch', 'singleArch', 'unreported'].map((kind) => [kind, { Running: null, Pending: null, Cancelling: null }])) } };
  assert.equal(validateSharedLoad(unavailable), unavailable);
  const markup = renderToStaticMarkup(createElement(components.SharedClusterSummary, { data: unavailable }));
  assert.doesNotMatch(markup, /<strong>0<\/strong>/);
});

test('unknown capacity is explicit and never replaced with a hardcoded denominator', () => {
  const markup = renderToStaticMarkup(createElement(components.SharedClusterSummary, { data }));
  assert.match(markup, /Configured IBM capacity is unavailable/);
  assert.doesNotMatch(markup, /104|<progress/);
  assert.match(markup, /Build architecture breakdown is unavailable/);
  for (const ibmMinimum of [-1, 1.5, '104', Infinity]) assert.throws(() => validateSharedLoad({ ...data, capacity: { available: true, minimum: 40, ibmMinimum } }), /invalid shared IBM capacity/);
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
  assert.match(failed, /scl-total"><strong>112/);
  const partial = renderToStaticMarkup(createElement(components.SharedClusterSummary, { data: { ...data, coverage: { configured: 14, available: 13, complete: false } } }));
  assert.match(partial, /compact-alert-warning/);
  assert.match(partial, /role="status"/);
  assert.match(partial, /Unavailable reads are not counted as zero/);
});

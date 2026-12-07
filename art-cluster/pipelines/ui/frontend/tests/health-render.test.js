import assert from 'node:assert/strict';
import test from 'node:test';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { build } from 'vite';

const healthComponents = (async () => {
  const entry = new URL('../src/PipelineHealth.jsx', import.meta.url).pathname;
  const bundle = await build({
    configFile: false,
    logLevel: 'silent',
    ssr: { noExternal: ['react', '@patternfly/react-core'] },
    plugins: [{
      name: 'health-render-test',
      enforce: 'pre',
      resolveId(id) {
        if (id === 'react') return { id: import.meta.resolve('react'), external: true };
        if (id === '@patternfly/react-core') return '\0patternfly-stub';
      },
      load(id) {
        if (id === '\0patternfly-stub') return `
          import React from 'react';
          export const Label = ({ children, color }) => React.createElement('span', { 'data-color': color }, children);
          export const Alert = ({ title }) => React.createElement('section', null, title);
          export const Button = () => null;
          export const Spinner = () => null;
          export const Title = () => null;
        `;
      },
      transform(code, id) {
        if (id === entry) return code + '\nexport { HealthStatus, ChainRail, ChainSummary, E2EResult, Attention };';
      },
    }],
    build: { ssr: entry, write: false },
  });
  const code = bundle.output.find((output) => output.type === 'chunk').code;
  return import(`data:text/javascript;base64,${Buffer.from(code).toString('base64')}`);
})();

test('LP rebase warnings render orange and link to the affected image run', async () => {
  const { HealthStatus, ChainRail, Attention, HealthFreshness, HealthCacheWarning } = await healthComponents;
  const run = {
    namespace: 'art-acm-tenant', name: 'images-partial', uid: 'images-uid',
    status: 'Warning', message: 'Images excluded after rebase failure: must-gather',
  };
  const chain = {
    status: 'Warning', active: [], failures: [],
    stages: ['layered-products-scan', 'build-layered-products', 'olm-bundle-konflux', 'build-fbc']
      .map((pipeline) => ({ pipeline, runs: pipeline === 'build-layered-products' ? [run] : [] })),
  };
  const status = renderToStaticMarkup(createElement(HealthStatus, { status: 'Warning' }));
  assert.match(status, /data-color="orange"/);
  assert.match(status, /Warning/);
  const rail = renderToStaticMarkup(createElement(ChainRail, { chain }));
  assert.match(rail, /health-rail-node health-warning/);
  assert.doesNotMatch(rail, /health-succeeded/);
  const attention = renderToStaticMarkup(createElement(Attention, { item: { currentChain: chain, health: 'Warning' } }));
  assert.match(attention, /Images excluded after rebase failure: must-gather/);
  assert.match(attention, /#\/run\/art-acm-tenant\/images-partial\?uid=images-uid/);
  assert.doesNotMatch(attention, /Inspect incomplete chain/);
  const updated = Date.parse('2026-12-05T20:00:00Z');
  const freshness = renderToStaticMarkup(createElement(HealthFreshness, { updated, cache: { refreshing: true } }));
  assert.match(freshness, /Data as of/);
  assert.match(freshness, /Refreshing/);
  const warming = renderToStaticMarkup(createElement(HealthFreshness, { updated: null, cache: { warming: true } }));
  assert.match(warming, /Preparing health/);
  const stale = renderToStaticMarkup(createElement(HealthCacheWarning, { updated, cache: { stale: true, refreshing: false } }));
  assert.match(stale, /Cached health is out of date/);
  assert.match(stale, /Use Refresh to retry/);
  const refreshing = renderToStaticMarkup(createElement(HealthCacheWarning, { updated, cache: { stale: true, refreshing: true } }));
  assert.match(refreshing, /Refreshing in the background/);
  assert.equal(renderToStaticMarkup(createElement(HealthCacheWarning, { updated, cache: { stale: false } })), '');
});

test('the build chain links its root and the latest scan and labels recovery stages', async () => {
  const { ChainSummary } = await healthComponents;
  const root = { name: 'morning-scan', uid: 'morning-uid', namespace: 'art-logging-tenant', status: 'Succeeded' };
  const latestScan = { ...root, name: 'evening-scan', uid: 'evening-uid' };
  const bundle = { ...root, name: 'bundle', uid: 'bundle-uid', recoveryScan: 'bundle-scan' };
  const fbc = { ...root, name: 'fbc', uid: 'fbc-uid', recoveryScan: latestScan.name };
  const fbcFailed = { ...fbc, name: 'failed-fbc', uid: 'failed-fbc-uid', status: 'Failed' };
  const chain = { root, stages: [
    { pipeline: 'layered-products-scan', runs: [root] },
    { pipeline: 'build-layered-products', runs: [] },
    { pipeline: 'olm-bundle-konflux', runs: [bundle] },
    { pipeline: 'build-fbc', runs: [fbc, fbcFailed] },
  ] };
  const html = renderToStaticMarkup(createElement(ChainSummary, { chain, latestScan }));
  assert.match(html, /Chain scan <a[^>]*morning-scan\?uid=morning-uid/);
  assert.match(html, /Latest scan <a[^>]*evening-scan\?uid=evening-uid/);
  assert.match(html, /Bundle<span class="health-rail-work">· Recovery/);
  assert.match(html, /FBC 1\/2<span class="health-rail-work">· 2 recovery runs/);
  assert.doesNotMatch(html, /→/);
  const sameScan = renderToStaticMarkup(createElement(ChainSummary, { chain, latestScan: root }));
  assert.doesNotMatch(sameScan, /Latest scan/);
});

test('the E2E result labels an outcome timestamp and handles missing completion times', async () => {
  const { E2EResult } = await healthComponents;
  const failedAt = '2026-12-07T00:16:43Z';
  const item = { health: 'Failed', lastCompletedChain: { status: 'Failed', completed: failedAt } };
  const html = renderToStaticMarkup(createElement(E2EResult, { item }));
  assert.ok(html.includes('Failure at ' + new Date(failedAt).toLocaleString()));
  item.lastCompletedChain.completed = null;
  assert.match(renderToStaticMarkup(createElement(E2EResult, { item })), /Result time unavailable/);
});

test('failed bundle and FBC recoveries link to the retry and its requesting scan', async () => {
  const { Attention } = await healthComponents;
  for (const [pipeline, target, label] of [
    ['olm-bundle-konflux', '', 'Bundle recovery failed'],
    ['build-fbc', '4.21', 'FBC target 4.21 recovery failed'],
  ]) {
    const run = {
      namespace: 'art-osus-tenant', name: 'recovery-run', uid: 'recovery-uid', pipeline,
      target, status: 'Failed', recoveryScan: 'requesting-scan',
    };
    const item = { currentChain: { failures: [run], active: [] }, health: 'Failed' };
    const html = renderToStaticMarkup(createElement(Attention, { item }));
    assert.match(html, new RegExp(label));
    assert.match(html, /#\/run\/art-osus-tenant\/recovery-run\?uid=recovery-uid/);
    assert.match(html, /Requested by scan <a[^>]* href="#\/run\/art-osus-tenant\/requesting-scan"/);
  }
});

test('recovery history groups FBC attempts and prioritizes current failures and retries', async () => {
  const { ChainDetails } = await healthComponents;
  const time = '2026-12-06T22:00:00Z';
  const run = (name, target, status, values = {}) => ({
    namespace: 'art-acm-tenant', uid: 'uid-' + name, name, target, status,
    pipeline: 'build-fbc', created: time, ...values,
  });
  const scan = run('scan', '', 'Succeeded', { pipeline: 'layered-products-scan' });
  const first = run('original', '4.12', 'Failed');
  const prior = run('prior-retry', '4.12', 'Failed', {
    rebuiltFrom: first.uid, created: '2026-12-06T22:05:00Z',
  });
  const recovered = run('recovered', '4.12', 'Succeeded', {
    rebuiltFrom: prior.uid, created: '2026-12-06T22:10:00Z',
  });
  const pending = run('pending', '4.13', 'Failed');
  const retrying = run('retrying', '4.13', 'Running', { rebuiltFrom: pending.uid });
  const failing = run('failing', '4.16', 'Failed');
  const parallel = run('parallel', '4.16', 'Succeeded', { created: '2026-12-06T22:15:00Z' });
  const historical = run('earlier-failure', '4.18', 'Failed');
  const unlinked = run('unlinked-success', '4.18', 'Succeeded', { rebuiltFrom: historical.uid });
  const chain = {
    root: scan, recovered: true, issues: [], failures: [failing],
    attempts: [scan, first, prior, recovered, pending, retrying, failing, parallel, historical, unlinked],
    retrySources: { [recovered.uid]: [prior.uid], [prior.uid]: [first.uid], [retrying.uid]: [pending.uid] },
    stages: [
      { pipeline: scan.pipeline, runs: [scan] },
      { pipeline: 'build-layered-products', runs: [] },
      { pipeline: 'olm-bundle-konflux', runs: [] },
      { pipeline: 'build-fbc', runs: [recovered, retrying, failing, parallel, unlinked] },
    ],
  };
  const html = renderToStaticMarkup(createElement(ChainDetails, { chain }));
  const rows = html.match(/<details class="health-recovery-row">.*?<\/details>/g) || [];
  assert.equal(rows.length, 4);
  assert.match(rows[0], /OCP 4.16.*Failed.*2 attempts/);
  assert.match(rows[1], /OCP 4.13.*Retrying.*2 attempts/);
  assert.match(rows[2], /OCP 4.12.*Recovered.*3 attempts/);
  assert.match(rows[3], /OCP 4.18.*Succeeded.*2 attempts/);
  assert.doesNotMatch(rows[3], /Recovered/);
  assert.match(rows[2], /recovered\?uid=uid-recovered.*prior-retry\?uid=uid-prior-retry.*original\?uid=uid-original/);
  assert.match(rows[1], /pending\?uid=uid-pending/);
  assert.match(html, /4 FBC targets/);
});

test('a running manual rebuild is shown alongside the last completed failure', async () => {
  const { Attention } = await healthComponents;
  const previous = {
    namespace: 'art-acm-tenant', name: 'old-bundle', uid: 'old-uid', pipeline: 'olm-bundle-konflux', status: 'Failed',
  };
  const retry = { ...previous, name: 'manual-retry', uid: 'retry-uid', status: 'Running' };
  const item = {
    currentChain: { failures: [], active: [retry] },
    lastCompletedChain: { failures: [previous] },
    health: 'Failed',
  };
  const html = renderToStaticMarkup(createElement(Attention, { item }));
  assert.match(html, /manual-retry\?uid=retry-uid[^>]*>View current running stage/);
  assert.match(html, /old-bundle\?uid=old-uid[^>]*>Last failure:/);
  assert.doesNotMatch(html, /Requested by scan/);
});

test('successful image-only chains label downstream applicability and link to the image build', async () => {
  const { ChainRail, ChainDetails, Attention } = await healthComponents;
  const scan = { namespace: 'art-installer-agent-tenant', name: 'scan', uid: 'scan-uid', status: 'Succeeded' };
  const image = { ...scan, name: 'images', uid: 'images-uid' };
  const chain = {
    root: scan, status: 'Succeeded', issues: [], active: [], failures: [],
    stages: ['layered-products-scan', 'build-layered-products', 'olm-bundle-konflux', 'build-fbc']
      .map((pipeline, index) => ({ pipeline, runs: [[scan], [image], [], []][index] })),
  };
  for (const [operatorStages, label] of [['not-applicable', 'N/A'], ['not-required', 'Not required']]) {
    const currentChain = { ...chain, operatorStages };
    const rail = renderToStaticMarkup(createElement(ChainRail, { chain: currentChain }));
    assert.ok(rail.includes('Bundle (' + label + ')'));
    assert.ok(rail.includes('FBC (' + label + ')'));
    const details = renderToStaticMarkup(createElement(ChainDetails, { chain: currentChain }));
    assert.ok(details.includes(label));
    const attention = renderToStaticMarkup(createElement(Attention, { item: { currentChain, health: 'Succeeded' } }));
    assert.match(attention, /Open successful image build/);
    assert.match(attention, /\/images\?uid=images-uid/);
  }
});

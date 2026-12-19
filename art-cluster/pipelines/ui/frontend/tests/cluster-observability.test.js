import assert from 'node:assert/strict';
import test from 'node:test';
import { renderToStaticMarkup } from 'react-dom/server';
import { createElement } from 'react';
import { build } from 'vite';

const bundle = await build({
  configFile: false, logLevel: 'silent',
  plugins: [{
    name: 'observability-hook-test', enforce: 'pre',
    resolveId(id) {
      if (id === 'react') return '\0observability-hooks';
      if (id === 'react-real') return { id: import.meta.resolve('react'), external: true };
    },
    load(id) {
      if (id === '\0observability-hooks') return `
        export { default } from 'react-real';
        export const useState = (...args) => globalThis.observabilityHooks.useState(...args);
        export const useEffect = effect => globalThis.observabilityHooks.useEffect?.(effect);
      `;
    },
  }],
  build: { ssr: new URL('../src/ClusterObservability.jsx', import.meta.url).pathname, write: false },
});
const code = bundle.output.find(output => output.type === 'chunk').code;
const { default: ClusterObservability, Scaling } = await import(`data:text/javascript;base64,${Buffer.from(code).toString('base64')}`);

test('NoCandidates means zero while an unavailable report is labelled unavailable', () => {
  for (const [scaleDown, expected] of [[{ status: 'NoCandidates' }, '0'], [{ candidates: 0 }, '0'], [{ candidates: 3 }, '3'], [{}, 'Unavailable']]) {
    const markup = renderToStaticMarkup(createElement(Scaling, { data: {
      autoscaler: { clusterWide: { scaleDown } }, pending: [], pendingTotal: 0, vpaInstalled: false,
    } }));
    assert.match(markup, new RegExp(`Scale-down candidates</h2><strong>${expected}</strong>`));
  }
});

test('unavailable pending pods never imply zero scheduling blockers or an empty cluster', () => {
  for (const data of [{ pending: [], pendingTotal: null }, {}]) {
    const markup = renderToStaticMarkup(createElement(Scaling, { data }));
    assert.match(markup, /Pending ART task pods<\/h2><strong>Unavailable<\/strong>/);
    assert.match(markup, /Pending task pod data is unavailable/);
    assert.doesNotMatch(markup, /No pending task pods|0 shown with scheduling blockers/);
  }
});

test('partial pod counts keep observed rows and qualify an empty result', () => {
  for (const pending of [[], [{ namespace: 'tenant-a', name: 'waiting-pod', waitingSeconds: 60, reason: 'Pending' }]]) {
    const markup = renderToStaticMarkup(createElement(Scaling, { data: {
      pending, pendingTotal: pending.length, pendingPartial: true,
    } }));
    assert.ok(markup.includes(`Pending ART task pods</h2><strong>${pending.length} (partial)</strong>`));
    assert.match(markup, /Pending task pod data is incomplete/);
    assert.doesNotMatch(markup, /No pending task pods/);
    if (pending.length) assert.match(markup, /waiting-pod/);
  }
});

test('a successful empty pod scan reports zero even when other measurements are unavailable', () => {
  const markup = renderToStaticMarkup(createElement(Scaling, { data: {
    pending: [], pendingTotal: 0, pendingPartial: false, errors: ['VPA API availability could not be verified'],
  } }));
  assert.match(markup, /Pending ART task pods<\/h2><strong>0<\/strong>/);
  assert.match(markup, /No pending task pods were found/);
});

test('switching cluster pages never renders a snapshot from the previous page', t => {
  const previous = globalThis.observabilityHooks;
  t.after(() => { globalThis.observabilityHooks = previous; });
  for (const [kind, oldKind, oldData] of [
    ['scaling-scheduling', 'node-usage', { nodes: [], history: {} }],
    ['node-usage', 'scaling-scheduling', { pending: [], autoscaler: {} }],
  ]) {
    let index = 0;
    globalThis.observabilityHooks = { useState: () => [[
      { kind: oldKind, data: oldData }, '', 0,
    ][index++], () => {}] };
    const markup = renderToStaticMarkup(ClusterObservability({ kind, request: () => {} }));
    assert.match(markup, /Loading live cluster data/);
  }
});

test('cluster errors are visible only on the page that requested the snapshot', async t => {
  const previous = globalThis.observabilityHooks;
  t.after(() => { globalThis.observabilityHooks = previous; });
  const state = [];
  let index;
  let effect;
  globalThis.observabilityHooks = {
    useState(initial) {
      const slot = index++;
      if (!(slot in state)) state[slot] = initial;
      return [state[slot], value => { state[slot] = value; }];
    },
    useEffect(callback) { effect = callback; },
  };
  const request = async path => {
    if (path.endsWith('/nodes')) throw new Error('Node metrics failed');
    return {};
  };
  function render(kind) {
    index = 0;
    return renderToStaticMarkup(ClusterObservability({ kind, request }));
  }
  render('node-usage');
  const cleanup = effect();
  await new Promise(resolve => setImmediate(resolve));
  cleanup();
  assert.match(render('node-usage'), /Node metrics failed/);
  const next = render('scaling-scheduling');
  assert.doesNotMatch(next, /Node metrics failed/);
  assert.match(next, /Loading live cluster data/);
  const cancelScaling = effect();
  cancelScaling();
  assert.doesNotMatch(render('node-usage'), /Node metrics failed/);
});

test('scaling shows candidate counts per group and actual event outcomes', () => {
  const markup = renderToStaticMarkup(createElement(Scaling, { data: {
    autoscaler: { nodeGroups: [{ name: 'MachineSet/workers', health: {}, scaleDown: { status: 'NoCandidates' } }] },
    pending: [], pendingTotal: 0, scaleDownEvents: { available: true, items: [{ uid: 'event-1', node: 'worker-1',
      timestamp: '2026-12-16T01:00:00Z', outcome: 'Removal started', reason: 'ScaleDown', message: 'draining', count: 2 }] },
  } }));
  assert.match(markup, /Candidates/);
  assert.match(markup, /Recent scale-down events/);
  assert.match(markup, /worker-1/);
  assert.match(markup, /Removal started/);
  assert.doesNotMatch(markup, />Removed</);
});

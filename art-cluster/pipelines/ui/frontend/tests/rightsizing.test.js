import assert from 'node:assert/strict';
import test from 'node:test';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { build } from 'vite';

const bundle = await build({ configFile: false, logLevel: 'silent', ssr: { noExternal: ['react'] },
  plugins: [{ name: 'rightsizing-render', enforce: 'pre', resolveId(id) {
    if (id === 'react') return { id: import.meta.resolve('react'), external: true };
  } }], build: { ssr: new URL('../src/Rightsizing.jsx', import.meta.url).pathname, write: false } });
const { RecommendationTable, resourceValue } = await import(`data:text/javascript;base64,${Buffer.from(bundle.output.find(x => x.type === 'chunk').code).toString('base64')}`);

test('provisional estimates expose evidence and keep unavailable readings distinct from zero', () => {
  const row = { namespace: 'tenant-a', pipeline: 'build', group: 'product-1', task: 'rebase', step: 'step-run',
    runs: 4, observations: 5, days: 2, confidence: 'Provisional', failedRuns: 1, oomObservations: 0,
    firstSeen: '2026-12-15T01:00:00Z', lastSeen: '2026-12-16T01:00:00Z',
    cpu: { request: 2, limit: 4, peak: .2, suggestedRequest: .25, direction: 'Decrease', coverage: 1, warnings: [] } };
  const markup = renderToStaticMarkup(createElement(RecommendationTable, { rows: [row], resource: 'cpu' }));
  assert.match(markup, /Provisional/);
  assert.match(markup, /250 mCPU/);
  assert.match(markup, /4 runs/);
  assert.match(markup, /1 failed/);
  assert.match(markup, /rebase/);
  assert.notEqual(resourceValue(null, 'cpu'), resourceValue(0, 'cpu'));
});

test('withheld estimates show review reasons without turning missing data into a reduction', () => {
  const row = { namespace: 'tenant', pipeline: 'build', task: 'rebase', step: 'step-run', runs: 1, observations: 1,
    days: 1, confidence: 'Provisional', failedRuns: 1, oomObservations: 1,
    memory: { request: 2**30, limit: null, peak: null, suggestedRequest: null, suggestedLimit: null,
      direction: 'Review', coverage: 0, warnings: ['OOM observed; more evidence needed.'] } };
  const markup = renderToStaticMarkup(createElement(RecommendationTable, { rows: [row], resource: 'memory' }));
  assert.match(markup, /Review/);
  assert.match(markup, /1 run · 1 day/);
  assert.match(markup, /1 step execution · 0% sampled/);
  assert.match(markup, /OOM observed/);
  assert.match(markup, /Unavailable/);
});

test('the OOM explanation names the actual lower bound when there is no sampled peak', () => {
  const row = { namespace: 'tenant', pipeline: 'build', task: 'build', step: 'step-run', runs: 1, days: 1,
    observations: 1, oomObservations: 1, memory: { peak: null, request: 2**30, limit: 2**31,
      basis: 2**31, suggestedRequest: 2.5 * 2**30, direction: 'Increase', coverage: 0 } };
  const html = renderToStaticMarkup(createElement(RecommendationTable, { rows: [row], resource: 'memory' }));
  assert.match(html, /OOM lower bound 2 GiB/);
  assert.doesNotMatch(html, /Highest observed usage Unavailable/);
});

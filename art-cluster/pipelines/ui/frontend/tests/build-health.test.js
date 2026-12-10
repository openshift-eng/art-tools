import assert from 'node:assert/strict';
import test from 'node:test';
import { readFile } from 'node:fs/promises';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { build } from 'vite';

const sample = JSON.parse(await readFile(new URL('./fixtures/build-health-sample.json', import.meta.url)));
const components = (async () => {
  const entry = new URL('../src/BuildHealth.jsx', import.meta.url).pathname;
  const bundle = await build({ configFile: false, logLevel: 'silent', plugins: [{
    name: 'build-health-render', enforce: 'pre',
    resolveId(id) {
      if (id === 'react') return { id: import.meta.resolve('react'), external: true };
      if (id === '@patternfly/react-core') return '\0patternfly-stub';
    },
    load(id) { if (id === '\0patternfly-stub') return 'export const Alert = () => null; export const Button = () => null; export const Spinner = () => null; export const Title = () => null;'; },
  }], build: { ssr: entry, write: false } });
  return import(`data:text/javascript;base64,${Buffer.from(bundle.output.find((item) => item.type === 'chunk').code).toString('base64')}`);
})();

test('the compact summary and area chart expose detailed outcomes and counts', async () => {
  const { Summary, OutcomeChart } = await components;
  const summary = renderToStaticMarkup(createElement(Summary, { summary: sample.summary }));
  const chart = renderToStaticMarkup(createElement(OutcomeChart, { data: sample }));
  assert.match(summary, /2,486/);
  assert.match(summary, /89.1%/);
  assert.match(chart, /Builds over time/);
  assert.match(chart, /Integration error/);
  assert.match(chart, /Drill into hours/);
  assert.doesNotMatch(chart, /NaN|Infinity|undefined/);
});

test('daily buckets keep their UTC calendar identity in a negative local offset', async () => {
  const { OutcomeChart } = await components;
  const previous = process.env.TZ;
  process.env.TZ = 'America/Los_Angeles';
  try {
    const data = { ...sample, granularity: 'day', timeline: [{ time: '2026-12-08T00:00:00Z', total: 1, detailCounts: { success: 1 } }] };
    const chart = renderToStaticMarkup(createElement(OutcomeChart, { data }));
    assert.match(chart, /Daily · UTC day buckets/);
    assert.match(chart, />Dec 8<\/text>/);
    assert.doesNotMatch(chart, /Daily · Local/);
  } finally { if (previous === undefined) delete process.env.TZ; else process.env.TZ = previous; }
});

test('matching build links preserve tenant and exact build identity', async () => {
  const { BuildTable } = await components;
  const markup = renderToStaticMarkup(createElement(BuildTable, { data: sample, namespace: 'art-acm-tenant', label: 'Dec 8' }));
  assert.match(markup, /namespace=art-acm-tenant/);
  assert.match(markup, /record=/);
  assert.match(markup, /View build/);
});

test('pending-only statistics do not invent successful outcomes or timings', async () => {
  const { Summary } = await components;
  const summary = { ...sample.summary, successRate: null, medianSeconds: null, counts: { Success: 0, Failure: 0, Pending: 5, Cancelled: 0, Unknown: 0 } };
  const markup = renderToStaticMarkup(createElement(Summary, { summary }));
  assert.doesNotMatch(markup, /NaN|Infinity|undefined|100%/);
  assert.match(markup, /pending/);
});


test('component explorer ranks failures and links its details to exact build metadata', async () => {
  const entry = new URL('../src/BuildHealthComponents.jsx', import.meta.url).pathname;
  const bundle = await build({ configFile: false, logLevel: 'silent', plugins: [{
    name: 'components-health-render', enforce: 'pre',
    resolveId(id) {
      if (id === 'react') return { id: import.meta.resolve('react'), external: true };
      if (id === '@patternfly/react-core') return '\0component-pf';
    },
    load(id) { if (id === '\0component-pf') return 'export const Alert = () => null; export const Spinner = () => null;'; },
  }], build: { ssr: entry, write: false } });
  const module = await import(`data:text/javascript;base64,${Buffer.from(bundle.output.find((item) => item.type === 'chunk').code).toString('base64')}`);
  const markup = renderToStaticMarkup(createElement(module.default, { data: sample, namespace: 'art-acm-tenant', filters: {}, request: () => {} }));
  assert.match(markup, /registration-operator/);
  assert.match(markup, /Selected component/);
  assert.match(markup, /P95 duration/);
  assert.match(markup, /most failures first/);
  assert.doesNotMatch(markup, /NaN|Infinity|undefined/);
});


test('main filters include all build types and explicit outcomes', async () => {
  const { default: BuildHealth } = await components;
  const markup = renderToStaticMarkup(createElement(BuildHealth, { namespace: 'art-acm-tenant', request: () => {}, view: { healthSearch: 'build_type=bundle&outcome=pending' } }));
  assert.match(markup, /Build type/);
  assert.match(markup, />Image<|\/>Image/);
  assert.match(markup, /value="pending" selected=""/);
  assert.match(markup, /type="checkbox" checked=""/);
  const { BuildTable } = await components;
  const table = renderToStaticMarkup(createElement(BuildTable, { data: sample, namespace: 'art-acm-tenant', outcome: 'post_build_error' }));
  assert.match(table, /value="post_build_error" selected=""/);
  assert.match(table, /All outcomes/);
});


test('all accessible tenants exposes filters and aggregate build statistics', async () => {
  const { default: BuildHealth } = await components;
  const markup = renderToStaticMarkup(createElement(BuildHealth, { namespace: '', request: () => {} }));
  assert.match(markup, /All accessible tenants/);
  assert.match(markup, /All groups/);
  assert.doesNotMatch(markup, /Select a tenant above/);
});


test('lowercase canceled outcomes use the canonical cancelled label and style', async () => {
  const { BuildTable } = await components;
  const data = { ...sample, builds: [{ ...sample.builds[0], outcome: 'canceled' }] };
  const markup = renderToStaticMarkup(createElement(BuildTable, { data, namespace: 'art-acm-tenant' }));
  assert.match(markup, /bh-build-status bh-cancelled/);
  assert.match(markup, />Cancelled</);
  assert.doesNotMatch(markup, /bh-canceled|>canceled</);
});

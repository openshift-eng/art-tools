import assert from 'node:assert/strict';
import test from 'node:test';
import { build } from 'vite';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';

const bundle = await build({
  configFile: false, logLevel: 'silent',
  ssr: { noExternal: ['react'] },
  plugins: [{
    name: 'absolute-react', enforce: 'pre',
    resolveId(id) {
      if (id === 'react') return { id: import.meta.resolve('react'), external: true };
    },
  }],
  build: { ssr: new URL('../src/PipelineUsage.jsx', import.meta.url).pathname, write: false },
});
const code = bundle.output.find(output => output.type === 'chunk').code;
const { default: PipelineUsage, groupPipelineUsage, RunRequestUsage } = await import(`data:text/javascript;base64,${Buffer.from(code).toString('base64')}`);

const row = (namespace, usage, pods, extra = {}) => ({
  day: '2026-12-16', namespace, pipeline: 'release-from-fbc', runs: pods,
  averages: { cpu: { usage, pods, request: .1, requestPods: pods, limit: null, limitPods: 0, ...extra } },
});

test('all-tenant pipeline averages are weighted by sampled pods and keep CPU in cores', () => {
  const [pipeline] = groupPipelineUsage([row('tenant-a', 1, 1), row('tenant-b', 3, 3)], 'cpu');
  assert.equal(pipeline.usage, 2.5);
  assert.equal(pipeline.days[0].usage, 2.5);
  assert.equal(pipeline.days[0].request, .1);
  assert.equal(pipeline.days[0].limit, null);
  assert.equal(pipeline.tenants.size, 2);
  assert.equal(pipeline.pods, 4);
});

test('zero usage remains a sample and missing usage remains unavailable', () => {
  const [zero] = groupPipelineUsage([row('tenant-a', 0, 2)], 'cpu');
  assert.equal(zero.usage, 0);
  assert.equal(zero.pods, 2);
  const [missing] = groupPipelineUsage([row('tenant-a', null, 0)], 'cpu');
  assert.equal(missing.usage, null);
  assert.equal(missing.days[0].request, null);
});

test('a partially configured limit is omitted for the combined group', () => {
  const rows = [row('tenant-a', 1, 1, { limit: 4, limitPods: 1 }), row('tenant-b', 2, 1)];
  const [pipeline] = groupPipelineUsage(rows, 'cpu');
  assert.equal(pipeline.days[0].limit, null);
});

test('pipeline cards compare matching averages and identify each run dot', () => {
  const rows = [row('tenant-a', .13, 1)];
  const [pipeline] = groupPipelineUsage(rows, 'cpu');
  assert.equal(pipeline.request, .1);
  const markup = renderToStaticMarkup(createElement(PipelineUsage, {
    rows, resource: 'cpu', formatValue: value => value == null ? '—' : `${Math.round(value * 1000)} mCPU`,
    samples: [{ uid: 'failed-run', pipeline: 'release-from-fbc', name: 'release-from-fbc-123',
      namespace: 'tenant-a', completed: '2026-12-16T01:03:00Z', outcome: 'Failed', pods: 2,
      cpu: { usage: .13, pods: 1, request: .1 }, memory: { usage: 100, pods: 1 } }],
    onSelectPipeline: () => {}, onSelectRun: () => {},
  }));
  assert.match(markup, /Average CPU used/);
  assert.match(markup, /130% of request/);
  assert.match(markup, /30% above request on average/);
  assert.match(markup, /data-run-uid="failed-run"/);
  assert.match(markup, /release-from-fbc-123/);
});

test('a period with partially configured requests has no misleading comparison', () => {
  const [pipeline] = groupPipelineUsage([
    row('tenant-a', .1, 1), row('tenant-b', .3, 1, { request: null, requestPods: 0 }),
  ], 'cpu');
  assert.equal(pipeline.request, null);
});

test('run bars preserve zero and over-request peaks and distinguish missing data', () => {
  const render = value => renderToStaticMarkup(createElement(RunRequestUsage, { value, resource: 'cpu' }));
  assert.match(render(70), /70% used/);
  assert.match(render(70), /width:70%/);
  assert.match(render(0), /0% used/);
  assert.match(render(.3), /&lt;1% used/);
  assert.match(render(906), /906% used/);
  assert.match(render(906), /width:100%/);
  assert.match(render(906), /resource-bar-over/);
  assert.doesNotMatch(render(null), /% used|width:/);
  assert.doesNotMatch(render(undefined), /% used|width:/);
});

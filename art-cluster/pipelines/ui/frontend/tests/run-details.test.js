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
  build: { ssr: new URL('../src/ResourceUsage.jsx', import.meta.url).pathname, write: false },
});
const code = bundle.output.find(output => output.type === 'chunk').code;
const { ResourceDetail } = await import(`data:text/javascript;base64,${Buffer.from(code).toString('base64')}`);

const render = pods => renderToStaticMarkup(createElement(ResourceDetail, {
  detail: { uid: 'run-id', namespace: 'tenant', summary: { name: 'run-t68lc', pods: pods.map(pod => ({ containers: [], ...pod })) } },
  formatDate: () => 'today',
}));

test('older runs show a concise task label with separately disclosed identifiers', () => {
  const task = 'run-t68lc-oap-schedule-scan';
  const html = render([{ task, name: task + '-pod' }]);
  assert.match(html, /<strong>oap-schedule-scan<\/strong>/);
  assert.match(html, /<summary>Show identifiers<\/summary>/);
  assert.match(html, /<dt>TaskRun<\/dt><dd>run-t68lc-oap-schedule-scan<\/dd>/);
  assert.match(html, /<dt>Pod<\/dt><dd>run-t68lc-oap-schedule-scan-pod<\/dd>/);
  assert.match(html, /<option[^>]*>oap-schedule-scan<\/option>/);
});

test('repeated tasks keep distinct pod choices and absent task names have a fallback', () => {
  const html = render([{ pipelineTask: 'build', task: 'long-name', name: 'a' },
    { pipelineTask: 'build', task: 'long-name-retry', name: 'b' }, { name: 'only-pod' }]);
  assert.match(html, /<option[^>]*>build · Pod 1<\/option>/);
  assert.match(html, /<option[^>]*>build · Pod 2<\/option>/);
  assert.match(html, /<option[^>]*>only-pod<\/option>/);
});

test('pod timing and both peaks put their values above the bars', () => {
  const html = render([{
    name: 'build', startedAt: '2026-01-01T00:00:00Z', finishedAt: '2026-01-01T00:01:00Z',
    containers: [{ name: 'compile', cpu: 1, cpuRequest: 2, memory: 2 ** 29, memoryRequest: 2 ** 30 }],
  }]);
  const cells = [...html.matchAll(/<td class="resource-(?:timeline-window|pod-metric)[^"]*">([\s\S]*?)<\/td>/g)];
  assert.equal(cells.length, 3);
  for (const [, cell] of cells) {
    assert.match(cell, /^<span>.*?<\/span><div class="resource-window-track"/);
  }
});

const peakCell = (containers, resource = 'cpu') => {
  const html = render([{ name: 'build', containers }]);
  return html.split(`class="resource-pod-metric resource-${resource}">`)[1].split('</td>')[0];
};

test('a single pod compares each peak with the request and limit of the step that reached it', () => {
  const steps = [
    { name: 'compile', cpu: 3, cpuRequest: 4, cpuLimit: 8, memory: 256 * 2 ** 20, memoryRequest: 128 * 2 ** 20 },
    { name: 'publish', cpu: 1, cpuRequest: 0.1, memory: 3 * 2 ** 30, memoryRequest: 2 ** 30, memoryLimit: 4 * 2 ** 30 },
  ];
  const cpu = peakCell(steps);
  assert.match(cpu, /3.00 cores · 75% of request/);
  assert.match(cpu, /peak-normal" style="width:37.5%"/);
  assert.match(cpu, /peak-request" style="left:50%"/);
  assert.match(cpu, /peak-limit" style="left:100%"/);
  assert.match(cpu, /Request 4.00 cores · Limit 8.00 cores/);
  const memory = peakCell(steps, 'memory');
  assert.match(memory, /3.00 GiB · 300% of request/);
  assert.match(memory, /peak-over" style="width:75%"/);
  assert.match(memory, /Request 1.00 GiB · Limit 4.00 GiB/);
});

test('peak colors use the request thresholds and the limit stays on scale during a burst', () => {
  for (const [cpu, band] of [[0, 'normal'], [0.79, 'normal'], [0.8, 'near'], [1, 'near'], [1.01, 'over']]) {
    const cell = peakCell([{ name: 'step', cpu, cpuRequest: 1 }]);
    assert.ok(cell.includes(`peak-${band}`));
    assert.doesNotMatch(cell, /peak-limit/);
    assert.match(cell, /No limit/);
    if (cpu === 0) assert.match(cell, /0% of request.*width:0%/);
  }
  const burst = peakCell([{ name: 'step', cpu: 4, cpuRequest: 1, cpuLimit: 2 }]);
  assert.match(burst, /400% of request.*peak-request" style="left:25%".*peak-limit" style="left:50%"/);
  const equal = peakCell([{ name: 'step', cpu: 0.005, cpuRequest: 1, cpuLimit: 1 }]);
  assert.match(equal, /&lt;1% of request/);
  assert.match(equal, /peak-limit" style="left:100%"/);
  assert.doesNotMatch(equal, /peak-request"/);
});

test('missing measurements and absent or zero requests never imply zero usage or a full bar', () => {
  for (const cpuRequest of [0, null, undefined]) {
    const cell = peakCell([{ name: 'step', cpu: 1.5, cpuRequest, cpuLimit: 3 }]);
    assert.match(cell, /1.50 cores · No request/);
    assert.doesNotMatch(cell, /% of request|NaN|Infinity/);
    assert.match(cell, /peak-limit" style="left:100%"/);
  }
  assert.doesNotMatch(peakCell([{ name: 'step', cpu: 1 }]), /resource-window-track/);
  assert.doesNotMatch(peakCell([{ name: 'step', cpuRequest: 2 }]), /resource-window-track|% of request/);
});

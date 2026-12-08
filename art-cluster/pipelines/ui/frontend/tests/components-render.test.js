import assert from 'node:assert/strict';
import test from 'node:test';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { build } from 'vite';

async function loadComponents() {
  const bundle = await build({
    configFile: false, logLevel: 'silent',
    ssr: { noExternal: ['react', '@patternfly/react-core'] },
    plugins: [{
      name: 'component-render-test', enforce: 'pre',
      resolveId(id) {
        if (id === 'react') return { id: import.meta.resolve('react'), external: true };
        if (id === '@patternfly/react-core') return '\0alert-stub';
      },
      load(id) {
        if (id === '\0alert-stub') return 'import React from "react"; export const Alert = ({ title, children }) => React.createElement("div", { role: "alert" }, title, children);';
      },
    }],
    build: { ssr: new URL('../src/Components.jsx', import.meta.url).pathname, write: false },
  });
  const code = bundle.output.find((output) => output.type === 'chunk').code;
  return (await import(`data:text/javascript;base64,${Buffer.from(code).toString('base64')}`)).default;
}

const loaded = loadComponents();
const check = (kind, status, extra = {}) => ({ kind, name: kind === 'release' ? 'Release' : 'Conforma', blocking: true, status, ...extra });
const component = (extra = {}) => ({ id: 'operator', name: 'operator', type: 'image', status: 'Succeeded', resultStatus: 'Succeeded', releaseRequired: false, checksRecorded: true, checks: [], pipelineRuns: [], ...extra });
async function render(components, reporting = {}) {
  return renderToStaticMarkup(createElement(await loaded, {
    Status: ({ value }) => createElement('span', null, value),
    run: { components, componentReporting: { available: true, ...reporting } },
  }));
}

test('attempt zero is preserved and missing attempt numbers are not invented', async () => {
  const history = (attempt) => [component({ pipelineRuns: [{ name: 'build', attempt, status: 'Succeeded' }] })];
  assert.match(await render(history(0)), /<strong>Attempt 0<\/strong>/);
  assert.match(await render(history(1)), /<strong>Attempt 1<\/strong>/);
  assert.doesNotMatch(await render(history(null)), /Attempt /);
  assert.doesNotMatch(await render(history(undefined)), /Attempt /);
  assert.match(await render(history(1)), /<option value="Has failed attempts">Has failed attempts<\/option>/);
});

test('stages are sequential, retain real links and reasons, and omit custom ITS', async () => {
  const checks = [check('conforma', 'Failed', { url: 'https://konflux.example/ec', reason: 'Policy rejected' }),
    { kind: 'custom', name: 'existing-custom-scenario', blocking: false, status: 'Skipped' },
    check('release', 'Skipped')];
  const html = await render([component({ checks, resultStatus: 'Failed', pipelineRuns: [{ name: 'build', status: 'Succeeded', checks, attempt: 1 }] }),
    component({ id: 'disabled', name: 'disabled' })]);
  assert(html.indexOf('Build →') < html.indexOf('Conforma ITS →'));
  assert(html.indexOf('Conforma ITS →') < html.indexOf('Base image release'));
  assert.match(html, /Failed at Conforma/);
  assert.match(html, /href="https:\/\/konflux.example\/ec" target="_blank" rel="noopener noreferrer"/);
  assert.match(html, /Policy rejected/);
  assert.match(html, /Not run/);
  assert.match(html, /Not enabled/);
  assert.match(html, /Not applicable/);
  assert.match(html, /role="group" aria-label="Conforma ITS: Failed"/);
  assert.doesNotMatch(html, /Custom ITS|existing-custom-scenario/);
});

test('release recovery shows the latest outcome and preserves failed attempt evidence', async () => {
  const failed = check('release', 'Failed', { reason: 'Managed release failed', url: 'https://konflux.example/releases/first' });
  const passed = check('release', 'Succeeded', { url: 'https://konflux.example/releases/retry' });
  const base = component({ name: 'base-rhel9', checks: [passed], pipelineRuns: [
    { name: 'first', attempt: 1, status: 'Succeeded', checks: [failed] },
    { name: 'retry', attempt: 2, status: 'Succeeded', checks: [passed] },
  ] });
  const html = await render([base]);
  const current = html.split('<details class="component-attempts">')[0];
  assert.match(current, /Succeeded after retry/);
  assert.doesNotMatch(current, /Managed release failed|Failed at release/);
  assert.match(html, /2 attempts/);
  assert(html.indexOf('<strong>Attempt 2</strong>') < html.indexOf('<strong>Attempt 1</strong>'));
  assert.match(html, /Managed release failed/);
  assert.match(html, /href="https:\/\/konflux.example\/releases\/first"/);
  assert.match(html, /href="https:\/\/konflux.example\/releases\/retry"/);
  assert.match(await render([{ ...base, resultStatus: 'Failed', checks: [failed] }]), /Failed at release/);
});

test('blocked dependencies point to their parent and have no invented build', async () => {
  const release = check('release', 'Failed');
  const base = component({ id: 'base', name: 'base-rhel9', resultStatus: 'Failed', checks: [release] });
  const child = component({ id: 'child', name: 'alertmanager', status: 'Failed', resultStatus: 'Failed', blockedBy: ['base-rhel9'] });
  const html = await render([child, base]);
  assert(html.indexOf('data-component="base-rhel9"') < html.indexOf('data-component="alertmanager"'));
  assert.match(html, /Blocked/);
  assert.match(html, /class="component-parent-link">base-rhel9<\/button>/);
  assert.match(html, /Build: Not run/);
  assert.match(html, /No build PipelineRun triggered/);
});

test('preparation failure preserves prior builds without presenting them as current', async () => {
  const html = await render([component({ status: 'Failed', resultStatus: 'Failed', currentAttemptRecorded: true, currentAttempt: null,
    reason: 'Preparation failed', pipelineRuns: [{ name: 'older-success', attempt: 1, status: 'Succeeded' }] })]);
  assert.match(html, /Build: Not started/);
  assert.match(html, /No new build/);
  assert.match(html, /Earlier builds/);
  assert.match(html, /older-success/);
  assert.doesNotMatch(html, /<small>Latest<\/small>/);
});

test('missing results and empty reports retain uncertainty', async () => {
  const html = await render([component({ checksRecorded: false }), component({ id: 'checking', checks: [check('conforma', 'Unknown')], resultStatus: 'Unknown' })], { partial: true });
  assert.match(html, /Some build or check results were not recorded/);
  assert.match(html, /Check results were not recorded/);
  assert.match(html, /Conforma ITS: Not recorded/);
  assert.match(html, /Conforma ITS: Unknown/);
  assert.match(await render([], { available: false }), /Component build results were not recorded for this run/);
  assert.match(await render([]), /Waiting for component selection/);
});

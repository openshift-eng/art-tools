import assert from 'node:assert/strict';
import test from 'node:test';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { build } from 'vite';

const bundle = await build({
  configFile: false, logLevel: 'silent',
  plugins: [{
    name: 'compact-alert-render', enforce: 'pre',
    resolveId(id) { if (id === 'react') return { id: import.meta.resolve('react'), external: true }; },
  }],
  build: { ssr: new URL('../src/CompactAlert.jsx', import.meta.url).pathname, write: false },
});
const code = bundle.output.find((output) => output.type === 'chunk').code;
const { default: CompactAlert } = await import(`data:text/javascript;base64,${Buffer.from(code).toString('base64')}`);
const render = (props, children) => renderToStaticMarkup(createElement(CompactAlert, props, children));

test('severity is communicated by an icon, accessible text, and the appropriate announcement role', () => {
  for (const [variant, label, role] of [
    ['danger', 'Error', 'alert'], ['warning', 'Warning', 'status'],
    ['info', 'Information', 'status'], ['success', 'Success', 'status'],
  ]) {
    const html = render({ variant, title: 'Service update' });
    assert.match(html, new RegExp(`compact-alert-${variant}`));
    assert.match(html, new RegExp(`role="${role}"`));
    assert.match(html, new RegExp(`compact-alert-severity">${label}: `));
    assert.match(html, /<svg[^>]*aria-hidden="true"/);
    assert.doesNotMatch(html, /pf-v6-c-alert|compact-alert-actions|compact-alert-description/);
  }
});

test('retry actions and expandable details remain available beside the message', () => {
  const action = createElement('button', { type: 'button', disabled: true }, 'Retry');
  const details = createElement('details', null,
    createElement('summary', null, 'Details'), createElement('p', null, 'Your filters are preserved.'));
  const html = render({ variant: 'danger', title: 'Build outcomes unavailable', actionLinks: action, className: 'notice' }, details);
  assert.match(html, /compact-alert-danger notice/);
  assert.match(html, /compact-alert-title">Build outcomes unavailable/);
  assert.match(html, /<details><summary>Details<\/summary>/);
  assert.match(html, /Your filters are preserved/);
  assert.match(html, /compact-alert-actions"><button type="button" disabled="">Retry<\/button>/);
});

test('global announcements can retain their region label and rich content', () => {
  const title = createElement('span', { 'aria-live': 'polite' }, 'An active incident');
  const action = createElement('a', { href: '/#/incidents' }, 'View incident');
  const html = render({ variant: 'warning', title, role: 'region', 'aria-label': 'Active incident announcements', actionLinks: action });
  assert.match(html, /aria-label="Active incident announcements"/);
  assert.match(html, /role="region"/);
  assert.match(html, /aria-live="polite">An active incident/);
  assert.match(html, /href="\/#\/incidents">View incident/);
});

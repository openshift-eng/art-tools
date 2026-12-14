import assert from 'node:assert/strict';
import test from 'node:test';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { build } from 'vite';
import { parseHash, viewHref, withTenantFilter } from '../src/navigation.js';
import { initialTenantView } from '../src/preferences.js';

const loaded = build({
  configFile: false,
  logLevel: 'silent',
  ssr: { noExternal: ['react'] },
  plugins: [{
    name: 'tenant-selector-render-test',
    enforce: 'pre',
    resolveId(id) {
      if (id === 'react') return { id: import.meta.resolve('react'), external: true };
    },
  }],
  build: { ssr: new URL('../src/TenantSelector.jsx', import.meta.url).pathname, write: false },
}).then(async (bundle) => {
  const code = bundle.output.find((output) => output.type === 'chunk').code;
  return (await import(`data:text/javascript;base64,${Buffer.from(code).toString('base64')}`)).default;
});

test('loading and zero-tenant states never offer an aggregate tenant choice', async () => {
  const TenantSelector = await loaded;
  for (const [namespaces, label] of [[null, 'Loading tenants…'], [[], 'No accessible tenants']]) {
    const markup = renderToStaticMarkup(createElement(TenantSelector, { namespaces, namespace: '' }));
    assert.ok(markup.includes(label));
    assert.doesNotMatch(markup, /<select|<option|All accessible tenants/);
  }
});

test('single-tenant users see their tenant name without a dropdown', async () => {
  const TenantSelector = await loaded;
  const markup = renderToStaticMarkup(createElement(TenantSelector, { namespaces: ['art-acm-tenant'], namespace: 'art-acm-tenant' }));
  assert.match(markup, /aria-label="Current tenant">art-acm-tenant<\/span>/);
  assert.doesNotMatch(markup, /<select|<option|All accessible tenants/);
});

test('failed tenant discovery does not leave a loading label or offer all tenants', async () => {
  const TenantSelector = await loaded;
  const markup = renderToStaticMarkup(createElement(TenantSelector, { namespaces: null, namespace: '', error: 'Network error' }));
  assert.match(markup, /Tenants unavailable/);
  assert.doesNotMatch(markup, /Loading|<select|All accessible tenants/);
});

test('multiple tenants retain the aggregate choice and the selected tenant', async () => {
  const TenantSelector = await loaded;
  for (const namespace of ['', 'art-quay-tenant']) {
    const markup = renderToStaticMarkup(createElement(TenantSelector, { namespaces: ['art-acm-tenant', 'art-quay-tenant'], namespace, onChange() {} }));
    assert.match(markup, /<select[^>]*aria-label="Namespace"/);
    assert.match(markup, /All accessible tenants/);
    assert.match(markup, /art-acm-tenant/);
    assert.match(markup, /art-quay-tenant/);
    assert.ok(markup.includes(`<option value="${namespace}" selected="">`));
  }
});

test('multiple-tenant selection stays disabled until startup finishes', async () => {
  const TenantSelector = await loaded;
  const markup = renderToStaticMarkup(createElement(TenantSelector, { namespaces: ['art-acm-tenant', 'art-quay-tenant'], namespace: '', disabled: true }));
  assert.match(markup, /<select[^>]*disabled=""/);
});

test('single-tenant default normalizes saved URLs without losing page or archived run identity', () => {
  const hashes = [
    '#/pipelines', '#/runs', '#/cronjobs', '#/health', '#/release-status', '#/incidents',
    '#/build-history?search=operator&record=record-1&type=bundle',
    '#/cronjob/art-acm-tenant/scan',
    '#/pipeline/art-acm-tenant/build?tab=runs',
    '#/run/art-acm-tenant/build-1?uid=archived-uid&tab=logs',
  ];
  for (const hash of hashes) {
    for (const suffix of ['', `${hash.includes('?') ? '&' : '?'}namespace=old-tenant`]) {
      const original = parseHash(`${hash}${suffix}`);
      const normalized = withTenantFilter(original, ['art-acm-tenant']);
      assert.deepEqual(normalized, { ...original, filterNamespace: 'art-acm-tenant' });
      assert.deepEqual(parseHash(viewHref(normalized)), normalized);
      assert.strictEqual(withTenantFilter(normalized, ['art-acm-tenant']), normalized);
      assert.notEqual(original.filterNamespace, normalized.filterNamespace);
    }
  }
});

test('loading, zero tenants, and multi-tenant users preserve the requested filter', () => {
  for (const filterNamespace of ['', 'art-quay-tenant']) {
    const view = { kind: 'runs', filterNamespace };
    for (const namespaces of [null, [], ['art-acm-tenant', 'art-quay-tenant']]) {
      assert.strictEqual(withTenantFilter(view, namespaces), view);
    }
  }
});

test('tenant filtering integrates with saved default preferences', () => {
  const multiple = ['art-acm-tenant', 'art-quay-tenant'];
  for (const preferred of ['', 'art-quay-tenant']) {
    const resolved = initialTenantView('', preferred, multiple);
    assert.equal(withTenantFilter(resolved.view, multiple).filterNamespace, preferred);
  }
  const single = ['art-acm-tenant'];
  for (const preferred of ['', 'art-acm-tenant', 'removed-tenant']) {
    const resolved = initialTenantView('', preferred, single);
    assert.equal(withTenantFilter(resolved.view, single).filterNamespace, 'art-acm-tenant');
    assert.equal(resolved.unavailable, preferred === 'removed-tenant');
  }
});

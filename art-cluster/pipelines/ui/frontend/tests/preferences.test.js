import assert from 'node:assert/strict';
import test from 'node:test';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { build } from 'vite';
import { initialTenantView, preferenceKey, readDefaultTenant, saveDefaultTenant } from '../src/preferences.js';
import { parseHash, viewHref } from '../src/navigation.js';

function storage() {
  const values = new Map();
  return { getItem: (key) => values.get(key), setItem: (key, value) => values.set(key, value) };
}

test('default is versioned and isolated by user and cluster', () => {
  const store = storage();
  saveDefaultTenant(store, 'alice', 'cluster-one', 'tenant-a');
  assert.equal(readDefaultTenant(store, 'alice', 'cluster-one'), 'tenant-a');
  assert.equal(readDefaultTenant(store, 'bob', 'cluster-one'), '');
  assert.equal(readDefaultTenant(store, 'alice', 'cluster-two'), '');
  saveDefaultTenant(store, 'alice', 'cluster-one', '');
  assert.equal(readDefaultTenant(store, 'alice', 'cluster-one'), '');
});

test('malformed, future-version and unavailable storage cannot break startup', () => {
  const store = storage();
  for (const raw of ['broken', 'null', '[]', '{"version":2,"defaultTenant":"a"}', '{"version":1,"defaultTenant":false}']) {
    store.setItem(preferenceKey('alice', 'cluster'), raw);
    assert.equal(readDefaultTenant(store, 'alice', 'cluster'), '');
  }
  const blocked = { getItem() { throw new Error('Blocked'); }, setItem() { throw new Error('Blocked'); } };
  assert.equal(readDefaultTenant(blocked, 'alice', 'cluster'), '');
  assert.throws(() => saveDefaultTenant(blocked, 'alice', 'cluster', 'tenant-a'), /Blocked/);
});

test('the landing page and Pipelines without a tenant filter use the saved default', () => {
  for (const hash of ['', '#', '#/', '#/pipelines', '#/pipelines?']) {
    assert.deepEqual(initialTenantView(hash, 'tenant-a', ['tenant-a']), {
      view: { kind: 'pipelines', filterNamespace: 'tenant-a' }, unavailable: false,
    });
  }
});

test('all explicit routes retain existing navigation behavior with or without a tenant', () => {
  for (const hash of [
    '#/pipelines?namespace=', '#/pipelines?namespace=tenant-b',
    '#/runs', '#/health', '#/cronjobs', '#/release-status', '#/incidents',
    '#/run/tenant-b/old-run?uid=archived&tab=logs&custom=value',
    '#/pipeline/tenant-b/build?tab=runs', '#/cronjob/tenant-b/job', '#/unknown',
  ]) {
    for (const preferred of ['tenant-a', 'removed-tenant']) {
      assert.deepEqual(initialTenantView(hash, preferred, ['tenant-a', 'tenant-b']), {
        view: parseHash(hash), unavailable: false,
      });
    }
  }
  assert.equal(viewHref({ kind: 'pipelines', filterNamespace: '' }), '#/pipelines?namespace=');
  assert.equal(viewHref({ kind: 'runs', filterNamespace: 'tenant-b' }), '#/runs?namespace=tenant-b');
});

test('generated All links keep their explicit selection when reopened with a saved default', () => {
  const namespaces = ['tenant-a', 'tenant-b'];
  const allHref = viewHref({ kind: 'pipelines', filterNamespace: '' });
  assert.equal(allHref, '#/pipelines?namespace=');
  assert.equal(initialTenantView(allHref, 'tenant-a', namespaces).view.filterNamespace, '');
  const defaultHref = viewHref({ kind: 'pipelines' });
  assert.equal(defaultHref, '#/pipelines');
  assert.equal(initialTenantView(defaultHref, 'tenant-a', namespaces).view.filterNamespace, 'tenant-a');
});

test('removed access falls back on the landing page and unfiltered Pipelines', () => {
  for (const hash of ['', '#/pipelines']) {
    assert.deepEqual(initialTenantView(hash, 'removed-tenant', ['tenant-b']), {
      view: { kind: 'pipelines', filterNamespace: '' }, unavailable: true,
    });
  }
  assert.deepEqual(initialTenantView('#/runs', 'removed-tenant', ['tenant-b']), {
    view: parseHash('#/runs'), unavailable: false,
  });
});

test('Preferences offers all tenants only to multi-tenant users', async () => {
  const bundle = await build({
    configFile: false, logLevel: 'silent',
    plugins: [{ name: 'external-react', enforce: 'pre', resolveId(id) { if (id === 'react') return { id: import.meta.resolve('react'), external: true }; } }],
    build: { ssr: new URL('../src/UserPreferences.jsx', import.meta.url).pathname, write: false },
  });
  const code = bundle.output.find((item) => item.type === 'chunk').code;
  const { PreferencesDialog } = await import(`data:text/javascript;base64,${Buffer.from(code).toString('base64')}`);
  const render = (namespaces, defaultTenant = '') => renderToStaticMarkup(createElement(PreferencesDialog, { namespaces, defaultTenant, user: 'alice', cluster: 'cluster' }));
  for (const defaultTenant of ['', 'removed-tenant', 'art-acm-tenant']) {
    const single = render(['art-acm-tenant'], defaultTenant);
    assert.match(single, /art-acm-tenant/);
    assert.doesNotMatch(single, /<select[^>]+aria-labelledby="default-tenant-label"|All accessible tenants|disabled=""/);
  }
  const multiple = render(['art-acm-tenant', 'art-quay-tenant'], 'art-quay-tenant');
  assert.doesNotMatch(multiple, /default-tenant-hint|preferences-description|Your links still take priority|Saved for your account/);
  assert.match(multiple, /All accessible tenants/);
  assert.match(multiple, /value="art-quay-tenant" selected=""/);
  const none = render([]);
  assert.match(none, /No accessible tenants/);
  assert.match(none, /disabled="">Save preferences/);
  assert.doesNotMatch(none, /<select[^>]+aria-labelledby="default-tenant-label"|All accessible tenants/);
  const loading = renderToStaticMarkup(createElement(PreferencesDialog, { namespaces: [], defaultTenant: '', loading: true }));
  assert.match(loading, /Loading tenants…/);
  assert.match(loading, /disabled="">Save preferences/);
  assert.doesNotMatch(loading, /No accessible tenants|All accessible tenants/);
  assert.match(multiple, /Time display/);
  assert.match(multiple, /UTC · Coordinated Universal Time/);
  assert.match(multiple, /Timestamps include relative ages/);
});

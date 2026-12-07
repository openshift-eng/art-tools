import assert from 'node:assert/strict';
import test from 'node:test';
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

test('landing pages use a saved accessible default and preserve the requested page', () => {
  for (const route of ['', '#/pipelines', '#/runs', '#/health']) {
    const result = initialTenantView(route, 'tenant-a', ['tenant-a']);
    assert.equal(result.view.filterNamespace, 'tenant-a');
    assert.equal(result.view.kind, parseHash(route).kind);
    assert.equal(result.unavailable, false);
  }
});

test('explicit tenant and explicit all-tenants links override the saved default', () => {
  for (const filterNamespace of ['', 'tenant-b']) {
    const hash = viewHref({ kind: 'pipelines', filterNamespace });
    assert.ok(hash.includes('namespace='));
    assert.equal(initialTenantView(hash, 'tenant-a', ['tenant-a', 'tenant-b']).view.filterNamespace, filterNamespace);
  }
});

test('resource links retain identity and take priority over defaults', () => {
  const { view } = initialTenantView('#/run/tenant-b/old-run?uid=archived&tab=logs', 'tenant-a', ['tenant-a', 'tenant-b']);
  assert.equal(view.namespace, 'tenant-b');
  assert.equal(view.filterNamespace, 'tenant-b');
  assert.equal(view.name, 'old-run');
  assert.equal(view.uid, 'archived');
  assert.equal(view.tab, 'logs');
  assert.equal(initialTenantView('#/cronjob/tenant-b/job', 'tenant-a', []).view.namespace, 'tenant-b');
});

test('removed access falls back without rewriting explicit links', () => {
  const result = initialTenantView('#/pipelines', 'removed-tenant', ['tenant-b']);
  assert.equal(result.unavailable, true);
  assert.equal(result.view.filterNamespace, '');
  assert.equal(initialTenantView('#/pipelines?namespace=tenant-b', 'removed-tenant', ['tenant-b']).view.filterNamespace, 'tenant-b');
});

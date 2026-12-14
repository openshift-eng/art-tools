import assert from 'node:assert/strict';
import test from 'node:test';
import { dateTimeInput, dateTimeInputUtc, formatTime, formatRelativeTime, timezoneName } from '../src/timeUtils.js';
import { matchesArchitecture, sortBuilds, sortTenantNamespaces } from '../src/konfluxActivityUtils.js';

test('live tenants sort by descending active builds with unavailable tenants after idle tenants', () => {
  const namespaces = ['small', 'unknown', 'idle', 'large', 'denied'];
  const tenants = [
    { artNamespace: 'small', active: 7, available: true },
    { artNamespace: 'idle', active: 0, available: true },
    { artNamespace: 'large', active: 100, available: true },
    { artNamespace: 'denied', active: 999, available: false },
  ];
  assert.deepEqual(sortTenantNamespaces(namespaces, tenants), ['large', 'small', 'idle', 'denied', 'unknown']);
  assert.deepEqual(namespaces, ['small', 'unknown', 'idle', 'large', 'denied']);
  tenants[0].active = 101;
  assert.equal(sortTenantNamespaces(namespaces, tenants)[0], 'small');
});

test('architecture filters distinguish an exact single target from mixed targets and missing metadata', () => {
  const single = { architectures: ['x86_64'] };
  const mixed = { architectures: ['x86_64', 'ppc64le'] };
  assert(matchesArchitecture(single, 'x86-only'));
  assert(!matchesArchitecture(mixed, 'x86-only'));
  assert(matchesArchitecture(mixed, 'multi'));
  assert(matchesArchitecture(mixed, 'ppc64le'));
  assert(!matchesArchitecture(mixed, 'arm64'));
  assert(matchesArchitecture({}, 'unknown'));
  assert(!matchesArchitecture({}, 'x86-only'));
});

test('priority sorting follows Konflux P1 highest through P10 lowest and keeps unknown priorities last', () => {
  const builds = [10, null, 2, 1].map((priority) => ({ priority, name: String(priority), created: '2026-12-10T01:00:00Z' }));
  assert.deepEqual(sortBuilds(builds, 'priority-high').map((b) => b.priority), [1, 2, 10, null]);
  assert.deepEqual(sortBuilds(builds, 'priority-low').map((b) => b.priority), [10, 2, 1, null]);
});

test('time sorting uses creation instants and does not mix elapsed run time with queue age', () => {
  const builds = [{ name: 'new', created: '2026-12-10T02:00:00Z', ageSeconds: 9999 }, { name: 'old', created: '2026-12-10T01:00:00Z', ageSeconds: 1 }, { name: 'missing', created: null }];
  assert.deepEqual(sortBuilds(builds, 'oldest').map((b) => b.name), ['old', 'new', 'missing']);
  assert.deepEqual(sortBuilds(builds, 'newest').map((b) => b.name), ['new', 'old', 'missing']);
});

test('UTC/local date inputs round-trip the same query instant across DST offsets', () => {
  const previous = process.env.TZ;
  process.env.TZ = 'America/New_York';
  try {
    for (const value of ['2026-12-10T02:15:00Z', '2026-07-10T02:15:00Z', '2026-03-08T07:30:00Z']) {
      for (const timezone of ['local', 'UTC']) assert.equal(dateTimeInputUtc(dateTimeInput(value, timezone), timezone), value.slice(0, 16));
    }
    assert.equal(dateTimeInput('2026-12-10T02:15:00Z', 'local'), '2026-12-09T21:15');
    assert.notEqual(timezoneName('2026-12-10T02:15:00Z', 'local'), timezoneName('2026-07-10T02:15:00Z', 'local'));
    assert.equal(timezoneName('2026-12-10T02:15:00Z', 'UTC'), 'UTC');
    assert.notEqual(formatTime('2026-12-10T02:15:00Z', 'UTC'), formatTime('2026-12-10T02:15:00Z', 'local'));
  } finally { if (previous === undefined) delete process.env.TZ; else process.env.TZ = previous; }
});

test('relative timestamps report elapsed time independently of the display zone', () => {
  const now = Date.parse('2026-12-10T04:00:00Z');
  assert.equal(formatRelativeTime('2026-12-10T02:00:00Z', now), new Intl.RelativeTimeFormat(undefined, { numeric: 'always' }).format(-2, 'hour'));
  assert.equal(formatTime('invalid'), '—');
  assert.equal(dateTimeInputUtc('invalid'), '');
});


test('editing a repeated local hour preserves its original DST occurrence', () => {
  const previous = process.env.TZ;
  process.env.TZ = 'America/New_York';
  try {
    for (const [original, expected] of [['2026-11-01T05:30:00Z', '2026-11-01T05:31'], ['2026-11-01T06:30:00Z', '2026-11-01T06:31']]) {
      assert.equal(dateTimeInput(original, 'local'), '2026-11-01T01:30');
      assert.equal(dateTimeInputUtc('2026-11-01T01:31', 'local', original), expected);
    }
    assert.equal(dateTimeInputUtc('2026-12-10T01:31', 'local', '2026-07-10T05:30:00Z'), '2026-12-10T06:31');
    assert.equal(dateTimeInputUtc('2026-11-01T06:31', 'UTC', '2026-11-01T05:30:00Z'), '2026-11-01T06:31');
    assert.equal(dateTimeInputUtc('2026-11-01T01:31', 'local'), '2026-11-01T05:31');
  } finally { if (previous === undefined) delete process.env.TZ; else process.env.TZ = previous; }
});

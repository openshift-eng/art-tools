import assert from 'node:assert/strict';
import test from 'node:test';
import { areaGeometry, bucketRange, duration, queryParams, readFilters, readRange, viewSearch } from '../src/buildHealthUtils.js';
import { parseHash, viewHref } from '../src/navigation.js';

test('chart positions respect elapsed time and contain no invalid geometry for empty data', () => {
  const timeline = [0, 1, 4].map((hour) => ({ time: new Date(hour * 3600000).toISOString(), detailCounts: { success: 3, pending: 1 } }));
  const geometry = areaGeometry(timeline, ['success', 'pending'], 400, 100);
  assert.deepEqual(geometry.x, [0, 100, 400]);
  assert.equal(geometry.ceiling, 4);
  assert.doesNotMatch(JSON.stringify(areaGeometry([], [])), /NaN|Infinity/);
  assert.doesNotMatch(geometry.areas[1].path, /NaN|Infinity/);
});

test('drill-down clamps partial first and last intervals to the selected window', () => {
  const data = { after: '2026-12-08T10:30:00Z', before: '2026-12-08T11:15:00Z', granularity: 'hour' };
  assert.deepEqual(bucketRange({ time: '2026-12-08T10:00:00Z' }, data), { after: '2026-12-08T10:30:00.000Z', before: '2026-12-08T11:00:00.000Z', bucket: 'hour' });
  assert.equal(bucketRange({ time: '2026-12-08T11:00:00Z' }, data).before, '2026-12-08T11:15:00.000Z');
});

test('filters, tenant and zoom bounds survive shared links without dropping outcome', () => {
  const filters = readFilters('group=acm-5.0&outcome=its_error&name=operator*&engine=brew');
  const params = queryParams('art-acm-tenant', filters, { after: '2026-12-08T00:00:00Z', before: '2026-12-09T00:00:00Z', bucket: 'hour' }, 2);
  const view = { kind: 'build-health', filterNamespace: 'art-acm-tenant', healthSearch: params.toString() };
  assert.deepEqual(parseHash(viewHref(view)), view);
  assert.equal(params.get('page'), '2');
  assert.equal(params.get('outcome'), 'its_error');
  assert.equal(params.has('engine'), false);
  assert.equal('engine' in filters, false);
});

test('duration rounding never produces sixty minutes after the hour', () => {
  assert.equal(duration(7199), '2h 0m');
  assert.equal(duration(null), '—');
});


test('multiple build types survive sharing, pagination and exact component drilling', () => {
  const filters = readFilters('build_type=image&build_type=bundle&build_type=image&outcome=pending');
  assert.deepEqual(filters.build_type, ['image', 'bundle']);
  const params = queryParams('art-acm-tenant', filters, null, 3);
  assert.deepEqual(params.getAll('build_type'), ['image', 'bundle']);
  assert.equal(params.get('outcome'), 'pending');
  assert.equal(params.get('page'), '3');
  const detail = queryParams('art-acm-tenant', { ...filters, build_type: ['bundle'], component: 'operator' });
  assert.deepEqual(detail.getAll('build_type'), ['bundle']);
  assert.equal(detail.get('component'), 'operator');
  assert.equal(detail.get('outcome'), 'pending');
  assert.deepEqual(readFilters('build_type=all').build_type, []);
  assert.equal(queryParams('art-acm-tenant', readFilters()).has('build_type'), false);
});


test('shared drilldowns preserve the overview interval separately from hourly API requests', () => {
  const range = { after: '2026-12-08T00:00:00Z', before: '2026-12-09T00:00:00Z', bucket: 'hour' };
  for (const bucket of ['auto', 'day']) {
    const filters = { ...readFilters('outcome=pending&build_type=bundle'), bucket };
    const saved = viewSearch(filters, range, 'components');
    assert.equal(new URLSearchParams(saved).get('bucket'), bucket);
    assert.equal(new URLSearchParams(saved).get('tab'), 'components');
    assert.deepEqual(readRange(saved), range);
    assert.equal(queryParams('tenant', readFilters(saved), readRange(saved)).get('bucket'), 'hour');
    assert.equal(queryParams('tenant', readFilters(saved), null).get('bucket'), bucket);
    assert.equal(readFilters(saved).outcome, 'pending');
    assert.deepEqual(readFilters(saved).build_type, ['bundle']);
  }
  assert.equal(readRange(''), null);
  assert.equal(readFilters('bucket=hour').bucket, 'hour');
});

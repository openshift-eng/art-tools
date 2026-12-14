import assert from 'node:assert/strict';
import test from 'node:test';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { build } from 'vite';
import { matchesBuild, outcomeName, safeUrl, stageResults, wildcard } from '../src/buildHistoryUtils.js';
import { parseHash, viewHref } from '../src/navigation.js';

const record = { name: 'operator', group: 'acm-5.0', assembly: 'stream', outcome: 'post_build_error', type: 'image', record_id: 'id', source_repo: 'https://github.com/stolostron/operator', commitish: 'abcdef12', engine: 'konflux', hermetic: false, nvr: 'operator-5.0-1', start_time: '2026-12-07T10:00:00Z', end_time: '2026-12-07T10:30:00Z' };

test('history links retain tenant, filters and build identity', () => {
  const view = { kind: 'build-history', filterNamespace: 'art-acm-tenant', historySearch: 'name=operator*&outcome=Failure', recordId: 'record / one', buildType: 'bundle' };
  assert.deepEqual(parseHash(viewHref(view)), view);
  assert.deepEqual(parseHash(`${viewHref(view)}&logs=true`), view);
  assert.equal(parseHash('#/build-history?type=untrusted').buildType, 'image');
});

test('view filtering supports safe wildcards and all build criteria', () => {
  const params = new URLSearchParams({ name: 'oper*', group: 'acm-5.0', assembly: 'stream', engine: 'konflux', hermetic: 'false', outcome: 'Failure', source_repo: 'stolostron/*', commitish: 'abc', build_type: 'image', after: '2026-12-07T00:00:00Z', before: '2026-12-08T00:00:00Z' });
  assert(matchesBuild(record, params));
  assert(!matchesBuild({ ...record, group: 'logging-6.5' }, params));
  assert(!matchesBuild({ ...record, hermetic: true }, params));
  assert(!matchesBuild({ ...record, commitish: 'not-abcdef' }, params));
  assert(!matchesBuild({ ...record, end_time: '2026-12-09T00:00:00Z' }, params));
  assert(wildcard('a.b', 'a.b'));
  assert(!wildcard('acb', 'a.b'));
  assert(!wildcard('abc', '[a-z]+'));
});

test('outcomes accept current and historical spellings', () => {
  for (const value of ['BuildError', 'PostBuildError', 'ItsError', 'ReleaseError', 'build_error', 'failure', 'timeout']) assert.equal(outcomeName(value), 'Failure');
  assert.equal(outcomeName('success'), 'Success');
  assert.equal(outcomeName('cancelled'), 'Cancelled');
  assert.equal(outcomeName('pending'), 'Pending');
  assert.equal(outcomeName('not-a-status'), 'Unknown');
});

test('pipeline stages retain failure location without inventing downstream success', () => {
  const stages = stageResults({ ...record, build_pipeline_url: 'https://konflux.test/build', post_build_pipeline: 'https://konflux.test/post' });
  assert.deepEqual(stages.map(({ status }) => status), ['Succeeded', 'Failed', 'Not run']);
  assert.equal(stageResults({ outcome: 'post_build_error' }).find(({ name }) => name === 'Post-build').status, 'Failed');
  assert.deepEqual(stageResults({ outcome: 'failure', build_pipeline_url: 'https://konflux.test/build' }).map(({ status }) => status), ['Not recorded', 'Not recorded']);
});

test('recorded URLs reject executable schemes and credentials', () => {
  for (const value of ['javascript:alert(1)', 'data:text/html,test', 'https://user:token@example.test', '//example.test', null]) assert.equal(safeUrl(value), null);
  assert.equal(safeUrl('https://github.com/stolostron/operator'), 'https://github.com/stolostron/operator');
});

const loaded = build({
  configFile: false, logLevel: 'silent', ssr: { noExternal: ['react'] },
  plugins: [{ name: 'history-render', enforce: 'pre', resolveId(id) {
    if (id === 'react') return { id: import.meta.resolve('react'), external: true };
    if (id === '@patternfly/react-core') return '\0patternfly-stub';
  }, load(id) {
    if (id === '\0patternfly-stub') return 'import React from "react"; const Stub = ({children, title}) => React.createElement("div", null, title, children); export const Alert=Stub, Button=Stub, Label=Stub, Spinner=Stub, Title=Stub;';
  } }], build: { ssr: new URL('../src/BuildHistory.jsx', import.meta.url).pathname, write: false },
}).then((bundle) => import(`data:text/javascript;base64,${Buffer.from(bundle.output.find((output) => output.type === 'chunk').code).toString('base64')}`));

test('All accessible tenants exposes the scoped build search', async () => {
  const component = (await loaded).default;
  const html = renderToStaticMarkup(createElement(component, { namespace: '', view: {}, request: () => { throw new Error('must not fetch'); } }));
  assert.match(html, /All accessible tenants/);
  assert.doesNotMatch(html, /Select a tenant above/);
  assert.match(html, /BuildHistory/);
});

test('only configured groups can be selected for a tenant', async () => {
  const component = (await loaded).default;
  const html = renderToStaticMarkup(createElement(component, { namespace: 'art-acm-tenant', view: {}, request: () => {} }));
  assert.doesNotMatch(html, /All product groups|All groups/);
  assert.match(html, /No enabled groups/);
});

test('details render build fields safely in the existing theme', async () => {
  const { BuildRecord, BuildStages } = await loaded;
  const html = renderToStaticMarkup(createElement(BuildRecord, { build: { ...record, name: '<script>bad()</script>', image_pullspec: 'quay.io/example@sha256:123', installed_packages: ['test-1.0'] } }));
  assert.match(html, /&lt;script&gt;bad\(\)&lt;\/script&gt;/);
  assert.match(html, /quay.io\/example@sha256:123/);
  assert.match(html, /Installed packages/);
  assert.match(html, /test-1.0/);
  assert.match(renderToStaticMarkup(createElement(BuildStages, { build: { ...record, build_pipeline_url: 'javascript:bad()' } })), /Build/);
});

test('the LP sidebar exposes the seven common filters', async () => {
  const component = (await loaded).default;
  const html = renderToStaticMarkup(createElement(component, { namespace: 'art-acm-tenant', view: {}, request: () => {} }));
  for (const label of ['Group', 'Name', 'Assembly', 'Outcome', 'Build time', 'Build type', 'NVR']) assert.match(html, new RegExp(label));
  for (const label of ['Record ID', 'Image SHA', 'Source repository', 'Source commit', 'ART job URL', 'Engine']) assert.doesNotMatch(html, new RegExp(label));
  assert.doesNotMatch(html, /Konflux|Hermetic/);
  assert.match(html, /Last 24 hours/);
  assert.match(html, /Last 7 days/);
  assert.match(html, /Last 30 days/);
  assert.match(html, /Custom range/);
  assert.doesNotMatch(html, /datetime-local/);
});

test('removed filters and old engine settings do not silently constrain the simplified search', async () => {
  const { defaults, formParams } = await loaded;
  const form = defaults('group=acm-5.0&name=operator&assembly=stream&engine=both&hermetic=both&record_id=old&source_repo=old&nvr=old&build_type=fbc');
  const params = formParams({ ...form, image_sha_tag: 'old' });
  assert.equal(params.get('engine'), 'konflux');
  assert.equal(params.get('hermetic'), 'true');
  assert.equal(params.get('group'), 'acm-5.0');
  assert.equal(params.get('nvr'), 'old');
  assert.equal(params.get('build_type'), 'fbc');
  for (const key of ['record_id', 'source_repo', 'image_sha_tag']) assert(!params.has(key));
  assert.equal(form.period, '7d');
});

test('ART members get advanced filters without Record ID or Engine controls', async () => {
  const component = (await loaded).default;
  const html = renderToStaticMarkup(createElement(component, { namespace: '', view: {}, isArtMember: true, request: () => {} }));
  for (const label of ['Group', 'NVR', 'Build type', 'Hermetic', 'Image SHA', 'Source repository', 'Source commit', 'ART job URL']) assert.match(html, new RegExp(label));
  assert.doesNotMatch(html, /Record ID|Engine/);
});

test('ART search fields round-trip while LP shared links retain only their available criteria', async () => {
  const { defaults, formParams } = await loaded;
  const search = new URLSearchParams({ group: 'logging-6.8', nvr: 'operator-*', build_type: 'bundle', hermetic: 'both', source_repo: 'https://github.com/openshift/*', commitish: 'abc123', image_sha_tag: 'sha256:abc', art_job_url: 'https://art.example/run', engine: 'both', record_id: 'hidden' }).toString();
  const art = formParams(defaults(search, true), true);
  for (const key of ['nvr', 'build_type', 'hermetic', 'source_repo', 'commitish', 'image_sha_tag', 'art_job_url']) assert.equal(art.get(key), new URLSearchParams(search).get(key));
  assert.equal(art.get('engine'), 'konflux');
  assert(!art.has('record_id'));
  const lp = formParams(defaults(search));
  assert.equal(lp.get('nvr'), 'operator-*');
  assert.equal(lp.get('build_type'), 'bundle');
  assert.equal(lp.get('hermetic'), 'true');
  for (const key of ['source_repo', 'commitish', 'image_sha_tag', 'art_job_url', 'record_id']) assert(!lp.has(key));
});

test('NVR and build type apply together to the loaded records', () => {
  const filters = new URLSearchParams({ nvr: 'operator-5.0*', build_type: 'image' });
  assert(matchesBuild(record, filters));
  assert(!matchesBuild({ ...record, type: 'bundle' }, filters));
  assert(!matchesBuild({ ...record, nvr: 'other-5.0-1' }, filters));
});

test('custom ranges remain visible and preserve UTC bounds in shared searches', async () => {
  const { default: component, defaults, formParams } = await loaded;
  const search = 'group=acm-5.0&period=custom&after=2026-12-06T00:00:00Z&before=2026-12-07T00:00:00Z';
  const params = formParams(defaults(search));
  assert.equal(params.get('after'), '2026-12-06T00:00:00Z');
  assert.equal(params.get('before'), '2026-12-07T00:00:00Z');
  const html = renderToStaticMarkup(createElement(component, { namespace: 'art-acm-tenant', view: { historySearch: search }, request: () => {} }));
  assert.match(html, /From \(Local\)/);
  assert.match(html, /To \(Local\)/);
  assert.match(html, /datetime-local/);
});


test('view filtering keeps bundles and FBCs whose schema has no hermetic field', () => {
  const filters = new URLSearchParams({ engine: 'konflux', hermetic: 'true' });
  assert(!matchesBuild(record, filters));
  for (const type of ['bundle', 'fbc']) assert(matchesBuild({ ...record, type, hermetic: undefined }, filters));
});

test('local matching trims the same name and assembly criteria as the backend', () => {
  const filters = new URLSearchParams({ name: ' oper* ', assembly: ' stream ' });
  assert(matchesBuild(record, filters));
  assert(!matchesBuild({ ...record, name: 'unrelated' }, filters));
  assert(!matchesBuild({ ...record, assembly: 'test' }, filters));
  assert(matchesBuild({ ...record, outcome: 'timeout' }, new URLSearchParams({ outcome: 'Failure' })));
});

test('wildcards match ordered literal segments without regex backtracking', { timeout: 1000 }, () => {
  assert(!wildcard('a'.repeat(10000), '*a'.repeat(100) + '*z'));
  assert(!wildcard('a'.repeat(10000), '*'.repeat(100) + 'z'));
  assert(wildcard('prefix-operator-container-suffix', 'oper*contain'));
  assert(!wildcard('container-operator', 'oper*contain'));
  assert(wildcard('Cafe\u0301-operator', 'CAFÉ*OPER'));
  assert(wildcard('abc123def', 'abc*def', true));
  assert(!wildcard('prefix-abc123def', 'abc*def', true));
  assert(wildcard('prefix-abc123def', '*abc*def', true));
  assert(wildcard('a.b[1]+', '.b[1]+'));
});

test('each fetch advances relative ranges while custom bounds stay fixed', async () => {
  const { defaults, fetchForm, formParams } = await loaded;
  const initial = new Date('2026-12-07T12:00:00Z');
  const later = new Date('2026-12-07T12:30:00Z');
  for (const [period, days] of [['24h', 1], ['7d', 7], ['30d', 30]]) {
    const form = { ...defaults(), period };
    const first = formParams(fetchForm(form, initial));
    const second = formParams(fetchForm(form, later));
    assert.equal(first.get('before'), initial.toISOString().replace('.000', ''));
    assert.equal(second.get('before'), later.toISOString().replace('.000', ''));
    assert.equal(Date.parse(second.get('before')) - Date.parse(second.get('after')), days * 86400000);
  }
  const custom = defaults('period=custom&after=2026-12-01T01:02:00Z&before=2026-12-02T03:04:00Z');
  assert.deepEqual(fetchForm(custom, later), custom);
});

test('shared searches use the first enabled group only when no group is supplied', async () => {
  const { searchForm, formParams } = await loaded;
  const groups = ['acm-5.0', 'mce-5.0'];
  const fallback = searchForm('name=operator', groups);
  assert.equal(fallback.group, groups[0]);
  assert.equal(formParams(fallback).get('group'), groups[0]);
  assert.equal(searchForm('group=mce-5.0', groups).group, 'mce-5.0');
  // A foreign group must remain invalid, rather than silently broadening the query.
  assert.equal(searchForm('group=foreign', groups).group, 'foreign');
});


test('Compact stack uses the component hint and built-in assembly choices', async () => {
  const { default: component, defaults } = await loaded;
  const render = (historySearch = '') => renderToStaticMarkup(createElement(component, { namespace: 'art-acm-tenant', view: { historySearch }, request: () => {} }));
  const html = render();
  assert.match(html, /placeholder="component name"/);
  assert.match(html, /<option value="stream" selected="">stream<\/option>/);
  assert.match(html, /<option value="test">test<\/option>/);
  assert.match(html, /<option value="other">other<\/option>/);
  assert.doesNotMatch(html, /placeholder="assembly name"/);
  assert.equal(defaults('assembly=test').assemblyChoice, 'test');
});

test('named assemblies reopen Other and submit their actual value', async () => {
  const { default: component, defaults, formParams } = await loaded;
  const form = defaults('assembly=5.0.1');
  assert.equal(form.assemblyChoice, 'other');
  assert.equal(formParams(form).get('assembly'), '5.0.1');
  assert(!formParams(form).has('assemblyChoice'));
  const html = renderToStaticMarkup(createElement(component, { namespace: 'art-acm-tenant', view: { historySearch: 'assembly=5.0.1' }, request: () => {} }));
  assert.match(html, /<option value="other" selected="">other<\/option>/);
  assert.match(html, /Assembly name/);
  const customInput = html.match(/<input[^>]*placeholder="assembly name"[^>]*>/)?.[0] || '';
  assert.match(customInput, /required=""/);
  assert.match(customInput, /value="5\.0\.1"/);
});


test('compact timestamps use local dates and 24-hour time without milliseconds', async () => {
  const { formatTime } = await loaded;
  const previous = process.env.TZ;
  process.env.TZ = 'America/New_York';
  try {
    assert.equal(formatTime('2026-12-07T12:00:00Z'), 'Dec 7 · 07:00:00');
    assert.equal(formatTime('2026-07-07T12:00:00Z'), 'Jul 7 · 08:00:00');
    assert.equal(formatTime('2026-12-07T05:00:00.999Z'), 'Dec 7 · 00:00:00');
    assert.equal(formatTime('2026-12-08T01:20:11.456Z'), 'Dec 7 · 20:20:11');
    assert.equal(formatTime(null), '—');
    assert.equal(formatTime('invalid'), '—');
  } finally {
    if (previous === undefined) delete process.env.TZ;
    else process.env.TZ = previous;
  }
});


test('UTC display converts both the date and clock without changing local formatting', async () => {
  const { formatTime, BuildRecord } = await loaded;
  const previous = process.env.TZ;
  process.env.TZ = 'America/New_York';
  try {
    const timestamp = '2026-12-08T01:20:11.456Z';
    assert.equal(formatTime(timestamp, 'local'), 'Dec 7 · 20:20:11');
    assert.equal(formatTime(timestamp, 'UTC'), 'Dec 8 · 01:20:11');
    assert.equal(formatTime('2026-07-07T12:00:00Z', 'UTC'), 'Jul 7 · 12:00:00');
    const html = renderToStaticMarkup(createElement(BuildRecord, { build: { ...record, start_time: timestamp, end_time: null }, displayTimezone: 'UTC' }));
    assert.match(html, /Dec 8 · 01:20:11/);
  } finally {
    if (previous === undefined) delete process.env.TZ;
    else process.env.TZ = previous;
  }
});

test('relative build times describe elapsed and future time without rounding up', async () => {
  const { formatRelativeTime } = await loaded;
  const now = Date.parse('2026-12-09T12:00:00Z');
  assert.equal(formatRelativeTime('2026-12-08T22:01:00Z', now), '13 hours ago');
  assert.equal(formatRelativeTime('2026-12-09T11:58:10Z', now), '1 minute ago');
  assert.equal(formatRelativeTime('2026-12-07T12:00:00Z', now), '2 days ago');
  assert.equal(formatRelativeTime('2026-12-09T11:59:45Z', now), 'just now');
  assert.equal(formatRelativeTime('2026-12-09T14:00:00Z', now), 'in 2 hours');
  assert.equal(formatRelativeTime(null, now), '');
  assert.equal(formatRelativeTime('invalid', now), '');
});

test('relative time stays below the exact timestamp in either time zone', async () => {
  const { BuildTime } = await loaded;
  const value = '2026-12-08T23:00:00Z';
  const previous = process.env.TZ;
  process.env.TZ = 'Europe/Helsinki';
  try {
    for (const [displayTimezone, timestamp] of [['local', 'Dec 9 · 01:00:00'], ['UTC', 'Dec 8 · 23:00:00']]) {
      const html = renderToStaticMarkup(createElement(BuildTime, { value, displayTimezone, now: Date.parse('2026-12-09T12:00:00Z') }));
      assert.match(html, /datetime="2026-12-08T23:00:00Z"/i);
      assert.match(html, /history-relative-time/);
      assert.match(html, /\(13 hours ago\)/);
      assert(html.includes(timestamp));
    }
    const missing = renderToStaticMarkup(createElement(BuildTime, { value: null }));
    assert.match(missing, /—/);
    assert.doesNotMatch(missing, /history-relative-time/);
  } finally {
    if (previous === undefined) delete process.env.TZ;
    else process.env.TZ = previous;
  }
});


test('Release chips require base-image release evidence rather than an image name', () => {
  for (const outcome of ['success', 'pending', 'cancelled', 'build_error', 'its_error']) {
    assert(!stageResults({ ...record, outcome }).some(({ name }) => name === 'Release'));
  }
  assert(!stageResults({ ...record, name: 'base-rhel9', outcome: 'pending' }).some(({ name }) => name === 'Release'));
  const release = stageResults({ ...record, outcome: 'success', release_pipeline: 'https://konflux.test/releases/base' }).find(({ name }) => name === 'Release');
  assert.equal(release.status, 'Succeeded');
  assert.equal(release.url, 'https://konflux.test/releases/base');
  assert.equal(stageResults({ ...record, outcome: 'success', released_pullspec: 'quay.io/base@sha256:abc' }).find(({ name }) => name === 'Release').status, 'Succeeded');
  for (const type of ['bundle', 'fbc']) assert(!stageResults({ ...record, type, release_pipeline: 'https://konflux.test/releases/other' }).some(({ name }) => name === 'Release'));
});

test('release failures remain visible even when no release URL was recorded', async () => {
  const build = { ...record, outcome: 'release_error', release_pipeline: '' };
  const stage = stageResults(build).find(({ name }) => name === 'Release');
  assert.equal(stage.status, 'Failed');
  assert.equal(stage.url, null);
  const { BuildStages } = await loaded;
  const html = renderToStaticMarkup(createElement(BuildStages, { build }));
  assert.match(html, /aria-label="Release: Failed"/);
  assert.match(html, /stage-failed/);
});

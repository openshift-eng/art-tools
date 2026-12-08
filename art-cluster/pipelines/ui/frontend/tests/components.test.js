import assert from 'node:assert/strict';
import test from 'node:test';
import {
  buildAttempts, checkColumns, componentCounts, componentOutcome, currentBuild,
  filterComponents, orderComponents, stageResult,
} from '../src/componentResults.js';
import { parseHash, viewHref } from '../src/navigation.js';

const components = [
  { name: 'first', displayName: 'first-bundle', status: 'Succeeded',
    pipelineRuns: [{ status: 'Failed' }, { status: 'Succeeded' }] },
  { name: 'second', status: 'Succeeded' },
  { name: 'third', status: 'Failed' },
];

test('counts successful and failed component builds', () => {
  assert.deepEqual(componentCounts(components), { Succeeded: 2, Failed: 1 });
});

test('filters component names by their build result', () => {
  assert.deepEqual(filterComponents(components, '', 'Failed').map((c) => c.name), ['third']);
  assert.deepEqual(filterComponents(components, '', 'Succeeded').map((c) => c.name), ['first', 'second']);
});

test('search matches component and display names case insensitively', () => {
  assert.equal(filterComponents(components, ' FIRST-BUNDLE ', '')[0].name, 'first');
  assert.equal(filterComponents(components, 'third', 'Failed')[0].name, 'third');
  assert.equal(filterComponents(components, 'first', 'Failed').length, 0);
});

test('failed-attempt filter includes recovered retries and final failures', () => {
  assert.deepEqual(filterComponents(components, '', 'Has failed attempts').map((c) => c.name), ['first', 'third']);
  assert.deepEqual(filterComponents(components, 'BUNDLE', 'Has failed attempts').map((c) => c.name), ['first']);
  assert.equal(filterComponents(components, 'second', 'Has failed attempts').length, 0);
  assert.deepEqual(componentCounts(components), { Succeeded: 2, Failed: 1 });
});

test('component tab deep links preserve archived UID and tenant', () => {
  const view = { kind: 'run', namespace: 'tenant', name: 'run', uid: 'archived-uid',
    tab: 'components', filterNamespace: 'tenant' };
  assert.deepEqual(parseHash(viewHref(view)), view);
});

test('blocking check failure affects counts and result filters while build remains successful', () => {
  const items = [{ name: 'operator', status: 'Succeeded', resultStatus: 'Failed', checks: [
    { kind: 'conforma', name: 'Conforma', status: 'Failed', blocking: true },
  ] }];
  assert.deepEqual(componentCounts(items), { Failed: 1 });
  assert.equal(filterComponents(items, '', 'Failed').length, 1);
  assert.equal(filterComponents(items, '', 'Succeeded').length, 0);
  assert.equal(items[0].status, 'Succeeded');
});

test('failed-attempt filter includes optional checks and recovered check failures', () => {
  const items = [
    { name: 'optional', status: 'Succeeded', resultStatus: 'Succeeded', checks: [{ status: 'Failed', blocking: false }] },
    { name: 'retry', status: 'Succeeded', resultStatus: 'Succeeded', pipelineRuns: [
      { status: 'Succeeded', checks: [{ status: 'Failed', blocking: true }] },
      { status: 'Succeeded', checks: [{ status: 'Succeeded', blocking: true }] },
    ] },
  ];
  assert.deepEqual(componentCounts(items), { Succeeded: 2 });
  assert.deepEqual(filterComponents(items, '', 'Has failed attempts').map((item) => item.name), ['optional', 'retry']);
});

test('check columns require at least one enabled check in the full component list', () => {
  assert.deepEqual(checkColumns(components), []);
  assert.deepEqual(checkColumns([{ checks: [] }]), []);
  const items = [{ name: 'unchecked', checks: [] }, { name: 'checked', checks: [
    { kind: 'custom', status: 'Pending' }, { kind: 'conforma', status: 'Skipped' },
  ] }];
  assert.deepEqual(checkColumns(items).map((column) => column.label), ['Conforma ITS']);
  assert.equal(filterComponents(items, 'unchecked', '').length, 1);
  assert.equal(checkColumns(items).length, 1);
  assert.deepEqual(checkColumns([{ checks: [{ kind: 'custom' }] }]), []);
});

test('stage order uses the whole history and omits custom ITS', () => {
  const items = [{ checks: [], pipelineRuns: [{ checks: [{ kind: 'release' }, { kind: 'conforma' }, { kind: 'custom' }] }] }];
  assert.deepEqual(checkColumns(items).map((column) => column.kind), ['conforma', 'release']);
});

test('current work stays distinct from a previous successful build', () => {
  const previous = { name: 'previous', status: 'Succeeded', attempt: 0 };
  const component = { status: 'Failed', currentAttempt: null, currentAttemptRecorded: true, pipelineRuns: [previous] };
  assert.equal(currentBuild(component), undefined);
  assert.equal(stageResult(component, 'build').status, 'Not started');
  assert.equal(componentOutcome(component), 'Preparation failed');
  assert.equal(currentBuild({ ...component, currentAttempt: 0 }), previous);
  for (const status of ['Reused', 'Skipped', 'DryRun']) {
    assert.equal(currentBuild({ ...component, status, currentAttempt: 0 }), undefined);
  }
  assert.equal(currentBuild({ ...component, currentAttemptRecorded: false }), undefined);
  assert.equal(currentBuild({ ...component, status: 'Succeeded', currentAttemptRecorded: false }), previous);
});

test('retry history remains ordered without changing the reported array', () => {
  const component = { pipelineRuns: [{ attempt: 3 }, { attempt: 0 }, { attempt: 2 }] };
  assert.deepEqual(buildAttempts(component).map((build) => build.attempt), [0, 2, 3]);
  assert.deepEqual(component.pipelineRuns.map((build) => build.attempt), [3, 0, 2]);
});

test('release recovery uses current results and keeps earlier failure evidence', () => {
  const failed = { kind: 'release', status: 'Failed', reason: 'Release failed' };
  const passed = { ...failed, status: 'Succeeded', reason: '' };
  const previous = { attempt: 1, status: 'Succeeded', checks: [failed], checksRecorded: true };
  const latest = { attempt: 2, status: 'Succeeded', checks: [passed], checksRecorded: true };
  const component = { name: 'base', status: 'Succeeded', resultStatus: 'Succeeded', checks: [passed], checksRecorded: true, pipelineRuns: [previous, latest] };
  assert.equal(stageResult(component, 'release', latest).status, 'Succeeded');
  assert.equal(stageResult(component, 'release', previous, true).status, 'Failed');
  assert.equal(componentOutcome(component), 'Succeeded');
  assert.deepEqual(filterComponents([component], '', 'Has failed attempts'), [component]);
  assert.equal(stageResult({ ...component, checks: [] }, 'release', latest).status, 'Not recorded');
});

test('missing, disabled, waiting and skipped stages remain distinct', () => {
  const component = { status: 'Running', releaseRequired: false, checksRecorded: true, checks: [], pipelineRuns: [] };
  assert.equal(stageResult(component, 'conforma').status, 'Not enabled');
  assert.equal(stageResult({ ...component, checksRecorded: false }, 'conforma').status, 'Not recorded');
  assert.equal(stageResult(component, 'release').status, 'Not applicable');
  assert.equal(stageResult({ ...component, checks: [{ kind: 'conforma', status: 'Pending' }] }, 'conforma').status, 'Waiting');
  assert.equal(stageResult({ ...component, checks: [{ kind: 'conforma', status: 'Skipped' }] }, 'conforma').status, 'Not run');
  assert.equal(stageResult({ ...component, status: 'Succeeded', checks: [{ kind: 'conforma', status: 'Running' }, { kind: 'release', status: 'Pending' }] }, 'release').status, 'Waiting');
  assert.equal(stageResult({ ...component, status: 'Reused' }, 'conforma').status, 'Not rerun');
  assert.equal(stageResult({ ...component, status: 'Reused', checks: [{ kind: 'conforma', status: 'Failed' }] }, 'conforma').status, 'Not rerun');
  assert.equal(stageResult({ ...component, checks: [], checksRecorded: true }, 'conforma', { checks: [], checksRecorded: false }, true).status, 'Not recorded');
  assert.equal(stageResult({ ...component, checksRecorded: true }, 'conforma', { checks: [] }, true).status, 'Not recorded');
});

test('dependency blockers link to a parent without pretending the child built', () => {
  const parent = { name: 'base-rhel9', status: 'Succeeded', resultStatus: 'Failed', checks: [{ kind: 'release', status: 'Failed' }] };
  const child = { name: 'alertmanager', status: 'Failed', blockedBy: ['base-rhel9'] };
  assert.equal(componentOutcome(child), 'Blocked');
  assert.equal(stageResult(child, 'build').status, 'Not run');
  assert.equal(componentOutcome(parent), 'Failed at release');
  assert.deepEqual(orderComponents([child, parent]), [parent, child]);
});

test('pending stages cannot outlive a known failed prerequisite', () => {
  for (const status of ['Failed', 'Cancelled']) {
    for (const kind of ['conforma', 'release']) {
      const component = { status, checks: [{ kind, status: 'Pending' }] };
      assert.equal(stageResult(component, kind).status, 'Not run');
      assert.equal(stageResult({ status: 'Succeeded' }, kind, { status, checks: component.checks }, true).status, 'Not run');
    }
  }
  assert.equal(stageResult({ status: 'Succeeded', checks: [{ kind: 'conforma', status: 'Failed' }, { kind: 'release', status: 'Pending' }] }, 'release').status, 'Not run');
});

test('later release configuration cannot change historical applicability', () => {
  const earlier = { status: 'Succeeded', checks: [], checksRecorded: true, releaseRequired: false };
  const component = { status: 'Succeeded', checksRecorded: true, releaseRequired: true,
    checks: [{ kind: 'release', status: 'Succeeded' }], pipelineRuns: [earlier] };
  assert.equal(stageResult(component, 'release', earlier, true).status, 'Not applicable');
  assert.equal(stageResult(component, 'release', { ...earlier, releaseRequired: undefined }, true).status, 'Not recorded');
  assert.equal(stageResult(component, 'release', { ...earlier, checksRecorded: false }, true).status, 'Not recorded');
  assert.equal(stageResult({ ...component, releaseRequired: false, checks: [] }, 'release').status, 'Not applicable');
});

test('dependency chains place every present parent before its blocked children', () => {
  const base = { name: 'z-base', type: 'image' };
  const middle = { name: 'm-middle', blockedBy: ['z-base'] };
  const child = { name: 'a-child', blockedBy: ['m-middle'] };
  assert.deepEqual(orderComponents([child, middle, base]), [base, middle, child]);
  assert.deepEqual(orderComponents([child, middle]), [middle, child]);
  assert.deepEqual(orderComponents([{ ...base, blockedBy: ['m-middle'] }, middle]).map((component) => component.name).sort(), ['m-middle', 'z-base']);
});

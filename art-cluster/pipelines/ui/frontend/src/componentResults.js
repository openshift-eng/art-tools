export const componentResult = (component) => component.resultStatus || component.status;

export function checkColumns(components) {
  const columns = [
    { kind: 'conforma', label: 'Conforma ITS' },
    { kind: 'release', label: 'Base image release' },
  ];
  const hasCheck = (checks, kind) => (checks || []).some((check) => check.kind === kind);
  return columns.filter(({ kind }) => components.some((component) =>
    hasCheck(component.checks, kind) ||
    (component.pipelineRuns || []).some((build) => hasCheck(build.checks, kind))
  ));
}

export function buildAttempts(component) {
  return [...(component.pipelineRuns || [])].sort((left, right) => (left.attempt ?? -1) - (right.attempt ?? -1));
}

export function currentBuild(component) {
  const attempts = buildAttempts(component);
  if (['Reused', 'Skipped', 'DryRun'].includes(component.status) || component.blockedBy?.length) return undefined;
  if (component.currentAttemptRecorded) {
    return attempts.find((build) => build.attempt === component.currentAttempt);
  }
  const latest = attempts.at(-1);
  if (latest && component.status !== latest.status && ['Pending', 'Failed'].includes(component.status)) return undefined;
  return latest;
}

export function stageResult(component, kind, build, history = false) {
  if (kind === 'build') {
    if (build) return { status: build.status, reason: build.reason, url: build.url };
    return {
      status: component.status === 'Failed' ? (component.blockedBy?.length ? 'Not run' : 'Not started') : component.status,
      reason: component.reason,
    };
  }
  if (['Reused', 'Skipped'].includes(component.status) && !build) {
    return { status: component.status === 'Reused' ? 'Not rerun' : 'Not run' };
  }
  const checks = history ? build?.checks : component.checks;
  const check = (checks || []).find((item) => item.kind === kind);
  if (check) {
    const earlierCheckActive = kind === 'release' && (checks || []).some((item) =>
      item.kind === 'conforma' && ['Pending', 'Running'].includes(item.status));
    const waiting = check.status === 'Pending'
      && (['Pending', 'Running'].includes(build?.status || component.status) || earlierCheckActive);
    const prerequisiteFailed = ['Failed', 'Cancelled'].includes(build?.status || component.status)
      || (kind === 'release' && (checks || []).some((item) => item.kind === 'conforma' && ['Failed', 'Cancelled'].includes(item.status)));
    const status = check.status === 'Skipped' || (check.status === 'Pending' && prerequisiteFailed)
      ? 'Not run' : waiting ? 'Waiting' : check.status;
    return { ...check, status };
  }
  const recorded = history ? build?.checksRecorded : component.checksRecorded;
  if (!recorded) return { status: 'Not recorded' };
  if (kind === 'release') {
    const required = history ? build?.releaseRequired : component.releaseRequired;
    return { status: required === false || (component.type && component.type !== 'image') ? 'Not applicable' : 'Not recorded' };
  }
  return { status: 'Not enabled' };
}

export function componentOutcome(component) {
  if (component.blockedBy?.length) return 'Blocked';
  const result = componentResult(component);
  const stage = checkColumns([component]).find(({ kind }) =>
    (component.checks || []).some((check) => check.kind === kind && ['Failed', 'Cancelled'].includes(check.status)));
  if (result === 'Failed' && stage) return `Failed at ${stage.kind === 'release' ? 'release' : 'Conforma'}`;
  if (result === 'Running') {
    if ((component.checks || []).some((check) => check.kind === 'release' && check.status === 'Running')) return 'Releasing';
    if ((component.checks || []).some((check) => check.kind === 'conforma' && check.status === 'Running')) return 'Checking Conforma';
    if (component.status === 'Running') return 'Building';
  }
  if (result === 'Failed' && !currentBuild(component)) return 'Preparation failed';
  return result === 'DryRun' ? 'Dry run' : result;
}

export function orderComponents(components) {
  const byName = new Map();
  components.forEach((component) => {
    if (!byName.has(component.name) || component.type === 'image') byName.set(component.name, component);
  });
  const ordered = [];
  const visiting = new Set();
  const visited = new Set();
  const visit = (component) => {
    if (visited.has(component) || visiting.has(component)) return;
    visiting.add(component);
    (component.blockedBy || []).forEach((name) => {
      const parent = byName.get(name);
      if (parent) visit(parent);
    });
    visiting.delete(component);
    visited.add(component);
    ordered.push(component);
  };
  components.forEach(visit);
  return ordered;
}

const failedCheck = (checks) => (checks || []).some((check) => ['Failed', 'Cancelled'].includes(check.status));

/** Filter component outcomes or any failed build/check attempt, alongside names. */
export function filterComponents(components, search, result) {
  const query = search.trim().toLowerCase();
  return components.filter((component) =>
    (!result || (result === 'Has failed attempts'
      ? componentResult(component) === 'Failed' || failedCheck(component.checks)
        || (component.pipelineRuns || []).some((build) => build.status === 'Failed' || failedCheck(build.checks))
      : componentResult(component) === result)) &&
    `${component.name} ${component.displayName || ''}`.toLowerCase().includes(query)
  );
}

/** Count components by their build and blocking-check outcome. */
export function componentCounts(components) {
  return components.reduce((counts, component) => {
    const result = componentResult(component);
    counts[result] = (counts[result] || 0) + 1;
    return counts;
  }, {});
}

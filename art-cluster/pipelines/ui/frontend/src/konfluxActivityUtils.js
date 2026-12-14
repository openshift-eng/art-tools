export function sortBuilds(builds, sort = 'priority-high') {
  const timestamp = (build) => Date.parse(build.created);
  const compareKnown = (a, b, descending) => {
    if (a == null || !Number.isFinite(a)) return b == null || !Number.isFinite(b) ? 0 : 1;
    if (b == null || !Number.isFinite(b)) return -1;
    return (a - b) * (descending ? -1 : 1);
  };
  return [...builds].sort((a, b) => {
    const primary = sort.startsWith('priority')
      ? compareKnown(a.priority, b.priority, sort === 'priority-low')
      : compareKnown(timestamp(a), timestamp(b), sort === 'newest');
    return primary || compareKnown(timestamp(a), timestamp(b), false) || a.name.localeCompare(b.name);
  });
}
export function matchesArchitecture(build, target = 'all') {
  const architectures = build.architectures || [];
  if (target === 'all') return true;
  if (target === 'multi') return architectures.length > 1;
  if (target === 'unknown') return architectures.length === 0;
  if (target === 'x86-only') return architectures.length === 1 && architectures[0] === 'x86_64';
  return architectures.includes(target);
}

export function sortTenantNamespaces(namespaces, tenants = []) {
  const activity = new Map(tenants.filter((tenant) => tenant.available).map((tenant) => [tenant.artNamespace, tenant.active]));
  return [...namespaces].sort((left, right) => (activity.get(right) ?? -1) - (activity.get(left) ?? -1) || left.localeCompare(right));
}

export function validateSnapshot(data) {
  const object = (value) => value !== null && typeof value === 'object' && !Array.isArray(value);
  const coverage = (value) => object(value) && Number.isInteger(value.configured) && Number.isInteger(value.available) && typeof value.complete === 'boolean';
  const counts = (value) => object(value) && ['Running', 'Pending', 'Cancelling'].every((key) => value[key] === null || Number.isFinite(value[key]));
  const optionalText = (value) => value == null || typeof value === 'string';
  const build = (value) => object(value) && typeof value.name === 'string' && ['Running', 'Pending', 'Cancelling'].includes(value.status)
    && ['uid', 'reason', 'component', 'application', 'priorityClass', 'tenantName', 'consoleUrl', 'created', 'started'].every((key) => optionalText(value[key]))
    && (value.priority == null || Number.isFinite(value.priority))
    && (value.architectures == null || (Array.isArray(value.architectures) && value.architectures.every((arch) => typeof arch === 'string')));
  const tenant = (value) => object(value) && typeof value.artNamespace === 'string' && typeof value.available === 'boolean'
    && ['name', 'namespace', 'consoleUrl', 'error'].every((key) => optionalText(value[key]))
    && (value.builds === undefined || (Array.isArray(value.builds) && value.builds.every(build)))
    && (!value.available || (Number.isFinite(value.active) && counts(value.counts) && Array.isArray(value.builds)));
  const usage = data?.workerUsage;
  if (!object(data) || !Array.isArray(data.tenants) || !data.tenants.every(tenant) || !coverage(data.coverage) || !object(data.summary) || !counts(data.summary.counts) || (data.coverage.available > 0 && !Number.isFinite(data.summary.active))
    || (usage != null && (!object(usage) || typeof usage.namespace !== 'string' || typeof usage.available !== 'boolean' || !coverage(usage.coverage) || !Array.isArray(usage.byPlatform) || !usage.byPlatform.every((row) => object(row) && typeof row.platform === 'string' && typeof row.architecture === 'string' && Number.isFinite(row.assigned) && Number.isFinite(row.waiting)) || (!Array.isArray(usage.errors) || !usage.errors.every((row) => object(row) && typeof row.name === 'string' && typeof row.error === 'string'))))) {
    throw new Error('Konflux returned an invalid snapshot.');
  }
  return data;
}

export function validateSharedLoad(data) {
  if (data?.scope !== 'tracked-art-tenants' || 'tenants' in data || !data.workerUsage || data.workerUsage.namespace !== '') throw new Error('Konflux returned invalid shared cluster load.');
  validateSnapshot({ ...data, tenants: [] });
  if (data.capacity?.available && (!Number.isSafeInteger(data.capacity.minimum) || data.capacity.minimum < 0)) throw new Error('Konflux returned invalid shared cluster capacity.');
  if (data.capacity?.ibmMinimum != null && (!Number.isSafeInteger(data.capacity.ibmMinimum) || data.capacity.ibmMinimum < 0)) throw new Error('Konflux returned invalid shared IBM capacity.');
  const types = data.summary.byBuildType;
  if (types !== undefined) {
    for (const state of ['Running', 'Pending', 'Cancelling']) {
      const values = ['multiArch', 'singleArch', 'unreported'].map((kind) => types?.[kind]?.[state]);
      const total = data.summary.counts[state];
      if (total === null ? !values.every((value) => value === null) : !values.every((value) => Number.isSafeInteger(value) && value >= 0) || values.reduce((sum, value) => sum + value, 0) !== total) throw new Error('Konflux returned invalid shared build architecture counts.');
    }
  }
  return data;
}

export async function requestSnapshot(request, path, signal, timeoutMs = 120000, validate = validateSnapshot) {
  const attempt = new AbortController();
  let timer;
  let cancel;
  const deadline = new Promise((resolve, reject) => {
    cancel = () => { attempt.abort(); reject(new DOMException('Snapshot cancelled', 'AbortError')); };
    signal.addEventListener('abort', cancel, { once: true });
    timer = setTimeout(() => {
      attempt.abort();
      reject(new Error('Konflux snapshot timed out.'));
    }, timeoutMs);
  });
  try {
    signal.throwIfAborted();
    const result = await Promise.race([request(path, { signal: attempt.signal }), deadline]);
    signal.throwIfAborted();
    return validate(result);
  } finally {
    clearTimeout(timer);
    signal.removeEventListener('abort', cancel);
  }
}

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

export const workerArchitectures = ['x86_64', 'arm64', 'ppc64le', 's390x'];

export const canShowWorkerUsage = (isArtMember, namespace) => Boolean(namespace) || isArtMember === true;

export const workerShare = (row) => row?.limit > 0 ? row.assigned / row.limit * 100 : null;

export function architectureUsage(usage, architecture) {
  const platforms = (usage?.byPlatform || []).filter((row) => row.architecture === architecture);
  const assigned = platforms.reduce((total, row) => total + row.assigned, 0);
  const localAssigned = platforms.filter((row) => row.local).reduce((total, row) => total + row.assigned, 0);
  return {
    assigned,
    remoteAssigned: assigned - localAssigned,
    localAssigned,
    waiting: platforms.reduce((total, row) => total + row.waiting, 0),
  };
}

export function workerTableRows(usage) {
  return (usage?.byPlatform || []).filter((row) => row.assigned || row.waiting || row.kind === 'static');
}

import { parseHash } from './navigation.js';

export function preferenceKey(user, cluster) {
  return `art-pipelines-preferences:${encodeURIComponent(cluster)}:${encodeURIComponent(user)}`;
}

export function readDefaultTenant(storage, user, cluster) {
  try {
    const value = JSON.parse(storage.getItem(preferenceKey(user, cluster)) || 'null');
    return value?.version === 1 && typeof value.defaultTenant === 'string' ? value.defaultTenant : '';
  } catch {
    return '';
  }
}

export function saveDefaultTenant(storage, user, cluster, tenant) {
  // Let the caller report storage failures rather than claiming the setting was saved.
  storage.setItem(preferenceKey(user, cluster), JSON.stringify({ version: 1, defaultTenant: tenant }));
}

export function isDefaultLanding(hash) {
  if (hash === '' || hash === '#' || hash === '#/') return true;
  const [path, search] = hash.replace(/^#\/?/, '').split('?');
  return path === 'pipelines' && !new URLSearchParams(search).has('namespace');
}

export function initialTenantView(hash, preferred, namespaces) {
  const view = parseHash(hash);
  // Explicit tenant choices and resource links take priority over the default.
  if (!isDefaultLanding(hash)) return { view, unavailable: false };
  const unavailable = Boolean(preferred && !namespaces.includes(preferred));
  return { view: { ...view, filterNamespace: unavailable ? '' : preferred }, unavailable };
}

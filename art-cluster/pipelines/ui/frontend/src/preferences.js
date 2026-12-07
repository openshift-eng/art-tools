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

export function initialTenantView(hash, preferred, namespaces) {
  const view = parseHash(hash);
  const explicit = new URLSearchParams(hash.split('?')[1] || '').has('namespace');
  const unavailable = Boolean(preferred && !namespaces.includes(preferred));
  if (explicit) return { view, unavailable };
  // Resource links always take priority over a saved landing-page preference.
  const tenant = view.namespace || (!unavailable && preferred) || '';
  return { view: { ...view, filterNamespace: tenant }, unavailable };
}

export const impersonationChangeKey = 'art-pipelines-impersonation-change';

export function reloadWorkspace(browser = window) {
  browser.history.replaceState(null, '', `${browser.location.pathname}${browser.location.search}#/pipelines`);
  browser.location.reload();
}

export async function loadWorkspaceSession(request, { onSession, onNamespaces, onError }) {
  await Promise.all([
    request('/api/session').then(onSession).catch(onError),
    request('/api/namespaces').then((result) => onNamespaces(result.namespaces)).catch(onError),
  ]);
}

export function watchImpersonation(request, getSession, browser = window) {
  let active = true;
  let checking = false;
  let channel;
  const onStorage = (event) => { if (event.key === impersonationChangeKey) reloadWorkspace(browser); };
  const revalidate = async () => {
    const previous = getSession();
    if (!previous || checking || browser.document.hidden) return;
    checking = true;
    try {
      const current = await request('/api/session');
      if (active && (current.user !== previous.user || current.impersonatingGroup !== previous.impersonatingGroup || current.canImpersonate !== previous.canImpersonate || current.isArtMember !== previous.isArtMember)) reloadWorkspace(browser);
    } catch { /* Authentication recovery is handled by the request client; transient failures can retry on focus. */ }
    finally { checking = false; }
  };
  try {
    channel = new browser.BroadcastChannel(impersonationChangeKey);
    channel.onmessage = () => reloadWorkspace(browser);
  } catch { /* Session revalidation also covers browsers without cross-tab messaging. */ }
  browser.addEventListener('storage', onStorage);
  browser.addEventListener('focus', revalidate);
  browser.addEventListener('pageshow', revalidate);
  browser.document.addEventListener('visibilitychange', revalidate);
  return () => {
    active = false;
    channel?.close();
    browser.removeEventListener('storage', onStorage);
    browser.removeEventListener('focus', revalidate);
    browser.removeEventListener('pageshow', revalidate);
    browser.document.removeEventListener('visibilitychange', revalidate);
  };
}

export async function changeImpersonation(request, session, group, browser = window) {
  await request('/api/impersonation', {
    method: group ? 'POST' : 'DELETE',
    headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': session.csrfToken },
    ...(group ? { body: JSON.stringify({ group }) } : {}),
  });
  // Reload every open workspace so old data and log streams cannot survive an access change.
  try { browser.localStorage.setItem(impersonationChangeKey, String(Date.now())); }
  catch {
    try {
      const channel = new browser.BroadcastChannel(impersonationChangeKey);
      channel.postMessage('changed');
      channel.close();
    } catch { /* Other tabs revalidate their session when resumed. */ }
  }
  reloadWorkspace(browser);
}

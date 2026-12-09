import assert from 'node:assert/strict';
import test from 'node:test';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { build } from 'vite';
import { changeImpersonation, impersonationChangeKey, loadWorkspaceSession, watchImpersonation } from '../src/impersonation.js';

const session = { user: 'alice', csrfToken: 'csrf', canImpersonate: true, impersonationGroups: ['art-acm-team-members'], impersonatingGroup: null };

test('impersonation controls exist only for authorized ART sessions', async () => {
  const bundle = await build({
    configFile: false, logLevel: 'silent',
    plugins: [{ name: 'external-react', enforce: 'pre', resolveId(id) { if (id === 'react') return { id: import.meta.resolve('react'), external: true }; } }],
    build: { ssr: new URL('../src/Impersonation.jsx', import.meta.url).pathname, write: false },
  });
  const code = bundle.output.find((item) => item.type === 'chunk').code;
  const { default: UserMenu, ImpersonationBanner, ImpersonationDialog } = await import(`data:text/javascript;base64,${Buffer.from(code).toString('base64')}`);
  const render = (Component, identity) => renderToStaticMarkup(createElement(Component, { session: identity, request: async () => ({}) }));
  assert.match(render(UserMenu, session), /User menu for alice/);
  assert.doesNotMatch(render(UserMenu, session), /<select|<form|<dialog/);
  const dialog = render(ImpersonationDialog, session);
  assert.match(dialog, /Impersonate tenant group/);
  assert.match(dialog, /Start impersonating/);
  assert.match(dialog, /Preview this group’s access\./);
  assert.doesNotMatch(dialog, /Signed in|stay signed/);
  assert.match(render(UserMenu, { ...session, canImpersonate: false }), /User menu for alice/);
  for (const identity of [null, { ...session, canImpersonate: false, impersonatingGroup: 'art-acm-team-members' }]) {
    assert.doesNotMatch(render(UserMenu, identity), /Impersonate|<details|<select|art-acm-team-members/);
    assert.equal(render(ImpersonationBanner, identity), '');
  }
  assert.equal(render(ImpersonationBanner, session), '');
  const active = render(ImpersonationBanner, { ...session, impersonatingGroup: 'art-acm-team-members' });
  assert.match(active, /Impersonating:/);
  assert.match(active, /Stop impersonating/);
  const quay = render(ImpersonationDialog, { ...session, impersonationGroups: ['art-acm-team-members', 'art-quay-team-members'], impersonatingGroup: 'art-quay-team-members' });
  assert.match(quay, /value="art-quay-team-members" selected=""/);
  const empty = render(ImpersonationDialog, { ...session, impersonationGroups: [] });
  assert.match(empty, /No tenant groups available/);
  assert.match(empty, /disabled="">Start impersonating/);
});

function browserStub() {
  return { localStorage: { setItem() {} }, history: { replaceState() {} }, location: { pathname: '/', search: '', reload() {} } };
}

test('access changes use CSRF and reload all workspaces after the server succeeds', async () => {
  const calls = [];
  const browser = browserStub();
  browser.localStorage.setItem = (key) => calls.push(['broadcast', key]);
  browser.history.replaceState = (_a, _b, path) => calls.push(['navigate', path]);
  browser.location.reload = () => calls.push(['reload']);
  await changeImpersonation(async (path, options) => calls.push(['request', path, options]), session, 'art-acm-team-members', browser);
  assert.equal(calls[0][1], '/api/impersonation');
  assert.equal(calls[0][2].method, 'POST');
  assert.equal(calls[0][2].headers['X-CSRF-Token'], 'csrf');
  assert.deepEqual(JSON.parse(calls[0][2].body), { group: 'art-acm-team-members' });
  assert.deepEqual(calls.slice(1), [['broadcast', impersonationChangeKey], ['navigate', '/#/pipelines'], ['reload']]);
});

test('stop clears impersonation and failed requests preserve the current workspace', async () => {
  let options;
  await changeImpersonation(async (_path, value) => { options = value; }, session, null, browserStub());
  assert.equal(options.method, 'DELETE');
  assert.equal(options.body, undefined);
  const browser = browserStub();
  browser.location.reload = () => assert.fail('A failed change must not reload');
  await assert.rejects(changeImpersonation(async () => { throw new Error('Forbidden'); }, session, 'art-acm-team-members', browser), /Forbidden/);
});

test('namespace failures retain the authenticated session and its stop control', async () => {
  const active = { ...session, impersonatingGroup: 'art-acm-team-members' };
  let identity;
  let namespaces;
  let error;
  await loadWorkspaceSession(async (path) => {
    if (path === '/api/session') return active;
    throw new Error('Impersonation credential unavailable');
  }, {
    onSession: (value) => { identity = value; },
    onNamespaces: (value) => { namespaces = value; },
    onError: (value) => { error = value; },
  });
  assert.equal(identity, active);
  assert.equal(namespaces, undefined);
  assert.match(error.message, /credential unavailable/);
});

test('blocked local storage broadcasts the access change before reloading', async () => {
  const calls = [];
  const browser = browserStub();
  browser.localStorage.setItem = () => { throw new Error('Blocked'); };
  browser.BroadcastChannel = class {
    constructor(name) { calls.push(['channel', name]); }
    postMessage(value) { calls.push(['message', value]); }
    close() { calls.push(['close']); }
  };
  browser.location.reload = () => calls.push(['reload']);
  await changeImpersonation(async () => ({}), session, 'art-acm-team-members', browser);
  assert.deepEqual(calls, [['channel', impersonationChangeKey], ['message', 'changed'], ['close'], ['reload']]);
});

test('resumed tabs detect missed impersonation changes and remove their listeners on unmount', async () => {
  const browser = Object.assign(new EventTarget(), browserStub(), { document: Object.assign(new EventTarget(), { hidden: false }) });
  let identity = { ...session };
  let reloads = 0;
  let requests = 0;
  browser.location.reload = () => { reloads += 1; };
  const stop = watchImpersonation(async () => { requests += 1; return identity; }, () => session, browser);
  browser.dispatchEvent(new Event('focus'));
  await new Promise(setImmediate);
  assert.equal(reloads, 0);
  identity = { ...session, impersonatingGroup: 'art-quay-team-members' };
  browser.document.hidden = true;
  browser.document.dispatchEvent(new Event('visibilitychange'));
  await new Promise(setImmediate);
  assert.equal(requests, 1);
  browser.document.hidden = false;
  browser.document.dispatchEvent(new Event('visibilitychange'));
  await new Promise(setImmediate);
  assert.equal(reloads, 1);
  stop();
  browser.dispatchEvent(new Event('focus'));
  await new Promise(setImmediate);
  assert.equal(requests, 2);
});

test('tabs receive broadcast fallback and storage notifications', () => {
  const browser = Object.assign(new EventTarget(), browserStub(), { document: Object.assign(new EventTarget(), { hidden: false }) });
  let channel;
  let closed = false;
  let reloads = 0;
  browser.location.reload = () => { reloads += 1; };
  browser.BroadcastChannel = class {
    constructor() { channel = this; }
    close() { closed = true; }
  };
  const stop = watchImpersonation(async () => session, () => session, browser);
  channel.onmessage();
  const event = Object.assign(new Event('storage'), { key: impersonationChangeKey });
  browser.dispatchEvent(event);
  assert.equal(reloads, 2);
  stop();
  assert.equal(closed, true);
});

test('ART membership changes reload resumed tabs even when impersonation is unavailable', async () => {
  const browser = Object.assign(new EventTarget(), browserStub(), { document: Object.assign(new EventTarget(), { hidden: false }) });
  let reloads = 0;
  browser.location.reload = () => { reloads += 1; };
  const previous = { ...session, canImpersonate: false, isArtMember: true };
  const stop = watchImpersonation(async () => ({ ...previous, isArtMember: false }), () => previous, browser);
  browser.dispatchEvent(new Event('focus'));
  await new Promise(setImmediate);
  assert.equal(reloads, 1);
  stop();
});

import assert from 'node:assert/strict';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { build } from 'vite';

const loaded = build({
  configFile: false,
  logLevel: 'silent',
  plugins: [{
    name: 'run-list-hook-test',
    enforce: 'pre',
    resolveId(id) {
      if (id === 'react') return '\0react-hooks';
      if (id === 'react-real') return { id: import.meta.resolve('react'), external: true };
      if (id === './TimeDisplay') return '\0time-display';
    },
    load(id) {
      if (id === '\0react-hooks') return `
        export { default } from 'react-real';
        export const useState = (...args) => globalThis.runListHooks.useState(...args);
        export const useEffect = (...args) => globalThis.runListHooks.useEffect(...args);
      `;
      if (id === '\0time-display') return `
        import React from 'react-real';
        export default ({ value }) => React.createElement('time', null, value);
      `;
    },
  }],
  build: { ssr: fileURLToPath(new URL('../src/RunListCache.jsx', import.meta.url)), write: false },
}).then((bundle) => {
  const code = bundle.output.find((output) => output.type === 'chunk').code;
  return import(`data:text/javascript;base64,${Buffer.from(code).toString('base64')}`);
});

const snapshot = () => ({ items: [{ uid: 'run-uid' }], total: 1, cache: { updatedAt: '2026-12-12T12:00:00Z', refreshIntervalSeconds: 60 } });

async function harness(t, request, refreshKey = 0) {
  const { useRunList } = await loaded;
  const previous = { window: globalThis.window, document: globalThis.document, hooks: globalThis.runListHooks };
  let state;
  let effect;
  let cleanup;
  let sequence = 0;
  const timers = new Map();
  globalThis.window = {
    setTimeout(callback, delay) { const id = ++sequence; timers.set(id, { callback, delay }); return id; },
    clearTimeout(id) { timers.delete(id); },
  };
  globalThis.document = { hidden: false };
  globalThis.runListHooks = {
    useState(initial) {
      state ??= initial;
      return [state, (value) => { state = typeof value === 'function' ? value(state) : value; }];
    },
    useEffect(callback) { effect = callback; },
  };
  t.after(() => {
    cleanup?.();
    globalThis.window = previous.window;
    globalThis.document = previous.document;
    globalThis.runListHooks = previous.hooks;
  });
  const render = (url, key = refreshKey) => useRunList(url, request, key);
  const start = (url, key) => { cleanup?.(); const result = render(url, key); cleanup = effect(); return result; };
  const flush = async () => { for (let i = 0; i < 5; i++) await Promise.resolve(); };
  start('/api/runs?namespace=tenant-a');
  await flush();
  return {
    state: () => state, render, start, flush, timers,
    async tick() {
      const [id, timer] = timers.entries().next().value;
      timers.delete(id);
      await timer.callback();
      await flush();
      return timer.delay;
    },
  };
}

test('cached lists poll once a minute, pause while hidden, and preserve rows on refresh failure', async (t) => {
  let calls = 0;
  const h = await harness(t, async () => { if (++calls === 2) throw new Error('Unavailable'); return snapshot(); });
  assert.equal(h.state().data.total, 1);
  assert.equal([...h.timers.values()][0].delay, 60000);
  globalThis.document.hidden = true;
  await h.tick();
  assert.equal(calls, 1);
  globalThis.document.hidden = false;
  await h.tick();
  assert.equal(calls, 2);
  assert.equal(h.state().data.items[0].uid, 'run-uid');
  assert.equal(h.state().error, 'Unavailable');
  assert.equal([...h.timers.values()][0].delay, 30000);
});

test('warming lists poll quickly and manual refresh is requested only once per effect', async (t) => {
  const urls = [];
  const h = await harness(t, async (url) => {
    urls.push(url);
    return { ...snapshot(), cache: { warming: true, refreshing: true } };
  }, 1);
  assert.match(urls[0], /refresh=true/);
  assert.equal([...h.timers.values()][0].delay, 1000);
  await h.tick();
  assert.doesNotMatch(urls[1], /refresh=true/);
});

test('viewer-authorized uncached lists do not start automatic history scans', async (t) => {
  const h = await harness(t, async () => ({ items: [], total: 0 }));
  assert.equal(h.timers.size, 0);
  assert.equal(h.state().loading, false);
});

test('changing list scope hides previous rows immediately and aborts the old request', async (t) => {
  const requests = [];
  const h = await harness(t, (url, options) => new Promise((resolve) => requests.push({ url, ...options, resolve })));
  requests[0].resolve(snapshot());
  await h.flush();
  const next = h.start('/api/runs?namespace=tenant-b');
  assert.equal(next.data, null);
  assert.equal(next.loading, true);
  assert.equal(requests[0].signal.aborted, true);
  assert.equal(h.state().data, null);
  requests[1].resolve({ items: [], total: 0 });
  await h.flush();
  assert.equal(h.state().url, '/api/runs?namespace=tenant-b');
});

test('an abandoned response cannot overwrite data for a different tenant', async (t) => {
  const requests = [];
  const h = await harness(t, (url, options) => new Promise((resolve) => requests.push({ url, ...options, resolve })));
  h.start('/api/runs?namespace=tenant-b');
  requests[1].resolve({ items: [{ uid: 'tenant-b' }], total: 1 });
  await h.flush();
  requests[0].resolve(snapshot());
  await h.flush();
  assert.equal(h.state().data.items[0].uid, 'tenant-b');
});

test('freshness distinguishes preparing, stale, and actively refreshing history', async () => {
  const { RunListFreshness } = await loaded;
  const render = (cache, loading = false) => renderToStaticMarkup(createElement(RunListFreshness, { cache, loading }));
  assert.match(render({ warming: true }), /Preparing run history/);
  assert.doesNotMatch(render({ warming: true }), /Data as of/);
  assert.match(render({ updatedAt: '2026-12-12', stale: true }), /Run history may be out of date/);
  assert.match(render({ refreshing: true }), /disabled="".*aria-busy="true".*Refreshing/);
  assert.match(render(snapshot().cache), /Data as of.*2026-12-12T12:00:00Z/);
});

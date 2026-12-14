import assert from 'node:assert/strict';
import test from 'node:test';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { build } from 'vite';

test('global incident banner filters inactive and opted-out incidents and cycles serially', async () => {
  const bundle = await build({
    configFile: false,
    logLevel: 'silent',
    ssr: { noExternal: ['react', '@patternfly/react-core'] },
    plugins: [{
      name: 'incident-banner-render-test',
      enforce: 'pre',
      resolveId(id) {
        if (id === 'react') return { id: import.meta.resolve('react'), external: true };
        if (id === '@patternfly/react-core') return '\0patternfly-stub';
      },
      load(id) {
        if (id === '\0patternfly-stub') return `
          import React from 'react';
          export const Button = ({ children, ...props }) => React.createElement('button', props, children);
        `;
      },
    }],
    build: { ssr: new URL('../src/IncidentBanner.jsx', import.meta.url).pathname, write: false },
  });
  const code = bundle.output.find((output) => output.type === 'chunk').code;
  const { default: IncidentBanner, activeBannerIncidents, nextBannerIndex, startBannerCycle, INCIDENT_BANNER_CYCLE_MS } = await import(`data:text/javascript;base64,${Buffer.from(code).toString('base64')}`);
  const incidents = [
    { id: 'one', message: 'Kerberos scans may fail.', status: 'investigating', updated: '2026-10-14T08:00:00Z', severity: 'warning', links: [{ label: 'Ticket', url: 'https://issues.example/1' }] },
    { id: 'off', message: 'Do not announce this.', status: 'investigating', showOnBanner: false },
    { id: 'closed', message: 'Already resolved.', status: 'resolved' },
    { id: 'deleted', message: 'Removed.', status: 'deleted' },
    { id: 'two', message: 'Another service issue.', status: 'monitoring', showOnBanner: true, updated: '2026-10-14T09:00:00Z', severity: 'danger', links: [{ label: 'Ticket', url: 'https://issues.example/2' }] },
  ];
  const candidates = activeBannerIncidents(incidents);
  assert.deepEqual(candidates.map(({ id }) => id), ['two', 'one']);
  assert.equal(INCIDENT_BANNER_CYCLE_MS, 8000);
  assert.equal(nextBannerIndex(1, 2), 0);
  let intervalMs = 0;
  let clearedTimer = null;
  const cleanup = startBannerCycle(() => {}, {
    setInterval(_callback, duration) { intervalMs = duration; return 42; },
    clearInterval(timer) { clearedTimer = timer; },
  });
  assert.equal(intervalMs, 8000);
  cleanup();
  assert.equal(clearedTimer, 42);

  const markup = renderToStaticMarkup(createElement(IncidentBanner, { incidents }));
  assert.match(markup, /class="compact-alert compact-alert-danger incident-announcement severity-danger"/);
  assert.match(markup, /Another service issue\./);
  assert.match(markup, /Ticket/);
  assert.match(markup, /Previous incident/);
  assert.match(markup, /Next incident/);
  assert.match(markup, /1 of 2/);
  assert.doesNotMatch(markup, /Do not announce|Already resolved|Removed\./);

  const single = renderToStaticMarkup(createElement(IncidentBanner, { incidents: [incidents[0]] }));
  assert.doesNotMatch(single, /Previous incident|Next incident|1 of 1/);
  const slackUrl = 'https://redhat-internal.slack.com/archives/C06B1LDC69X/p1797005625454269';
  const linked = renderToStaticMarkup(createElement(IncidentBanner, { incidents: [{
    ...incidents[0], message: `Release staging is paused (${slackUrl}). See https://status.example/events/123?view=full&lang=en.`,
  }] }));
  assert.ok(linked.includes(`Release staging is paused (<a href="${slackUrl}" target="_blank" rel="noopener noreferrer">Slack thread</a>).`));
  assert.match(linked, /href="https:\/\/status\.example\/events\/123\?view=full&amp;lang=en"[^>]*>status\.example<\/a>\./);
  for (const [url, prefix, suffix] of [
    ['https://en.wikipedia.org/wiki/HTTP_(protocol)', '', ''],
    ['https://en.wikipedia.org/wiki/HTTP_(protocol)', '(', ').'],
    ['https://status.example/events/(release_(stage))', '(', ').'],
    ['https://status.example/events/[release]', '[', '].'],
    ['https://status.example/events/{release}', '{', '}.'],
    ['https://[2001:db8::1]', '(', ').'],
  ]) {
    const balanced = renderToStaticMarkup(createElement(IncidentBanner, { incidents: [{
      ...incidents[0], links: [], message: `See ${prefix}${url}${suffix}`,
    }] }));
    assert.ok(balanced.includes(`See ${prefix}<a href="${url}" target="_blank" rel="noopener noreferrer">`), `Preserve destination in ${prefix}${url}${suffix}`);
    assert.ok(balanced.includes(`</a>${suffix}</span>`), `Keep enclosing punctuation outside ${url}`);
  }
  const plain = renderToStaticMarkup(createElement(IncidentBanner, { incidents: [{
    ...incidents[0], links: [], message: 'Keep https:// and javascript:alert(1) as plain text. <b>Release paused</b>',
  }] }));
  assert.match(plain, /Keep https:\/\/ and javascript:alert\(1\) as plain text\./);
  assert.match(plain, /&lt;b&gt;Release paused&lt;\/b&gt;/);
  assert.doesNotMatch(plain, /<a |<b>/);
  assert.equal(activeBannerIncidents([]).length, 0);
  const unavailable = renderToStaticMarkup(createElement(IncidentBanner, { error: 'Network failure' }));
  assert.match(unavailable, /compact-alert-info incident-announcement/);
  assert.match(unavailable, /role="status"/);
  assert.match(unavailable, /Incident information is temporarily unavailable/);
  assert.equal(renderToStaticMarkup(createElement(IncidentBanner, {})), '');
});

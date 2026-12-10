import assert from 'node:assert/strict';
import test from 'node:test';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { build } from 'vite';

const bundle = await build({
  configFile: false, logLevel: 'silent',
  plugins: [{ name: 'external-react', enforce: 'pre', resolveId(id) {
    if (id === 'react') return { id: import.meta.resolve('react'), external: true };
  } }],
  build: { ssr: new URL('../src/PipelineDocumentation.jsx', import.meta.url).pathname, write: false },
});
const code = bundle.output.find((output) => output.type === 'chunk').code;
const { PipelineDocumentation, BeforeStarting, AfterStarting, ParameterFields, parameterGroups } = await import(`data:text/javascript;base64,${Buffer.from(code).toString('base64')}`);
const render = (component, props) => renderToStaticMarkup(createElement(component, props));
const documentation = {
  beforeStart: 'Normal runs launch work.',
  afterStart: 'Follow the downstream runs.',
  sections: [{ title: 'What it checks', items: ['Source changes', 'RPM updates'] },
    { title: 'What success means', body: '<script>alert(1)</script>' }],
  scope: [{ label: 'Assembly', value: 'stream' }],
  parameterGroups: [{ title: 'Advanced options', collapsed: true, parameters: ['override', 'missing', 'override'] }],
};

test('renders readable guidance and scope as escaped text, without HTML execution', () => {
  const html = render(PipelineDocumentation, { documentation });
  assert.match(html, /<li>RPM updates<\/li>/);
  assert.match(html, /&lt;script&gt;/);
  assert.doesNotMatch(html, /<script>/);
  assert.match(html, /pipeline-guidance-info/);
  const form = render(BeforeStarting, { documentation });
  assert.match(render(AfterStarting, { documentation }), /Follow the downstream runs/);
  assert.equal(render(AfterStarting, {}), '');
  assert.match(form, /Before starting/);
  assert.match(form, /Normal runs launch work/);
  assert.match(form, /<dt>Assembly<\/dt><dd>stream<\/dd>/);
});

test('undocumented pipelines retain ungrouped fields without empty guidance', () => {
  assert.equal(render(PipelineDocumentation, {}), '');
  assert.equal(render(BeforeStarting, {}), '');
  assert.deepEqual(parameterGroups([{ name: 'group' }], null), [{ fields: [{ name: 'group' }] }]);
});

test('grouping never drops or duplicates parameters and preserves controlled values', () => {
  const parameters = [{ name: 'group', value: 'example' }, { name: 'override', value: 'owner@branch', source: 'run' },
    { name: 'new-param', value: 'new' }];
  const groups = parameterGroups(parameters, documentation);
  assert.deepEqual(groups.flatMap((group) => group.fields.map((field) => field.name)), ['group', 'new-param', 'override']);
  const html = render(ParameterFields, { parameters, documentation, renderField: (field) => createElement('textarea', {
    key: field.name, name: field.name, value: field.value, onChange() {},
  }) });
  assert.equal((html.match(/name="override"/g) || []).length, 1);
  assert.match(html, /<details[^>]* open=""/);
  assert.match(html, /owner@branch/);
});

test('advanced options collapse for defaults and open for required fields or validation errors', () => {
  const props = { documentation, parameters: [{ name: 'override', source: 'default' }],
    renderField: (field) => createElement('input', { key: field.name, name: field.name }) };
  assert.doesNotMatch(render(ParameterFields, props), / open=""/);
  assert.match(render(ParameterFields, { ...props, showAll: true }), / open=""/);
  assert.match(render(ParameterFields, { ...props, parameters: [{ name: 'override', source: 'required' }] }), / open=""/);
});

test('documentation reuses URL linking with punctuation and isolated new tabs', () => {
  const doc = { sections: [{ title: 'When to use', body: 'See https://example.com/repo?a=1&b=2, or http://example.com/help.' }] };
  const html = render(PipelineDocumentation, { documentation: doc });
  assert.equal((html.match(/<a /g) || []).length, 2);
  assert.match(html, /href="https:\/\/example.com\/repo\?a=1&amp;b=2" target="_blank" rel="noopener noreferrer"/);
  assert.match(html, /<\/a>, or/);
  assert.match(html, /<\/a>\./);
});

test('unsafe, credential-bearing, and malformed URLs remain inert and HTML stays escaped', () => {
  for (const text of ['javascript:alert(1)', 'data:text/html,test', 'file:///tmp/test', '//example.com', '/relative', 'https://', 'https://user:password@example.com/']) {
    const html = render(PipelineDocumentation, { documentation: { sections: [{ title: 'Help', body: text }] } });
    assert.doesNotMatch(html, /<a /, text);
    assert.ok(html.includes(text), text);
  }
  const html = render(PipelineDocumentation, { documentation: { sections: [{ title: 'Help', body: '<script>alert(1)</script> **plain**' }] } });
  assert.doesNotMatch(html, /<script>/);
  assert.match(html, /&lt;script&gt;/);
  assert.match(html, /\*\*plain\*\*/);
});

test('URLs render consistently in list items, scope, and Start/Rebuild guidance', () => {
  const link = 'https://example.com/repo';
  const doc = { beforeStart: link, afterStart: link, scope: [{ label: 'Source', value: link }], sections: [{ title: 'Help', items: [link] }] };
  assert.equal((render(BeforeStarting, { documentation: doc }).match(/<a /g) || []).length, 2);
  assert.equal((render(AfterStarting, { documentation: doc }).match(/<a /g) || []).length, 1);
  assert.equal((render(PipelineDocumentation, { documentation: doc }).match(/<a /g) || []).length, 1);
});

test('shipment repository URL inside parentheses is clickable in When to use', () => {
  const url = 'https://gitlab.cee.redhat.com/hybrid-platforms/art/ocp-shipment-data';
  const html = render(PipelineDocumentation, { documentation: { sections: [{ title: 'When to use', body: `Start production delivery for a shipment MR in ocp-shipment-data (${url}) after staging succeeded and all required MR approval rules are satisfied.` }] } });
  assert.ok(html.includes(`<a href="${url}" target="_blank" rel="noopener noreferrer">${url}</a>)`));
});

test('structured links show their escaped label and validate targets with safeUrl', () => {
  const url = 'https://gitlab.cee.redhat.com/hybrid-platforms/art/ocp-shipment-data';
  const html = render(PipelineDocumentation, { documentation: { sections: [{ title: 'When to use', body: ['Shipment MR in ', { label: 'ocp-shipment-data', url }, ' after staging.'] }] } });
  assert.ok(html.includes(`Shipment MR in <a href="${url}" target="_blank" rel="noopener noreferrer">ocp-shipment-data</a> after staging.`));
  for (const target of ['javascript:alert(1)', 'data:text/html,test', 'https://user:password@example.com/']) {
    const html = render(PipelineDocumentation, { documentation: { sections: [{ title: 'Help', body: [{ label: '<b>repository</b>', url: target }] }] } });
    assert.doesNotMatch(html, /<a |<b>/);
    assert.match(html, /&lt;b&gt;repository&lt;\/b&gt;/);
    assert.ok(!html.includes(target));
  }
});

test('structured emphasis renders release labels in Details and Start guidance as escaped bold text', () => {
  const before = ['Confirm ', { strong: 'stage-release-success' }, '.'];
  const after = ['Monitor ', { strong: 'prod-release-success' }, '.'];
  const doc = { beforeStart: before, afterStart: after, sections: [{ title: 'Before you start', body: before }] };
  assert.match(render(PipelineDocumentation, { documentation: doc }), /<strong>stage-release-success<\/strong>/);
  assert.match(render(BeforeStarting, { documentation: doc }), /<strong>stage-release-success<\/strong>/);
  assert.match(render(AfterStarting, { documentation: doc }), /<strong>prod-release-success<\/strong>/);
  const html = render(BeforeStarting, { documentation: { beforeStart: [{ strong: '<script>bad</script>' }] } });
  assert.match(html, /<strong>&lt;script&gt;bad&lt;\/script&gt;<\/strong>/);
  assert.doesNotMatch(html, /<script>/);
});

test('structured release labels retain their readable text', () => {
  const label = { strong: 'prod-release-success', label: 'prod-release-success' };
  const html = render(AfterStarting, { documentation: { afterStart: ['Confirm ', label, ' before continuing.'] } });
  assert.match(html, /Confirm <strong>prod-release-success<\/strong> before continuing\./);
  assert.equal(label.label, label.strong);
});

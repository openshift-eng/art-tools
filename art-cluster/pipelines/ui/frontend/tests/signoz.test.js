import assert from 'node:assert/strict';
import test from 'node:test';
import { traceHref } from '../src/signoz.js';

const id = '0123456789abcdef0123456789abcdef';
const run = { namespace: 'art-quay-tenant', pipeline: 'layered-products-scan', annotations: { 'art.openshift.io/trace-id': id } };

test('ART members can open the exact Quay trace', () => {
  for (const pipeline of ['layered-products-scan', 'build-layered-products']) {
    assert.equal(traceHref({ ...run, pipeline }, { isArtMember: true }),
      'https://signoz-observability.apps.artc2023.pc3z.p1.openshiftapps.com/trace/' + id);
  }
});

test('no trace link outside the pilot or while impersonating a tenant', () => {
  for (const session of [undefined, {}, { isArtMember: false }, { isArtMember: true, impersonatingGroup: 'quay' }]) {
    assert.equal(traceHref(run, session), null);
  }
  for (const fields of [{ namespace: 'art-oap-tenant' }, { pipeline: 'build-fbc' }, { annotations: {} },
    { annotations: { 'art.openshift.io/trace-id': 'https://example.com' } },
    { annotations: { 'art.openshift.io/trace-id': '0'.repeat(32) } }]) {
    assert.equal(traceHref({ ...run, ...fields }, { isArtMember: true }), null);
  }
});

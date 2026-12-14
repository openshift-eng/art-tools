import assert from 'node:assert/strict';
import test from 'node:test';
import { linkifyText } from '../src/incidentUtils.js';

test('URL detection trims sentence punctuation and preserves it as text', () => {
  const punctuation = '.,!?;:)]}';
  assert.deepEqual(linkifyText(`Read https://example.com/path${punctuation} next.`), [
    'Read ', { url: 'https://example.com/path', suffix: punctuation }, ' next.',
  ]);
  assert.deepEqual(linkifyText('No links here.'), ['No links here.']);
});

test('long punctuation runs preserve URLs and suffixes', () => {
  const prefix = 'https://example.com/';
  const punctuation = '.'.repeat(64_000);
  for (const suffix of ['', 'x']) {
    const input = prefix + punctuation + suffix;
    assert.deepEqual(linkifyText(input), [
      '', { url: suffix ? input : prefix, suffix: suffix ? '' : punctuation }, '',
    ]);
  }
});

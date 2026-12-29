import assert from 'node:assert/strict';
import { test } from 'node:test';

import { decodeShift } from './api.ts';
import { visitor } from './game.ts';

const shift = {
  id: 'shift',
  revision: '18446744073709551615',
  visits: [],
  visitor: 'Nori',
  needs: { Miso: 'Feed', Mochi: 'Play', Nori: null },
};

await test('server controls the visitor and revisions retain full precision', () => {
  const decoded = decodeShift(shift);
  assert.equal(visitor(decoded), 'Nori');
  assert.equal(decoded.revision, shift.revision);
  assert.equal(visitor(decodeShift({ ...shift, visitor: null })), undefined);
});

await test('invalid server responses are not treated as playable shifts', () => {
  assert.throws(() => decodeShift({ ...shift, revision: 1 }));
  assert.throws(() =>
    decodeShift({ ...shift, revision: '18446744073709551616' }),
  );
  assert.throws(() => decodeShift({ ...shift, visitor: 'Other' }));
  assert.throws(() => decodeShift({ ...shift, needs: {} }));
});

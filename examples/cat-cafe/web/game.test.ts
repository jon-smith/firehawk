import assert from 'node:assert/strict';
import { test } from 'node:test';

import { openCafe, turn, visitor } from './game.ts';

await test('care must match the selected cat’s need and only changes that cat', () => {
  const initial = openCafe();
  assert.equal(turn(initial, 'Mochi', 'Feed'), initial);
  const ready = turn(initial, 'Mochi', 'Play');
  assert.deepEqual(ready.needs, { Miso: 'Feed', Mochi: null, Nori: 'Rest' });
  assert.equal(initial.needs.Mochi, 'Play');
  assert.equal(turn(ready, 'Mochi', 'Play'), ready);
  assert.deepEqual(ready.visits, []);
});

await test('introductions require a ready cat matching the visitor', () => {
  const initial = openCafe();
  assert.equal(visitor(initial), 'Mochi');
  assert.equal(turn(initial, 'Mochi', 'Introduce'), initial);

  const wrongCatReady = turn(initial, 'Miso', 'Feed');
  assert.equal(turn(wrongCatReady, 'Miso', 'Introduce'), wrongCatReady);

  const ready = turn(wrongCatReady, 'Mochi', 'Play');
  const introduced = turn(ready, 'Mochi', 'Introduce');
  assert.deepEqual(introduced.visits, ['Mochi']);
  assert.equal(introduced.needs.Mochi, 'Rest');
  assert.equal(introduced.needs.Miso, null);
  assert.equal(visitor(introduced), 'Miso');
});

await test('five visits complete a shift; returning cats need rest and replay starts fresh', () => {
  let shift = openCafe();
  for (const cat of ['Mochi', 'Miso', 'Nori', 'Miso', 'Mochi'] as const) {
    assert.equal(visitor(shift), cat);
    const need = shift.needs[cat];
    assert.ok(need);
    if (shift.visits.includes(cat)) assert.equal(need, 'Rest');
    assert.equal(turn(shift, cat, 'Introduce'), shift);
    shift = turn(turn(shift, cat, need), cat, 'Introduce');
  }
  assert.deepEqual(shift.visits, ['Mochi', 'Miso', 'Nori', 'Miso', 'Mochi']);
  assert.equal(visitor(shift), undefined);
  assert.equal(turn(shift, 'Mochi', 'Rest'), shift);
  assert.equal(turn(shift, 'Mochi', 'Introduce'), shift);
  const replay = openCafe();
  assert.deepEqual(replay.visits, []);
  assert.deepEqual(replay.needs, { Miso: 'Feed', Mochi: 'Play', Nori: 'Rest' });
  assert.equal(visitor(replay), 'Mochi');
});

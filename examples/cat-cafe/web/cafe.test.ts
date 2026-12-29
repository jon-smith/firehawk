import assert from 'node:assert/strict';
import { test } from 'node:test';

import { interact, startCafe } from './cafe.ts';
import { type Shift } from './game.ts';

const initial: Shift = {
  id: 'shift',
  revision: '1',
  visits: [],
  visitor: 'Mochi',
  needs: { Miso: 'Feed', Mochi: 'Play', Nori: 'Rest' },
};
const ready: Shift = {
  ...initial,
  revision: '2',
  needs: { ...initial.needs, Mochi: null },
};

await test('turns wait for the server before starting the animation', () => {
  const state = startCafe(initial);
  const waiting = interact(state, { kind: 'act', action: 'Play' });
  assert.equal(waiting.interaction.kind, 'waiting');
  assert.equal(waiting.shift, initial);
  assert.equal(interact(waiting, { kind: 'act', action: 'Play' }), waiting);
  assert.equal(interact(waiting, { kind: 'select', cat: 'Miso' }), waiting);
  const moving = interact(waiting, { kind: 'played', shift: ready });
  assert.equal(moving.shift, initial);
  assert.equal(moving.interaction.kind, 'moving');
  assert.equal(interact(moving, { kind: 'finishMove' }).shift, ready);
});

await test('rejection and stale revision refresh use authoritative state', () => {
  const waiting = interact(startCafe(initial), { kind: 'act', action: 'Feed' });
  const rejected = interact(waiting, { kind: 'rejected', shift: initial });
  assert.equal(rejected.mistake, 'Feed');
  assert.equal(rejected.interaction.kind, 'playing');
  const refreshed = interact(waiting, { kind: 'refresh', shift: ready });
  assert.equal(refreshed.shift, ready);
  assert.equal(refreshed.interaction.kind, 'playing');
});

await test('help preserves progress', () => {
  const state = startCafe(ready);
  const help = interact(state, { kind: 'showHelp' });
  assert.equal(interact(help, { kind: 'act', action: 'Introduce' }), help);
  assert.deepEqual(interact(help, { kind: 'dismissOverlay' }), state);
});

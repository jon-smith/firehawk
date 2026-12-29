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

await test('live updates accept only newer revisions of the current shift', () => {
  const state = startCafe(initial);
  const updated = interact(state, { kind: 'live', shift: ready });
  assert.equal(updated.shift, ready);
  assert.equal(interact(updated, { kind: 'live', shift: initial }), updated);
  assert.equal(interact(updated, { kind: 'live', shift: ready }), updated);
  assert.equal(
    interact(updated, {
      kind: 'live',
      shift: { ...ready, id: 'other', revision: '3' },
    }),
    updated,
  );
});

await test('live updates preserve a local turn animation and apply the latest revision afterward', () => {
  const waiting = interact(startCafe(initial), { kind: 'act', action: 'Play' });
  const later = { ...ready, revision: '3' };
  const buffered = interact(waiting, { kind: 'live', shift: later });
  assert.equal(buffered.interaction, waiting.interaction);
  const moving = interact(buffered, { kind: 'played', shift: ready });
  const latest = { ...later, revision: '4' };
  const updated = interact(moving, { kind: 'live', shift: latest });
  assert.equal(updated.interaction, moving.interaction);
  assert.equal(interact(updated, { kind: 'finishMove' }).shift, latest);
  assert.equal(
    interact(buffered, { kind: 'refresh', shift: ready }).shift,
    later,
  );
});

import assert from 'node:assert/strict';
import { test } from 'node:test';

import { interact, startCafe } from './cafe.ts';
import { visitor } from './game.ts';

await test('pending turns cannot be replaced or interrupted by other interactions', () => {
  const initial = startCafe();
  const moving = interact(initial, { kind: 'act', action: 'Play' });
  assert.equal(moving.interaction.kind, 'moving');
  assert.equal(moving.shift, initial.shift);
  assert.equal(interact(moving, { kind: 'act', action: 'Play' }), moving);
  assert.equal(interact(moving, { kind: 'select', cat: 'Nori' }), moving);
  assert.equal(interact(moving, { kind: 'showHelp' }), moving);
  const ready = interact(moving, { kind: 'finishMove' });
  assert.equal(ready.shift.needs.Mochi, null);
  const introducing = interact(ready, { kind: 'act', action: 'Introduce' });
  const introduced = interact(introducing, { kind: 'finishMove' });
  assert.equal(visitor(introduced.shift), 'Miso');
  assert.equal(interact(introduced, { kind: 'finishMove' }), introduced);
});

await test('help preserves progress and repeated dismissals cannot reset an active shift', () => {
  const ready = interact(
    interact(startCafe(), { kind: 'act', action: 'Play' }),
    { kind: 'finishMove' },
  );
  const help = interact(ready, { kind: 'showHelp' });
  assert.equal(interact(help, { kind: 'act', action: 'Introduce' }), help);
  assert.deepEqual(interact(help, { kind: 'dismissOverlay' }), ready);
  assert.equal(interact(ready, { kind: 'dismissOverlay' }), ready);
});

await test('replay is available only after five successful introductions', () => {
  let state = startCafe();
  for (const cat of ['Mochi', 'Miso', 'Nori', 'Miso', 'Mochi'] as const) {
    state = interact(state, { kind: 'select', cat });
    const action = state.shift.needs[cat];
    assert.ok(action);
    state = interact(interact(state, { kind: 'act', action }), {
      kind: 'finishMove',
    });
    state = interact(interact(state, { kind: 'act', action: 'Introduce' }), {
      kind: 'finishMove',
    });
  }
  assert.equal(visitor(state.shift), undefined);
  assert.equal(interact(state, { kind: 'showHelp' }), state);
  assert.equal(interact(state, { kind: 'act', action: 'Rest' }), state);
  const replay = interact(state, { kind: 'dismissOverlay' });
  assert.deepEqual(replay, startCafe(2));
  assert.equal(interact(replay, { kind: 'dismissOverlay' }), replay);
});

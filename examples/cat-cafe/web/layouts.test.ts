import assert from 'node:assert/strict';
import test from 'node:test';

import { type Layout, floorPosition, layouts } from './layouts.ts';

void test('the classic entrance projects to the threshold in the artwork', () => {
  const point = floorPosition(layouts.classic, layouts.classic.entrance);
  const left = Number(point.left.slice(0, -1));
  const top = Number(point.top.slice(0, -1));
  assert.ok(left >= 69 && left <= 77);
  assert.ok(top >= 50 && top <= 56);
});

void test('overlapping tiles on different floors sort by floor depth', () => {
  const ground = layouts.classic.floors.ground;
  const layout: Layout = {
    ...layouts.classic,
    floors: { ground, upstairs: { ...ground, depth: 1000 } },
  };
  const lower = floorPosition(layout, { floor: 'ground', x: 2, y: 2 });
  const upper = floorPosition(layout, { floor: 'upstairs', x: 2, y: 2 });
  assert.equal(lower.left, upper.left);
  assert.equal(lower.top, upper.top);
  assert.ok(upper.zIndex > lower.zIndex);
});

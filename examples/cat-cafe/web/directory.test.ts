import assert from 'node:assert/strict';
import test from 'node:test';

import { mergeDirectory } from './directory.ts';
import { type DirectoryEntry } from './directory.ts';

function room(id: string): DirectoryEntry {
  return { id, name: id, owned: false };
}

void test('refresh adds newly created cafés and keeps previously loaded pages', () => {
  const current = {
    rooms: ['05', '04', '03', '02'].map((id) => room(id)),
    next: '02',
  };
  const page = { rooms: ['06', '05'].map((id) => room(id)), next: '05' };
  const refreshed = mergeDirectory(current, page, null);
  assert.deepEqual(
    refreshed.rooms.map((item) => item.id),
    ['06', '05', '04', '03', '02'],
  );
  assert.equal(refreshed.next, '02');
});

void test('refresh uses the new page cursor when the previously loaded list has no overlap', () => {
  const current = { rooms: ['03', '02'].map((id) => room(id)), next: '02' };
  const page = { rooms: ['06', '05'].map((id) => room(id)), next: '05' };
  assert.deepEqual(mergeDirectory(current, page, null), page);
});

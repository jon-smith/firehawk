import { type Room } from './roomData.ts';
import { isObject } from './rpc.ts';

export type DirectoryEntry = Pick<Room, 'id' | 'name' | 'owned'>;

export type DirectoryPage = {
  readonly rooms: readonly DirectoryEntry[];
  readonly next: string | null;
};

export function mergeDirectory(
  current: DirectoryPage,
  page: DirectoryPage,
  after: string | null,
): DirectoryPage {
  if (after !== null) {
    return { rooms: addCafes(current.rooms, page.rooms), next: page.next };
  }
  const boundary = page.next;
  if (
    boundary === null ||
    !current.rooms.some((room) => room.id === boundary)
  ) {
    return page;
  }
  return {
    rooms: [
      ...page.rooms,
      ...current.rooms.filter((room) => room.id < boundary),
    ],
    next: current.next,
  };
}

export function readDirectory(value: unknown): DirectoryPage {
  if (
    !isObject(value) ||
    !Array.isArray(value.items) ||
    !(value.next === null || typeof value.next === 'string')
  ) {
    throw new TypeError('Invalid café list');
  }
  return { rooms: value.items.map(readDirectoryEntry), next: value.next };
}

export function addCafes(
  current: readonly DirectoryEntry[],
  created: readonly DirectoryEntry[],
): readonly DirectoryEntry[] {
  const rooms = new Map(current.map((room) => [room.id, room]));
  for (const room of created) rooms.set(room.id, room);
  return [...rooms.values()].toSorted((first, second) =>
    second.id.localeCompare(first.id),
  );
}

export function readDirectoryEntry(value: unknown): DirectoryEntry {
  if (
    !isObject(value) ||
    typeof value.id !== 'string' ||
    typeof value.name !== 'string' ||
    typeof value.owned !== 'boolean'
  ) {
    throw new TypeError('Invalid café directory entry');
  }
  return { id: value.id, name: value.name, owned: value.owned };
}

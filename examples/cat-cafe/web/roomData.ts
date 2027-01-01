import { type LayoutId, type Tile, isLayoutId } from './layouts.ts';
import { isObject } from './rpc.ts';

export type Resident = {
  readonly id: string;
  readonly kind: 'Tabby' | 'Calico' | 'Tuxedo';
  readonly name: string;
};
export type Room = {
  readonly id: string;
  readonly name: string;
  readonly owned: boolean;
  readonly layout: LayoutId;
  readonly cats: readonly Resident[];
};
export type Avatar = {
  readonly id: string;
  readonly owner: boolean;
  readonly tile: Tile;
};
export type Visit = {
  readonly room: Room;
  readonly request: string;
  readonly avatar: string;
  readonly players: readonly Avatar[];
};
export type Direction = 'Up' | 'Down' | 'Left' | 'Right';

export function readRoom(value: unknown): Room {
  if (
    !isObject(value) ||
    typeof value.id !== 'string' ||
    typeof value.name !== 'string' ||
    typeof value.owned !== 'boolean' ||
    !isLayoutId(value.layout) ||
    !Array.isArray(value.cats)
  )
    throw new TypeError('Invalid café');
  const cats = value.cats.map((cat: unknown): Resident => {
    if (
      !isObject(cat) ||
      typeof cat.id !== 'string' ||
      typeof cat.name !== 'string' ||
      (cat.kind !== 'Tabby' && cat.kind !== 'Calico' && cat.kind !== 'Tuxedo')
    )
      throw new TypeError('Invalid cat');
    return { id: cat.id, name: cat.name, kind: cat.kind };
  });
  return {
    id: value.id,
    name: value.name,
    owned: value.owned,
    layout: value.layout,
    cats,
  };
}

export function readPlayers(value: unknown): readonly Avatar[] {
  if (!Array.isArray(value)) throw new TypeError('Invalid players');
  return value.map((avatar: unknown): Avatar => {
    if (
      !isObject(avatar) ||
      typeof avatar.id !== 'string' ||
      typeof avatar.owner !== 'boolean' ||
      !isObject(avatar.tile) ||
      typeof avatar.tile.floor !== 'string' ||
      typeof avatar.tile.x !== 'number' ||
      typeof avatar.tile.y !== 'number'
    )
      throw new TypeError('Invalid player');
    return {
      id: avatar.id,
      owner: avatar.owner,
      tile: { floor: avatar.tile.floor, x: avatar.tile.x, y: avatar.tile.y },
    };
  });
}

export function readVisit(value: unknown, request: string): Visit {
  if (!isObject(value) || typeof value.avatar !== 'string') {
    throw new TypeError('Invalid café snapshot');
  }
  return {
    room: readRoom(value.room),
    players: readPlayers(value.players),
    avatar: value.avatar,
    request,
  };
}

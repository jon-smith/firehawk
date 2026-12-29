import classic from './rooms/classic/layout.json' with { type: 'json' };
import loft from './rooms/loft/layout.json' with { type: 'json' };

type Point = {
  readonly x: number;
  readonly y: number;
};

export type Tile = Point & {
  readonly floor: string;
};

type Floor = {
  readonly label?: string;
  readonly origin: Point;
  readonly column: Point;
  readonly row: Point;
  readonly depth: number;
};

export type Layout = {
  readonly name: string;
  readonly movementHint?: string;
  readonly image: string;
  readonly size: { readonly width: number; readonly height: number };
  readonly floors: Readonly<Record<string, Floor>>;
  readonly catSpots: readonly Tile[];
};

export const layouts = { classic, loft } satisfies Readonly<
  Record<string, Layout>
>;
export type LayoutId = keyof typeof layouts;

export function isLayoutId(value: unknown): value is LayoutId {
  return typeof value === 'string' && Object.hasOwn(layouts, value);
}

export function floorPosition(layout: Layout, tile: Tile, offset = 0) {
  const floor = layout.floors[tile.floor];
  const x = floor.origin.x + tile.x * floor.column.x + tile.y * floor.row.x;
  const y = floor.origin.y + tile.x * floor.column.y + tile.y * floor.row.y;
  return {
    left: x + offset + '%',
    top: y + '%',
    zIndex: floor.depth + Math.round(y * 10),
  };
}

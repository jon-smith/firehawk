import { type Layout, floorPosition, layouts } from './layouts.ts';
import { type Direction, type Resident, type Visit } from './roomData.ts';

const images = import.meta.glob<string>('./rooms/*/*.png', {
  eager: true,
  import: 'default',
  query: '?url',
});

const catSprites = { Tabby: 0, Calico: 1, Tuxedo: 3 };
const directions = [
  { name: 'Up', arrow: '↑' },
  { name: 'Left', arrow: '←' },
  { name: 'Down', arrow: '↓' },
  { name: 'Right', arrow: '→' },
] as const;

type Moves = (direction: Direction) => Promise<void>;
type Renames = (cat: string, name: string) => Promise<void>;

function Sprite({
  column,
  row,
}: {
  readonly column: number;
  readonly row: number;
}) {
  return (
    <span
      aria-hidden="true"
      className="sprite"
      style={{
        backgroundPosition: (column * 100) / 3 + '% ' + row * 50 + '%',
      }}
    />
  );
}

function FloorCats({
  cats,
  layout,
}: {
  readonly cats: readonly Resident[];
  readonly layout: Layout;
}) {
  return cats.map((cat, index) => {
    const tile = layout.catSpots[index];
    if (tile === undefined) return null;
    return (
      <div
        key={cat.id}
        className="floor-cat"
        style={floorPosition(layout, tile)}
      >
        <span>{cat.name || cat.kind}</span>
        <Sprite column={catSprites[cat.kind]} row={0} />
      </div>
    );
  });
}

function FloorPlayers({
  visit,
  layout,
}: {
  readonly visit: Visit;
  readonly layout: Layout;
}) {
  const players = visit.players.toSorted((first, second) =>
    first.id.localeCompare(second.id),
  );
  return players.map((avatar) => {
    const { floor, x, y } = avatar.tile;
    const neighbors = players.filter(
      (player) =>
        player.tile.floor === floor &&
        player.tile.x === x &&
        player.tile.y === y,
    );
    const offset = (neighbors.indexOf(avatar) - (neighbors.length - 1) / 2) * 6;
    const column = avatar.owner ? 0 : 1 + ((avatar.id.codePointAt(0) ?? 0) % 3);
    const self = avatar.id === visit.avatar;
    const role = avatar.owner ? 'Owner' : 'Guest';
    return (
      <div
        key={avatar.id}
        className={self ? 'avatar you' : 'avatar'}
        style={floorPosition(layout, avatar.tile, offset)}
      >
        <span>{self ? 'You · ' + role : role}</span>
        <Sprite column={column} row={1} />
      </div>
    );
  });
}

function Floor({ visit }: { readonly visit: Visit }) {
  const layout = layouts[visit.room.layout];
  const image = images['./rooms/' + visit.room.layout + '/' + layout.image];
  return (
    <div
      className="room"
      style={{
        aspectRatio: layout.size.width + ' / ' + layout.size.height,
        backgroundImage:
          image === undefined
            ? undefined
            : 'url(' + JSON.stringify(image) + ')',
      }}
    >
      <FloorCats cats={visit.room.cats} layout={layout} />
      <FloorPlayers visit={visit} layout={layout} />
    </div>
  );
}

function CatName({
  cat,
  disabled,
  rename,
}: {
  readonly cat: Resident;
  readonly disabled: boolean;
  readonly rename: Renames;
}) {
  return (
    <form
      action={(form: Readonly<Pick<FormData, 'get'>>) => {
        const name = form.get('name');
        if (typeof name === 'string') void rename(cat.id, name);
      }}
    >
      <label htmlFor={cat.id}>{cat.kind}</label>
      <input
        id={cat.id}
        name="name"
        defaultValue={cat.name}
        maxLength={40}
        placeholder="Name"
        required
      />
      <button disabled={disabled}>Save</button>
    </form>
  );
}

function Controls({
  disabled,
  move,
}: {
  readonly disabled: boolean;
  readonly move: Moves;
}) {
  return (
    <div className="controls" aria-label="Movement controls">
      {directions.map((direction) => (
        <button
          key={direction.name}
          type="button"
          aria-label={'Move ' + direction.name.toLowerCase()}
          aria-disabled={disabled}
          onKeyDown={(
            event: Readonly<
              Pick<React.KeyboardEvent, 'key' | 'preventDefault'>
            >,
          ) => {
            const next = directions.find(
              (item) => 'Arrow' + item.name === event.key,
            );
            if (next === undefined) return;
            event.preventDefault();
            void move(next.name);
          }}
          onClick={() => void move(direction.name)}
        >
          {direction.arrow}
        </button>
      ))}
    </div>
  );
}

function FloorStatus({ visit }: { readonly visit: Visit }) {
  const layout: Layout = layouts[visit.room.layout];
  const player = visit.players.find((avatar) => avatar.id === visit.avatar);
  const floor =
    player === undefined ? undefined : layout.floors[player.tile.floor]?.label;
  return (
    <>
      {floor !== undefined && <output>{floor}</output>}
      {layout.movementHint !== undefined && (
        <p className="movement-hint">{layout.movementHint}</p>
      )}
    </>
  );
}

export function RoomView({
  visit,
  disabled,
  move,
  rename,
}: {
  readonly visit: Visit;
  readonly disabled: boolean;
  readonly move: Moves;
  readonly rename: Renames;
}) {
  return (
    <>
      <h2>{visit.room.name}</h2>
      <Floor visit={visit} />
      <Controls disabled={disabled} move={move} />
      <FloorStatus visit={visit} />
      <h3>Cats</h3>
      <ul className="cats">
        {visit.room.cats.map((cat) => (
          <li key={cat.id}>
            {visit.room.owned ? (
              <CatName
                key={cat.name}
                cat={cat}
                disabled={disabled}
                rename={rename}
              />
            ) : (
              <span>
                {cat.name ? cat.name + ' · ' : ''}
                {cat.kind}
              </span>
            )}
          </li>
        ))}
      </ul>
    </>
  );
}

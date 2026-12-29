import { type Direction, type Resident, type Visit } from './roomData.ts';

const catSprites = { Tabby: 0, Calico: 1, Tuxedo: 3 };
const directions = [
  { name: 'Up', arrow: '↑' },
  { name: 'Left', arrow: '←' },
  { name: 'Down', arrow: '↓' },
  { name: 'Right', arrow: '→' },
] as const;

type Moves = (direction: Direction) => Promise<void>;
type Renames = (cat: string, name: string) => Promise<void>;

function Floor({ visit }: { readonly visit: Visit }) {
  return (
    <div className="room">
      {visit.room.cats.map((cat, index) => (
        <div
          key={cat.id}
          className="floor-cat"
          style={{ left: ((index * 2 + 2.5) / 9) * 100 + '%', top: '30%' }}
        >
          <span
            className="sprite"
            style={{
              backgroundPosition: (catSprites[cat.kind] * 100) / 3 + '% 0%',
            }}
          />
          <span>{cat.name || cat.kind}</span>
        </div>
      ))}
      {visit.players.map((avatar) => (
        <span
          key={avatar.id}
          className={'avatar' + (avatar.id === visit.avatar ? ' you' : '')}
          style={{
            left: ((avatar.tile.x + 0.5) / 9) * 100 + '%',
            top: ((avatar.tile.y + 0.5) / 5) * 100 + '%',
          }}
        >
          {avatar.id === visit.avatar ? 'You' : 'Guest'}
        </span>
      ))}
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

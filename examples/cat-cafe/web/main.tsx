import '@fontsource/pixelify-sans/700.css';
import { useEffect, useState, useSyncExternalStore } from 'react';
import { createRoot } from 'react-dom/client';

import { type DirectoryEntry } from './directory.ts';
import { isLayoutId, layouts } from './layouts.ts';
import { RoomView } from './roomView.tsx';
import './style.css';
import { World } from './world.ts';

function CreateCafe({
  world,
  disabled,
}: {
  readonly world: Readonly<World>;
  readonly disabled: boolean;
}) {
  return (
    <form
      action={(form: Readonly<Pick<FormData, 'get'>>) => {
        const name = form.get('name');
        const layout = form.get('layout');
        if (typeof name === 'string' && isLayoutId(layout))
          void world.create(name, layout);
      }}
    >
      <label htmlFor="cafe-name">Café name</label>
      <input id="cafe-name" name="name" maxLength={40} required />
      <label htmlFor="cafe-layout">Layout</label>
      <select id="cafe-layout" name="layout" defaultValue="classic">
        {Object.entries(layouts).map(
          ([id, layout]: readonly [string, { readonly name: string }]) => (
            <option key={id} value={id}>
              {layout.name}
            </option>
          ),
        )}
      </select>
      <button disabled={disabled}>Create café</button>
    </form>
  );
}

function Directory({
  world,
  rooms,
  next,
  active,
  disabled,
}: {
  readonly world: Readonly<World>;
  readonly rooms: readonly DirectoryEntry[];
  readonly next: string | null;
  readonly active: string | undefined;
  readonly disabled: boolean;
}) {
  return (
    <aside>
      <h2>Cafés</h2>
      <CreateCafe world={world} disabled={disabled} />
      <ul className="cafes">
        {rooms.map((room) => (
          <li key={room.id}>
            <button
              disabled={disabled || active === room.id}
              onClick={() => void world.visit(room.id)}
            >
              {room.name}
              {room.owned ? ' · yours' : ''}
            </button>
          </li>
        ))}
      </ul>
      {next !== null && (
        <button disabled={disabled} onClick={() => void world.more()}>
          More cafés
        </button>
      )}
    </aside>
  );
}

function App() {
  const [world] = useState(() => new World());
  useEffect(() => world.start(), [world]);
  const { rooms, next, visit, connected, busy, error } = useSyncExternalStore(
    world.subscribe,
    world.snapshot,
  );
  const disabled = !connected || busy;

  return (
    <main>
      <header>
        <h1>Cat Café</h1>
        {!connected && <output>Connecting…</output>}
      </header>
      <div className="workspace">
        <Directory
          world={world}
          rooms={rooms}
          next={next}
          active={visit?.room.id}
          disabled={disabled}
        />
        <section aria-label="Current café">
          {error !== '' && <p role="alert">{error}</p>}
          {visit === null ? (
            <p>Choose a café to visit or create your own.</p>
          ) : (
            <RoomView
              visit={visit}
              disabled={disabled}
              move={world.move}
              rename={world.rename}
            />
          )}
        </section>
      </div>
    </main>
  );
}

const root = document.querySelector('#root');
if (root !== null) createRoot(root).render(<App />);

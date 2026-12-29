import '@fontsource/pixelify-sans/700.css';
import { useEffect, useReducer, useRef } from 'react';
import { createRoot } from 'react-dom/client';

import { type CafeState, interact, startCafe } from './cafe.ts';
import {
  type Action,
  type Care,
  type Cat,
  care,
  cats,
  personalities,
  shiftLength,
  visitor,
} from './game.ts';
import './style.css';

const questions = {
  Mochi: 'Which cat likes to play?',
  Miso: 'Who loves company?',
  Nori: 'Who likes a quiet nap?',
} satisfies Record<Cat, string>;

const hints = {
  Feed: 'needs a snack',
  Play: 'wants to play',
  Rest: 'needs a nap',
} satisfies Record<Care, string>;

const portraits = { Miso: 0, Mochi: 1, Nori: 3 };
const objects = { Feed: 8, Play: 9, Rest: 10 };

function Sprite({ tile }: { readonly tile: number }) {
  return (
    <span
      aria-hidden="true"
      className="sprite"
      style={{
        backgroundPosition:
          ((tile % 4) * 100) / 3 + '% ' + Math.floor(tile / 4) * 50 + '%',
      }}
    />
  );
}

function feedback(state: CafeState): string {
  const { interaction, selected, shift, mistake } = state;
  if (interaction.kind === 'moving') {
    return interaction.action === 'Introduce'
      ? 'A perfect match!'
      : selected + ' is happy!';
  }
  const need = shift.needs[selected];
  const guest = visitor(shift);
  if (!need && mistake === 'Introduce' && guest) {
    return 'Try a ' + personalities[guest].toLowerCase() + ' cat!';
  }
  return need ? selected + ' ' + hints[need] : selected + ' is ready!';
}

function useCafe() {
  const [state, dispatch] = useReducer(interact, undefined, () => startCafe());
  const { shift, selected, number, interaction } = state;
  const moving = interaction.kind === 'moving' ? interaction.action : undefined;

  useEffect(() => {
    const timer =
      interaction.kind === 'moving'
        ? window.setTimeout(
            () => {
              dispatch({ kind: 'finishMove' });
            },
            window.matchMedia('(prefers-reduced-motion: reduce)').matches
              ? 0
              : 1200,
          )
        : null;
    return () => {
      if (timer !== null) window.clearTimeout(timer);
    };
  }, [interaction]);

  return {
    shift,
    selected,
    number,
    moving,
    help: interaction.kind === 'help',
    guest: visitor(shift),
    need: shift.needs[selected],
    message: feedback(state),
    select: (cat: Cat) => {
      dispatch({ kind: 'select', cat });
    },
    act: (action: Action) => {
      dispatch({ kind: 'act', action });
    },
    showHelp: () => {
      dispatch({ kind: 'showHelp' });
    },
    dismissOverlay: () => {
      dispatch({ kind: 'dismissOverlay' });
    },
  };
}

type Props = { readonly game: Readonly<ReturnType<typeof useCafe>> };

function Header({ game }: Props) {
  const { number, shift, moving, showHelp } = game;
  return (
    <header>
      <b>☀ Shift {number}</b>
      <b aria-label={shift.visits.length + ' hearts out of ' + shiftLength}>
        {Array.from({ length: shiftLength }, (_, i) => (
          <span className={i < shift.visits.length ? 'won' : 'heart'} key={i}>
            ♥
          </span>
        ))}
      </b>
      <button
        aria-label="How to play"
        aria-disabled={Boolean(moving)}
        onClick={showHelp}
      >
        ?
      </button>
    </header>
  );
}

function Cats({ game }: Props) {
  const { selected, shift, moving, select } = game;
  return (
    <>
      {cats.map((cat) => {
        const active = selected === cat;
        const sleeping =
          cat === 'Nori' && shift.needs.Nori === 'Rest' && !(active && moving);
        return (
          <button
            className={
              'cat ' + cat + (active && moving ? ' moving ' + moving : '')
            }
            key={cat}
            aria-pressed={active}
            aria-disabled={Boolean(moving)}
            onClick={() => {
              select(cat);
            }}
          >
            <Sprite tile={sleeping ? 2 : portraits[cat]} />
            {sleeping && <i aria-hidden="true">Zz</i>}
            <strong>{cat}</strong>
          </button>
        );
      })}
    </>
  );
}

function Room({ game }: Props) {
  const { selected, act, guest, moving, shift, need } = game;
  return (
    <div className="room">
      <div className="rug" />
      <Cats game={game} />
      {care.map((action) => (
        <button
          key={action}
          className={'object ' + action}
          aria-label={action + ' ' + selected}
          aria-disabled={Boolean(moving)}
          onClick={() => {
            act(action);
          }}
        >
          <Sprite tile={objects[action]} />
        </button>
      ))}
      {guest && (
        <button
          className={'visitor' + (!need && !moving ? ' ready' : '')}
          aria-label={'Introduce ' + selected}
          aria-disabled={Boolean(moving)}
          onClick={() => {
            act('Introduce');
          }}
        >
          <Sprite tile={4 + (shift.visits.length % 4)} />
          {!need && !moving && <strong>Introduce</strong>}
        </button>
      )}
    </div>
  );
}

function Toolbar({ game }: Props) {
  const { selected, act, message, moving } = game;
  return (
    <footer>
      <div className="info">
        <Sprite tile={portraits[selected]} />
        <div>
          {selected}
          <small>{personalities[selected]}</small>
        </div>
      </div>
      {care.map((action) => (
        <button
          key={action}
          aria-disabled={Boolean(moving)}
          onClick={() => {
            act(action);
          }}
        >
          <Sprite tile={action === 'Play' ? 11 : objects[action]} />
          {action}
        </button>
      ))}
      <output>{message}</output>
    </footer>
  );
}

function Overlay({ game }: Props) {
  const { guest, shift, dismissOverlay } = game;
  const dialog = useRef<HTMLDialogElement>(null);

  useEffect(() => {
    const element = dialog.current;
    element?.showModal();
    return () => {
      element?.close();
    };
  }, []);

  return (
    <dialog
      ref={dialog}
      aria-labelledby="overlay-title"
      onCancel={(
        event: Readonly<Pick<React.SyntheticEvent, 'preventDefault'>>,
      ) => {
        event.preventDefault();
        if (guest) dismissOverlay();
      }}
    >
      <h1 id="overlay-title">{guest ? 'Cat Café' : 'Five happy visitors!'}</h1>
      <p>
        {guest
          ? 'Pick a cat and give them the care they need. Tap the visitor to introduce a ready cat. Match five requests to finish your shift.'
          : shift.visits.join(' · ')}
      </p>
      <button onClick={dismissOverlay}>
        {guest ? 'Got it' : 'Play again'}
      </button>
    </dialog>
  );
}

function Cafe() {
  const game = useCafe();
  return (
    <main>
      <div className="game">
        <Header game={game} />
        <div className="bubble" aria-live="polite">
          {game.moving === 'Introduce'
            ? 'Thank you! ♥'
            : game.guest && questions[game.guest]}
        </div>
        <Room game={game} />
        <Toolbar game={game} />
      </div>
      {(game.help || !game.guest) && <Overlay game={game} />}
    </main>
  );
}

const root = document.querySelector('#root');
if (root) createRoot(root).render(<Cafe />);

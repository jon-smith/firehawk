import { type Action, type Cat, type Shift, visitor } from './game.ts';

type Interaction =
  | { readonly kind: 'playing' }
  | { readonly kind: 'help' }
  | { readonly kind: 'waiting'; readonly action: Action }
  | { readonly kind: 'moving'; readonly action: Action; readonly next: Shift };

export type CafeState = {
  readonly shift: Shift;
  readonly deferred: Shift | null;
  readonly selected: Cat;
  readonly mistake: Action | null;
  readonly number: number;
  readonly interaction: Interaction;
};

export type CafeEvent =
  | { readonly kind: 'select'; readonly cat: Cat }
  | { readonly kind: 'act'; readonly action: Action }
  | { readonly kind: 'played'; readonly shift: Shift }
  | { readonly kind: 'rejected'; readonly shift: Shift }
  | { readonly kind: 'live'; readonly shift: Shift }
  | { readonly kind: 'refresh'; readonly shift: Shift }
  | { readonly kind: 'showHelp' }
  | { readonly kind: 'dismissOverlay' }
  | { readonly kind: 'finishMove' };

export function startCafe(shift: Shift, number = 1): CafeState {
  return {
    shift,
    deferred: null,
    selected: 'Mochi',
    mistake: null,
    number,
    interaction: { kind: 'playing' },
  };
}

function newerShift(current: Shift, candidate: Shift | null): Shift {
  return candidate?.id === current.id &&
    BigInt(candidate.revision) > BigInt(current.revision)
    ? candidate
    : current;
}

function handleTurn(
  state: CafeState,
  action: Action,
  event: CafeEvent,
): CafeState {
  if (event.kind === 'played') {
    return {
      ...state,
      interaction: {
        kind: 'moving',
        action: action,
        next: event.shift,
      },
    };
  }
  if (event.kind === 'rejected') {
    return {
      ...state,
      shift: newerShift(event.shift, state.deferred),
      deferred: null,
      mistake: action,
      interaction: { kind: 'playing' },
    };
  }
  return state;
}

function applyLiveShift(state: CafeState, shift: Shift): CafeState {
  const latest = newerShift(state.shift, state.deferred);
  if (newerShift(latest, shift) === latest) return state;
  const { kind } = state.interaction;
  if (kind === 'waiting' || kind === 'moving') {
    return { ...state, deferred: shift };
  }
  return { ...state, shift, mistake: null };
}

export function interact(state: CafeState, event: CafeEvent): CafeState {
  const { shift, interaction } = state;
  if (event.kind === 'live') return applyLiveShift(state, event.shift);
  if (event.kind === 'refresh') {
    return {
      ...state,
      shift: newerShift(newerShift(shift, event.shift), state.deferred),
      deferred: null,
      mistake: null,
      interaction: { kind: 'playing' },
    };
  }
  if (interaction.kind === 'waiting')
    return handleTurn(state, interaction.action, event);
  if (interaction.kind === 'moving') {
    if (event.kind !== 'finishMove') return state;
    return {
      ...state,
      shift: newerShift(interaction.next, state.deferred),
      deferred: null,
      mistake: null,
      interaction: { kind: 'playing' },
    };
  }
  if (!visitor(shift)) return state;
  if (interaction.kind === 'help') {
    return event.kind === 'dismissOverlay'
      ? { ...state, interaction: { kind: 'playing' } }
      : state;
  }
  switch (event.kind) {
    case 'select':
      return { ...state, selected: event.cat, mistake: null };
    case 'act':
      return {
        ...state,
        interaction: { kind: 'waiting', action: event.action },
      };
    case 'showHelp':
      return { ...state, interaction: { kind: 'help' } };
    case 'dismissOverlay':
    case 'finishMove':
    case 'played':
    case 'rejected':
      return state;
  }
  return state;
}

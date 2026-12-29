import { type Action, type Cat, type Shift, visitor } from './game.ts';

type Interaction =
  | { readonly kind: 'playing' }
  | { readonly kind: 'help' }
  | { readonly kind: 'waiting'; readonly action: Action }
  | { readonly kind: 'moving'; readonly action: Action; readonly next: Shift };

export type CafeState = {
  readonly shift: Shift;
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
  | { readonly kind: 'refresh'; readonly shift: Shift }
  | { readonly kind: 'showHelp' }
  | { readonly kind: 'dismissOverlay' }
  | { readonly kind: 'finishMove' };

export function startCafe(shift: Shift, number = 1): CafeState {
  return {
    shift,
    selected: 'Mochi',
    mistake: null,
    number,
    interaction: { kind: 'playing' },
  };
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
      shift: event.shift,
      mistake: action,
      interaction: { kind: 'playing' },
    };
  }
  return state;
}

export function interact(state: CafeState, event: CafeEvent): CafeState {
  const { shift, interaction } = state;
  if (event.kind === 'refresh') {
    return {
      ...state,
      shift: event.shift,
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
      shift: interaction.next,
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

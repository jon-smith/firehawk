import {
  type Action,
  type Cat,
  type Shift,
  openCafe,
  turn,
  visitor,
} from './game.ts';

type Interaction =
  | { readonly kind: 'playing' }
  | { readonly kind: 'help' }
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
  | { readonly kind: 'showHelp' }
  | { readonly kind: 'dismissOverlay' }
  | { readonly kind: 'finishMove' };

export function startCafe(number = 1): CafeState {
  return {
    shift: openCafe(),
    selected: 'Mochi',
    mistake: null,
    number,
    interaction: { kind: 'playing' },
  };
}

export function interact(state: CafeState, event: CafeEvent): CafeState {
  const { shift, selected, interaction } = state;
  if (interaction.kind === 'moving') {
    if (event.kind !== 'finishMove') return state;
    return {
      ...state,
      shift: interaction.next,
      mistake: null,
      interaction: { kind: 'playing' },
    };
  }
  if (!visitor(shift)) {
    return event.kind === 'dismissOverlay'
      ? startCafe(state.number + 1)
      : state;
  }
  if (interaction.kind === 'help') {
    return event.kind === 'dismissOverlay'
      ? { ...state, interaction: { kind: 'playing' } }
      : state;
  }
  switch (event.kind) {
    case 'select':
      return { ...state, selected: event.cat, mistake: null };
    case 'act': {
      const next = turn(shift, selected, event.action);
      return next === shift
        ? { ...state, mistake: event.action }
        : {
            ...state,
            interaction: { kind: 'moving', action: event.action, next },
          };
    }
    case 'showHelp':
      return { ...state, interaction: { kind: 'help' } };
    case 'dismissOverlay':
    case 'finishMove':
      break;
  }
  return state;
}

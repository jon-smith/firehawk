export const cats = ['Miso', 'Mochi', 'Nori'] as const;
export type Cat = (typeof cats)[number];

export const care = ['Feed', 'Play', 'Rest'] as const;
export type Care = (typeof care)[number];
export type Action = Care | 'Introduce';

export const personalities = {
  Miso: 'Sociable',
  Mochi: 'Playful',
  Nori: 'Sleepy',
} satisfies Record<Cat, string>;

const requests = [
  'Mochi',
  'Miso',
  'Nori',
  'Miso',
  'Mochi',
] as const satisfies readonly Cat[];
export const shiftLength = requests.length;

export type Shift = {
  readonly visits: readonly Cat[];
  readonly needs: Readonly<Record<Cat, Care | null>>;
};

export function openCafe(): Shift {
  return { visits: [], needs: { Miso: 'Feed', Mochi: 'Play', Nori: 'Rest' } };
}

export function visitor(shift: Shift): Cat | undefined {
  return requests.at(shift.visits.length);
}

export function turn(shift: Shift, cat: Cat, action: Action): Shift {
  const guest = visitor(shift);
  if (!guest) return shift;
  if (action === 'Introduce') {
    if (cat !== guest || shift.needs[cat]) return shift;
    return {
      visits: [...shift.visits, cat],
      needs: { ...shift.needs, [cat]: 'Rest' },
    };
  }
  if (action !== shift.needs[cat]) return shift;
  return { ...shift, needs: { ...shift.needs, [cat]: null } };
}

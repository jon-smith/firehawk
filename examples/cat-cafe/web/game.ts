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

export const shiftLength = 5;

export type Shift = {
  readonly id: string;
  readonly revision: string;
  readonly visits: readonly Cat[];
  readonly visitor: Cat | null;
  readonly needs: Readonly<Record<Cat, Care | null>>;
};

export function visitor(shift: Shift): Cat | undefined {
  return shift.visitor ?? undefined;
}

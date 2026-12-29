import { type Action, type Care, type Cat, type Shift } from './game.ts';
import { RpcClient, isObject } from './rpc.ts';

function isCat(value: unknown): value is Cat {
  return value === 'Miso' || value === 'Mochi' || value === 'Nori';
}

function isNeed(value: unknown): value is Care | null {
  return (
    value === null || value === 'Feed' || value === 'Play' || value === 'Rest'
  );
}

function isRevision(value: unknown): value is string {
  return (
    typeof value === 'string' &&
    /^[1-9][0-9]{0,19}$/u.test(value) &&
    BigInt(value) <= 18446744073709551615n
  );
}

export function decodeShift(value: unknown): Shift {
  if (
    !isObject(value) ||
    typeof value.id !== 'string' ||
    !value.id ||
    !isRevision(value.revision) ||
    !Array.isArray(value.visits) ||
    !value.visits.every(isCat) ||
    !(value.visitor === null || isCat(value.visitor)) ||
    !isObject(value.needs) ||
    !isNeed(value.needs.Miso) ||
    !isNeed(value.needs.Mochi) ||
    !isNeed(value.needs.Nori)
  ) {
    throw new Error('Invalid shift response');
  }
  return {
    id: value.id,
    revision: value.revision,
    visits: value.visits,
    visitor: value.visitor,
    needs: {
      Miso: value.needs.Miso,
      Mochi: value.needs.Mochi,
      Nori: value.needs.Nori,
    },
  };
}

export type TurnResult = {
  readonly kind: 'played' | 'rejected';
  readonly shift: Shift;
};

export class CafeApi {
  private readonly rpc: Readonly<RpcClient>;

  constructor(rpc: Readonly<RpcClient>) {
    this.rpc = rpc;
  }

  async open(): Promise<Shift> {
    return decodeShift(await this.rpc.call('cat_cafe_shifts.open_shift', null));
  }

  async get(id: string): Promise<Shift> {
    return decodeShift(await this.rpc.call('cat_cafe_shifts.get', { id }));
  }

  async subscribe(id: string): Promise<Shift> {
    return decodeShift(
      await this.rpc.call('cat_cafe_shifts.subscribe', { id }),
    );
  }

  onShift(listener: (shift: Shift) => void): void {
    this.rpc.onEvent((event) => {
      if (event.event === 'subscription_gap') {
        this.rpc.close();
        return;
      }
      if (event.event !== 'shift_updated')
        throw new Error('Unknown shift event');
      listener(decodeShift(event.shift));
    });
  }

  async play(shift: Shift, cat: Cat, action: Action): Promise<TurnResult> {
    const value = await this.rpc.call('cat_cafe_shifts.play_turn', {
      id: shift.id,
      revision: shift.revision,
      turn: { cat, action: action === 'Introduce' ? action : { Care: action } },
    });
    if (
      !isObject(value) ||
      !(value.kind === 'played' || value.kind === 'rejected')
    ) {
      throw new Error('Invalid turn response');
    }
    return { kind: value.kind, shift: decodeShift(value.shift) };
  }

  close(): void {
    this.rpc.close();
  }
}

import {
  type Direction,
  type Room,
  type Visit,
  readPlayers,
  readRoom,
} from './roomData.ts';
import { RpcClient, isObject } from './rpc.ts';
import { RpcError } from './rpcError.ts';

type WorldState = {
  readonly rooms: readonly Room[];
  readonly next: string | null;
  readonly visit: Visit | null;
  readonly connected: boolean;
  readonly busy: boolean;
  readonly error: string;
};

type RoomUpdates = Partial<Pick<Visit, 'room' | 'players'>>;

export class World {
  private state: WorldState = {
    rooms: [],
    next: null,
    visit: null,
    connected: false,
    busy: false,
    error: '',
  };
  private readonly listeners = new Set<() => void>();
  private rpc: RpcClient | null = null;
  private request: string | undefined;
  private updates: RoomUpdates = {};
  private retry: ReturnType<typeof setTimeout> | undefined;
  private generation = 0;

  readonly snapshot = (): WorldState => this.state;

  readonly subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  };

  readonly start = (): (() => void) => {
    const generation = ++this.generation;
    void this.connect(generation);
    return () => {
      this.generation += 1;
      clearTimeout(this.retry);
      const rpc = this.rpc;
      this.rpc = null;
      rpc?.close();
    };
  };

  private update(patch: Readonly<Partial<WorldState>>): void {
    this.state = { ...this.state, ...patch };
    for (const listener of this.listeners) listener();
  }

  private reconnect(generation: number): void {
    if (generation !== this.generation) return;
    this.update({ connected: false });
    this.retry = setTimeout(() => {
      void this.connect(generation);
    }, 750);
  }

  private async connect(generation: number): Promise<void> {
    let rpc: RpcClient | null = null;
    try {
      const token =
        localStorage.getItem('cat-cafe-token') ?? crypto.randomUUID();
      localStorage.setItem('cat-cafe-token', token);
      const url = new URL('/ws', location.href);
      url.protocol = location.protocol === 'https:' ? 'wss:' : 'ws:';
      rpc = await RpcClient.connect(url.href, token);
      if (generation !== this.generation) {
        rpc.close();
        return;
      }
      this.rpc = rpc;
      rpc.onDisconnect(() => {
        if (this.rpc !== rpc) return;
        this.rpc = null;
        this.reconnect(generation);
      });
      rpc.onEvent((event) => {
        if (rpc !== null && this.rpc === rpc) this.onEvent(rpc, event);
      });
      await this.list(rpc);
      await this.resume(rpc);
      if (this.rpc === rpc) this.update({ connected: true, error: '' });
    } catch {
      if (rpc === null) this.reconnect(generation);
      else rpc.close();
    }
  }

  private onEvent(
    rpc: Readonly<RpcClient>,
    event: Readonly<Record<string, unknown>>,
  ): void {
    if (event.request !== this.request) return;
    switch (event.event) {
      case 'room_gap':
        rpc.close();
        return;
      case 'room_updated':
        this.updates = { ...this.updates, room: readRoom(event.room) };
        break;
      case 'players_updated':
        this.updates = { ...this.updates, players: readPlayers(event.players) };
        break;
      default:
        throw new TypeError('Invalid café event');
    }
    const visit = this.state.visit;
    if (visit !== null && visit.request === this.request) {
      this.update({ visit: { ...visit, ...this.updates } });
    }
  }

  private async list(
    rpc: Readonly<RpcClient>,
    after: string | null = null,
  ): Promise<void> {
    const page = await rpc.call('cafes.list', { after });
    if (this.rpc !== rpc) return;
    if (
      !isObject(page) ||
      !Array.isArray(page.items) ||
      !(page.next === null || typeof page.next === 'string')
    ) {
      throw new TypeError('Invalid café list');
    }
    const items = page.items.map(readRoom);
    this.update({
      rooms: after === null ? items : [...this.state.rooms, ...items],
      next: page.next,
    });
  }

  private async resume(rpc: Readonly<RpcClient>): Promise<void> {
    const cafe = sessionStorage.getItem('cat-cafe-room');
    if (cafe === null || this.rpc !== rpc) return;
    try {
      await this.enter(rpc, cafe);
    } catch (failure) {
      if (this.rpc !== rpc) return;
      if (!(failure instanceof RpcError) || failure.code !== 'not_found')
        throw failure;
      sessionStorage.removeItem('cat-cafe-room');
      this.update({ visit: null });
    }
  }

  private async enter(rpc: Readonly<RpcClient>, cafe: string): Promise<void> {
    const request = crypto.randomUUID();
    const previous = this.request;
    this.request = request;
    this.updates = {};
    try {
      const snapshot = await rpc.call('cafes.subscribe', { cafe, request });
      if (this.rpc !== rpc || this.request !== request) return;
      if (!isObject(snapshot) || typeof snapshot.avatar !== 'string') {
        throw new TypeError('Invalid café snapshot');
      }
      sessionStorage.setItem('cat-cafe-room', cafe);
      this.update({
        visit: {
          room: this.updates.room ?? readRoom(snapshot.room),
          players: this.updates.players ?? readPlayers(snapshot.players),
          avatar: snapshot.avatar,
          request,
        },
      });
    } catch (failure) {
      if (this.rpc === rpc) this.request = previous;
      throw failure;
    }
  }

  private async run(
    operation: (rpc: Readonly<RpcClient>) => Promise<unknown>,
  ): Promise<void> {
    const rpc = this.rpc;
    if (rpc === null || this.state.busy || !this.state.connected) return;
    this.update({ busy: true, error: '' });
    try {
      await operation(rpc);
    } catch {
      if (this.rpc === rpc)
        this.update({ error: 'That action failed. Try again.' });
    } finally {
      this.update({ busy: false });
    }
  }

  readonly visit = (id: string): Promise<void> =>
    this.run((rpc) => this.enter(rpc, id));

  readonly more = (): Promise<void> =>
    this.run((rpc) => this.list(rpc, this.state.next));

  readonly create = (name: string): Promise<void> =>
    this.run(async (rpc) => {
      const room = readRoom(await rpc.call('cafes.create', { name }));
      await this.enter(rpc, room.id);
      await this.list(rpc);
    });

  private async withinVisit(
    route: string,
    input: Readonly<Record<string, unknown>>,
  ): Promise<void> {
    const visit = this.state.visit;
    if (visit !== null)
      await this.run((rpc) =>
        rpc.call(route, { ...input, request: visit.request }),
      );
  }

  readonly move = (direction: Direction): Promise<void> =>
    this.withinVisit('cafes.move', { direction });

  readonly rename = (cat: string, name: string): Promise<void> =>
    this.withinVisit('cafes.rename', { cat, name });
}

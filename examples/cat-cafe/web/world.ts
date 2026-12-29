import {
  type DirectoryEntry,
  type DirectoryPage,
  addCafes,
  mergeDirectory,
  readDirectory,
  readDirectoryEntry,
} from './directory.ts';
import { type LayoutId } from './layouts.ts';
import {
  type Direction,
  type Visit,
  readPlayers,
  readRoom,
} from './roomData.ts';
import { RpcClient, isObject } from './rpc.ts';
import { RpcError } from './rpcError.ts';

type WorldState = {
  readonly rooms: readonly DirectoryEntry[];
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
  private directoryRequest: string | null = null;
  private directoryQueue: Promise<void> = Promise.resolve();
  private directoryBuffer: readonly DirectoryEntry[] | null = null;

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
    document.addEventListener('visibilitychange', this.syncDirectory);
    return () => {
      document.removeEventListener('visibilitychange', this.syncDirectory);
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
      this.directoryRequest = null;
      rpc.onDisconnect(() => {
        if (this.rpc !== rpc) return;
        this.rpc = null;
        this.reconnect(generation);
      });
      rpc.onEvent((event) => {
        if (rpc !== null && this.rpc === rpc) this.onEvent(rpc, event);
      });
      await this.resume(rpc);
      if (this.rpc === rpc) {
        this.update({ connected: true, error: '' });
        this.syncDirectory();
      }
    } catch {
      if (rpc === null) this.reconnect(generation);
      else rpc.close();
    }
  }

  private onEvent(
    rpc: Readonly<RpcClient>,
    event: Readonly<Record<string, unknown>>,
  ): void {
    if (
      event.event === 'directory_created' ||
      event.event === 'directory_gap'
    ) {
      this.onDirectoryEvent(rpc, event);
      return;
    }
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

  private async list(rpc: Readonly<RpcClient>, after: string): Promise<void> {
    const page = readDirectory(await rpc.call('cafes.list', { after }));
    if (this.rpc === rpc) this.update(mergeDirectory(this.state, page, after));
  }

  private readonly syncDirectory = (): void => {
    const rpc = this.rpc;
    if (rpc === null || !this.state.connected) return;
    this.directoryQueue = this.directoryQueue
      .then(() => this.syncDirectoryFor(rpc))
      .catch(() => {
        if (rpc === this.rpc) rpc.close();
      });
  };

  private async syncDirectoryFor(rpc: Readonly<RpcClient>): Promise<void> {
    if (rpc !== this.rpc) return;
    const visible = !document.hidden;
    if (visible !== (this.directoryRequest !== null)) {
      await this.watchDirectory(rpc, visible ? crypto.randomUUID() : null);
    }
  }

  private async watchDirectory(
    rpc: Readonly<RpcClient>,
    request: string | null,
  ): Promise<void> {
    this.directoryRequest = request;
    this.directoryBuffer = request === null ? null : [];
    const result = await rpc.call('cafes.watch_directory', { request });
    if (this.rpc !== rpc || request === null) return;
    const page: DirectoryPage = readDirectory(result);
    const directory = mergeDirectory(this.state, page, null);
    this.update({
      ...directory,
      rooms: addCafes(directory.rooms, this.directoryBuffer ?? []),
    });
    this.directoryBuffer = null;
  }

  private onDirectoryEvent(
    rpc: Readonly<RpcClient>,
    event: Readonly<Record<string, unknown>>,
  ): void {
    if (
      this.directoryRequest === null ||
      event.request !== this.directoryRequest
    )
      return;
    if (event.event === 'directory_gap') {
      rpc.close();
      return;
    }
    if (!Array.isArray(event.rooms))
      throw new TypeError('Invalid directory update');
    const rooms = event.rooms.map(readDirectoryEntry);
    if (this.directoryBuffer === null) {
      this.update({ rooms: addCafes(this.state.rooms, rooms) });
    } else {
      this.directoryBuffer = addCafes(this.directoryBuffer, rooms);
    }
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
    this.run(async (rpc) => {
      if (this.state.next !== null) await this.list(rpc, this.state.next);
    });

  readonly create = (name: string, layout: LayoutId): Promise<void> =>
    this.run(async (rpc) => {
      const room = readRoom(await rpc.call('cafes.create', { name, layout }));
      await this.enter(rpc, room.id);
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

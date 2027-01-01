import assert from 'node:assert/strict';
import { test } from 'node:test';

import { RpcClient } from './rpc.ts';
import { World } from './world.ts';

class FakeSocket extends EventTarget {
  static readonly OPEN = 1;
  static current: FakeSocket | undefined;
  readyState = FakeSocket.OPEN;
  readonly sent: string[] = [];

  constructor() {
    super();
    FakeSocket.current = this;
    queueMicrotask(() => {
      this.dispatchEvent(new Event('open'));
    });
  }

  send(text: string): void {
    this.sent.push(text);
  }

  respond(value: unknown): void {
    this.dispatchEvent(
      new MessageEvent('message', { data: JSON.stringify(value) }),
    );
  }

  close(): void {
    this.readyState = 3;
    this.dispatchEvent(new Event('close'));
  }
}

await test('events interleave with correlated responses and lost requests are not replayed', async () => {
  const original = globalThis.WebSocket;
  Object.defineProperty(globalThis, 'WebSocket', {
    value: FakeSocket,
    configurable: true,
    writable: true,
  });
  try {
    const connecting = RpcClient.connect('ws://example.test/ws', 'token');
    const socket = FakeSocket.current;
    assert.ok(socket);
    await Promise.resolve();
    assert.deepEqual(socket.sent, ['{"token":"token"}']);
    socket.respond({ authenticated: true });
    const client = await connecting;
    const events: unknown[] = [];
    client.onEvent((event) => {
      events.push(event);
    });
    const first = client.call('first', {});
    const second = client.call('second', {});
    socket.respond({ id: '2', status: 'ok', result: 'second' });
    const update = { event: 'shift_updated', shift: { revision: '2' } };
    socket.respond(update);
    socket.respond({ id: '1', status: 'ok', result: 'first' });
    assert.deepEqual(await Promise.all([first, second]), ['first', 'second']);
    assert.deepEqual(events, [update]);
    const lost = client.call('write', {});
    const rejection = assert.rejects(lost, { message: 'outcome_unknown' });
    socket.close();
    await rejection;
    assert.equal(socket.sent.length, 4);
    await assert.rejects(client.call('write', {}), {
      message: 'connection_closed',
    });
    assert.equal(socket.sent.length, 4);
  } finally {
    Object.defineProperty(globalThis, 'WebSocket', {
      value: original,
      configurable: true,
      writable: true,
    });
  }
});

function replaceGlobals(values: Readonly<Record<string, unknown>>): () => void {
  const descriptors = Object.entries(values).map(
    ([key, value]: readonly [string, unknown]) => {
      const previous = Object.getOwnPropertyDescriptor(globalThis, key);
      Object.defineProperty(globalThis, key, { configurable: true, value });
      return { key, previous };
    },
  );
  return () => {
    for (const { key, previous } of descriptors) {
      if (previous === undefined) Reflect.deleteProperty(globalThis, key);
      else Object.defineProperty(globalThis, key, previous);
    }
  };
}

async function flushMessages(): Promise<void> {
  await new Promise<void>((resolve) => {
    setImmediate(resolve);
  });
}

async function enterTestRoom() {
  const socket = FakeSocket.current;
  assert.ok(socket);
  await flushMessages();
  socket.respond({ authenticated: true });
  await flushMessages();
  const player = {
    id: 'avatar',
    owner: true,
    tile: { floor: 'ground', x: 3, y: 1 },
  };
  const room = {
    id: 'cafe',
    name: 'Loft',
    owned: true,
    layout: 'loft',
    cats: [],
  };
  socket.respond({
    id: '1',
    status: 'ok',
    result: { room, avatar: player.id, players: [player] },
  });
  await flushMessages();
  return { socket, player };
}

await test('moving updates the avatar without toggling busy controls', async () => {
  const restore = replaceGlobals({
    WebSocket: FakeSocket,
    location: { href: 'http://localhost/' },
    document: Object.assign(new EventTarget(), { hidden: true }),
    localStorage: { getItem: () => 'token', setItem: () => null },
    sessionStorage: { getItem: () => 'cafe', setItem: () => null },
  });
  const world = new World();
  const stop = world.start();
  try {
    const { socket, player } = await enterTestRoom();
    const visit = world.snapshot().visit;
    assert.ok(visit);
    assert.equal(world.snapshot().connected, true);
    const observedBusy: boolean[] = [];
    world.subscribe(() => {
      observedBusy.push(world.snapshot().busy);
    });

    const movement = world.move('Right');
    await world.move('Right');
    assert.equal(socket.sent.length, 3);
    const moved = { ...player, tile: { ...player.tile, x: 4 } };
    socket.respond({
      event: 'players_updated',
      request: visit.request,
      players: [moved],
    });
    socket.respond({ id: '2', status: 'ok', result: null });
    await movement;

    assert.deepEqual(world.snapshot().visit?.players, [moved]);
    assert.deepEqual(observedBusy, [false]);
  } finally {
    stop();
    restore();
  }
});

import assert from 'node:assert/strict';
import { test } from 'node:test';

import { RpcClient } from './rpc.ts';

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

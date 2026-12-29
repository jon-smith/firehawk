import { RpcError } from './rpcError.ts';

export function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

type Pending = {
  readonly resolve: (value: unknown) => void;
  readonly reject: (reason: Readonly<Error>) => void;
  readonly timer: ReturnType<typeof setTimeout>;
};

export class RpcClient {
  private readonly pending = new Map<string, Pending>();
  private nextId = 0;
  private eventListener?: (event: Readonly<Record<string, unknown>>) => void;

  private readonly socket: Readonly<WebSocket>;

  private constructor(socket: Readonly<WebSocket>) {
    this.socket = socket;
    socket.addEventListener(
      'message',
      (event: Readonly<Pick<MessageEvent<unknown>, 'data'>>) => {
        this.receive(event.data);
      },
    );
    socket.addEventListener('close', () => {
      this.failPending();
    });
    socket.addEventListener('error', () => {
      this.close();
    });
  }

  static async connect(url: string, token: string): Promise<RpcClient> {
    const socket = new WebSocket(url);
    await new Promise<void>((resolve, reject) => {
      const timeout = setTimeout(() => {
        socket.close();
        reject(new RpcError('connection_timeout'));
      }, 8000);
      const fail = () => {
        clearTimeout(timeout);
        reject(new RpcError('connection_failed'));
      };
      socket.addEventListener(
        'open',
        () => {
          socket.send(JSON.stringify({ token }));
        },
        { once: true },
      );
      socket.addEventListener('error', fail, { once: true });
      socket.addEventListener('close', fail, { once: true });
      socket.addEventListener(
        'message',
        (event: Readonly<Pick<MessageEvent<unknown>, 'data'>>) => {
          clearTimeout(timeout);
          if (event.data === '{"authenticated":true}') resolve();
          else {
            socket.close();
            reject(new RpcError('authentication_failed'));
          }
        },
        { once: true },
      );
    });
    return new RpcClient(socket);
  }

  call(route: string, input: unknown): Promise<unknown> {
    if (this.socket.readyState !== WebSocket.OPEN) {
      return Promise.reject(new RpcError('connection_closed'));
    }
    const id = String(++this.nextId);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.close();
      }, 10000);
      this.pending.set(id, { resolve, reject, timer });
      try {
        this.socket.send(JSON.stringify({ id, route, input }));
      } catch {
        this.close();
      }
    });
  }

  onEvent(listener: (event: Readonly<Record<string, unknown>>) => void): void {
    this.eventListener = listener;
  }

  onDisconnect(listener: () => void): void {
    this.socket.addEventListener('close', listener, { once: true });
  }

  close(): void {
    this.failPending();
    this.socket.close();
  }

  private failPending(): void {
    for (const pending of this.pending.values()) {
      clearTimeout(pending.timer);
      pending.reject(new RpcError('outcome_unknown'));
    }
    this.pending.clear();
  }

  private receive(data: unknown): void {
    try {
      if (typeof data !== 'string') throw new TypeError('Invalid response');
      const response: unknown = JSON.parse(data);
      if (
        isObject(response) &&
        typeof response.event === 'string' &&
        !('id' in response)
      ) {
        if (!this.eventListener) throw new Error('Unexpected event');
        this.eventListener(response);
        return;
      }
      if (!isObject(response) || typeof response.id !== 'string')
        throw new Error('Invalid response');
      const pending = this.pending.get(response.id);
      if (!pending) throw new Error('Unexpected response');
      if (response.status === 'ok' && 'result' in response) {
        pending.resolve(response.result);
      } else if (
        response.status === 'error' &&
        typeof response.error === 'string'
      ) {
        pending.reject(new RpcError(response.error));
      } else {
        throw new Error('Invalid response');
      }
      clearTimeout(pending.timer);
      this.pending.delete(response.id);
    } catch {
      this.close();
    }
  }
}

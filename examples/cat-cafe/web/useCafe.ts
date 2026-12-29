import { useCallback, useEffect, useRef, useState } from 'react';

import { CafeApi } from './api.ts';
import { type CafeEvent, type CafeState, interact, startCafe } from './cafe.ts';
import { type Action, type Cat, visitor } from './game.ts';
import { RpcClient, isObject } from './rpc.ts';
import { RpcError } from './rpcError.ts';

const tokenKey = 'cat-cafe-token';
const shiftKey = 'cat-cafe-shift';

function token(): string {
  const saved = localStorage.getItem(tokenKey);
  if (saved !== null) return saved;
  const created = crypto.randomUUID();
  localStorage.setItem(tokenKey, created);
  localStorage.removeItem(shiftKey);
  return created;
}

function saveShift(state: CafeState): void {
  localStorage.setItem(
    shiftKey,
    JSON.stringify({ id: state.shift.id, number: state.number }),
  );
}

async function resume(api: Readonly<CafeApi>): Promise<CafeState> {
  const saved: unknown = JSON.parse(localStorage.getItem(shiftKey) ?? 'null');
  if (
    isObject(saved) &&
    typeof saved.id === 'string' &&
    typeof saved.number === 'number' &&
    Number.isSafeInteger(saved.number) &&
    saved.number > 0
  ) {
    try {
      return startCafe(await api.subscribe(saved.id), saved.number);
    } catch (error) {
      if (!(error instanceof RpcError && error.code === 'not_found'))
        throw error;
    }
  }
  return openShift(api, 1);
}

async function openShift(
  api: Readonly<CafeApi>,
  number: number,
): Promise<CafeState> {
  const opened = startCafe(await api.open(), number);
  saveShift(opened);
  return startCafe(await api.subscribe(opened.shift.id), number);
}

function useSession() {
  const [state, setState] = useState<CafeState | null>(null);
  const [error, setError] = useState<string | null>(null);
  const apiRef = useRef<CafeApi | null>(null);
  const dispatch = useCallback((event: CafeEvent) => {
    setState((current) => current && interact(current, event));
  }, []);

  useEffect(() => {
    let cancelled = false;
    const connect = async () => {
      const url = new URL('/ws', location.href);
      url.protocol = location.protocol === 'https:' ? 'wss:' : 'ws:';
      const rpc = await RpcClient.connect(url.href, token());
      const api = new CafeApi(rpc);
      if (cancelled) {
        api.close();
        return;
      }
      apiRef.current = api;
      rpc.onDisconnect(() => {
        if (!cancelled)
          setError('Connection lost. Reconnect to check your shift.');
      });
      api.onShift((shift) => {
        if (!cancelled) dispatch({ kind: 'live', shift });
      });
      const resumed = await resume(api);
      if (!cancelled) setState(resumed);
    };
    void connect().catch(() => {
      if (!cancelled)
        setError('Could not load your shift. Check the server and reconnect.');
    });
    return () => {
      cancelled = true;
      apiRef.current?.close();
      apiRef.current = null;
    };
  }, [dispatch]);
  return { state, setState, error, setError, apiRef, dispatch };
}

function useAnimation(
  state: CafeState | null,
  dispatch: (event: CafeEvent) => void,
): void {
  const interaction = state?.interaction;
  useEffect(() => {
    const timer =
      interaction?.kind === 'moving'
        ? window.setTimeout(
            () => {
              dispatch({ kind: 'finishMove' });
            },
            window.matchMedia('(prefers-reduced-motion: reduce)').matches
              ? 0
              : 1200,
          )
        : null;
    return () => {
      if (timer !== null) window.clearTimeout(timer);
    };
  }, [interaction, dispatch]);
}

type Session = Readonly<Omit<ReturnType<typeof useSession>, 'apiRef'>> & {
  readonly apiRef: Readonly<{ current: Readonly<CafeApi> | null }>;
};

function useRequests(session: Session) {
  const { state, error, apiRef, setError } = session;
  const [notice, setNotice] = useState<string | null>(null);
  const locked = useRef(false);

  function run(
    operation: (api: Readonly<CafeApi>, current: CafeState) => Promise<void>,
  ): void {
    const api = apiRef.current;
    if (!api || !state || locked.current || error !== null) return;
    locked.current = true;
    setNotice(null);
    void operation(api, state)
      .catch(() => {
        if (apiRef.current === api)
          setError('Request not confirmed. Reconnect to check your shift.');
      })
      .finally(() => {
        locked.current = false;
      });
  }

  return { run, notice, setNotice, isLocked: () => locked.current };
}

function useActions(session: Session) {
  const { state, apiRef, dispatch, setState } = session;
  const { run, notice, setNotice, isLocked } = useRequests(session);
  function act(action: Action): void {
    if (!state || !visitor(state.shift) || state.interaction.kind !== 'playing')
      return;
    run(async (api, current) => {
      dispatch({ kind: 'act', action });
      try {
        const result = await api.play(current.shift, current.selected, action);
        if (apiRef.current === api) dispatch(result);
      } catch (cause) {
        if (!(cause instanceof RpcError && cause.code === 'conflict'))
          throw cause;
        const shift = await api.get(current.shift.id);
        if (apiRef.current === api) {
          dispatch({ kind: 'refresh', shift });
          setNotice('Shift refreshed. Try your turn again.');
        }
      }
    });
  }

  function dismissOverlay(): void {
    if (!state || isLocked()) return;
    if (visitor(state.shift)) {
      dispatch({ kind: 'dismissOverlay' });
      return;
    }
    run(async (api, current) => {
      const next = await openShift(api, current.number + 1);
      if (apiRef.current === api) setState(next);
    });
  }

  return {
    act,
    dismissOverlay,
    notice,
    select: (cat: Cat) => {
      if (!isLocked()) dispatch({ kind: 'select', cat });
    },
    showHelp: () => {
      if (!isLocked()) dispatch({ kind: 'showHelp' });
    },
  };
}

export function useCafe() {
  const session = useSession();
  useAnimation(session.state, session.dispatch);
  const actions = useActions(session);
  return { state: session.state, error: session.error, ...actions };
}

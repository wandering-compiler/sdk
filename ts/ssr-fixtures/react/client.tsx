// A tiny stand-in for a generated React client: a query hook that renders
// what an earlier pass fetched or records the request, and renderWithData
// with the generated client's multi-pass semantics. Reads go through
// hostFetch, the engine's in-process host.
import { createContext, createElement, useContext, type ReactElement, type ReactNode } from "react";
import { hostFetch } from "@w17/ssr";

type Answer = { ok: true; value: unknown } | { ok: false; error: string };

class ServerRenderData {
  answers = new Map<string, Answer>();
  wanted = new Map<string, (signal: AbortSignal) => Promise<unknown>>();
  want(key: string, fire: (signal: AbortSignal) => Promise<unknown>): void {
    if (!this.answers.has(key) && !this.wanted.has(key)) this.wanted.set(key, fire);
  }
  async fetch(signal: AbortSignal): Promise<void> {
    const wanted = this.wanted;
    this.wanted = new Map();
    await Promise.all(
      [...wanted].map(([key, fire]) =>
        fire(signal).then(
          (value) => void this.answers.set(key, { ok: true, value }),
          (error: unknown) => void this.answers.set(key, { ok: false, error: String(error) }),
        ),
      ),
    );
  }
}

const DataContext = createContext<ServerRenderData | null>(null);

export async function renderWithData<T>(
  render: (wrap: (children: ReactNode) => ReactElement) => T | Promise<T>,
  options?: { maxPasses?: number; signal?: AbortSignal },
): Promise<T> {
  const maxPasses = options?.maxPasses ?? 3;
  const data = new ServerRenderData();
  const signal = options?.signal ?? new AbortController().signal;
  const wrap = (children: ReactNode): ReactElement => createElement(DataContext.Provider, { value: data }, children);
  for (let pass = 1; ; pass++) {
    const out = await render(wrap);
    if (pass >= maxPasses || data.wanted.size === 0 || signal.aborted) return out;
    await data.fetch(signal);
  }
}

export type Query<T> = { data?: T; error?: string; loading: boolean };

export function useQuery<T>(path: string | null): Query<T> {
  const data = useContext(DataContext);
  if (!data || path === null) return { loading: path !== null };
  const a = data.answers.get(path);
  if (a) return a.ok ? { data: a.value as T, loading: false } : { error: a.error, loading: false };
  data.want(path, async (signal) => {
    const r = await hostFetch(path, { signal, headers: { Accept: "application/json" } });
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    return r.json();
  });
  return { loading: true };
}

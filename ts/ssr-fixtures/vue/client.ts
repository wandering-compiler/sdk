// A tiny stand-in for a generated Vue client: a composable that renders what
// an earlier pass fetched, or fetches within the pass (onServerPrefetch,
// which the renderer awaits), and renderWithData with the generated client's
// multi-pass semantics. Reads go through hostFetch.
import { inject, onServerPrefetch, ref, type App, type InjectionKey, type Ref } from "vue";
import { hostFetch } from "@w17/ssr";

type Answer = { ok: true; value: unknown } | { ok: false; error: string };

class ServerRenderData {
  answers = new Map<string, Answer>();
  inflight = new Map<string, Promise<Answer>>();
  fetched = 0;
  constructor(readonly signal: AbortSignal) {}
}

const DataKey: InjectionKey<ServerRenderData> = Symbol("w17-fixture-data");

export async function renderWithData<T>(
  render: (install: (app: App) => App) => T | Promise<T>,
  options?: { maxPasses?: number; signal?: AbortSignal },
): Promise<T> {
  const maxPasses = options?.maxPasses ?? 3;
  const data = new ServerRenderData(options?.signal ?? new AbortController().signal);
  for (let pass = 1; ; pass++) {
    const before = data.fetched;
    const out = await render((app) => app.provide(DataKey, data));
    if (pass >= maxPasses || data.fetched === before || data.signal.aborted) return out;
  }
}

export interface Query<T> {
  data: Ref<T | undefined>;
  error: Ref<string | undefined>;
  loading: Ref<boolean>;
}

export function useQuery<T>(path: string | null): Query<T> {
  const data = inject(DataKey, null);
  const q: Query<T> = { data: ref<T>() as Ref<T | undefined>, error: ref<string>(), loading: ref(path !== null) };
  if (!data || path === null) return q;
  const set = (a: Answer) => {
    q.loading.value = false;
    if (a.ok) q.data.value = a.value as T;
    else q.error.value = a.error;
  };
  const known = data.answers.get(path);
  if (known) {
    set(known);
    return q;
  }
  if (data.signal.aborted) return q;
  onServerPrefetch(async () => {
    let p = data.inflight.get(path);
    if (!p) {
      data.fetched++;
      p = hostFetch(path, { signal: data.signal, headers: { Accept: "application/json" } })
        .then(async (r): Promise<Answer> => (r.ok ? { ok: true, value: await r.json() } : { ok: false, error: `HTTP ${r.status}` }))
        .catch((e: unknown): Answer => ({ ok: false, error: String(e) }));
      data.inflight.set(path, p);
    }
    const a = await p;
    data.answers.set(path, a);
    set(a);
  });
  return q;
}

// The Svelte fixture app's server entry: the React and Vue fixtures' page,
// its data read first (Svelte renders once), through hostFetch as a
// generated client over ssrClientConfig() reads it.
import { createRender, type RenderContext } from "@w17/ssr-svelte";
import { hostFetch } from "@w17/ssr";
import App from "./App.svelte";
import type { Page, Widget } from "./types";

async function get<T>(ctx: RenderContext, path: string): Promise<T | undefined> {
  if (ctx.signal.aborted) return undefined;
  try {
    const r = await hostFetch(path, { signal: ctx.signal, headers: { Accept: "application/json" } });
    return r.ok ? ((await r.json()) as T) : undefined;
  } catch {
    return undefined;
  }
}

interface Props {
  path: string;
  id?: string;
  widget?: Widget;
  page?: Page;
}

export const render = createRender<Props>({
  app: App,
  props: async (ctx) => {
    const path = ctx.url.pathname;
    if (path === "/old") {
      ctx.redirect("/");
      return { path };
    }
    const m = /^\/widgets\/([A-Za-z0-9-]+)$/.exec(path);
    if (path !== "/" && !m) return { path };
    const id = m ? m[1]! : "w1";
    // The two reads at once, as the other fixtures' queries run in one pass.
    const [widget, page] = await Promise.all([get<Widget>(ctx, `/api/v1/widgets/${id}`), get<Page>(ctx, "/api/v1/widgets?page=1")]);
    const out: Props = { path, id };
    if (widget) out.widget = widget;
    if (page) out.page = page;
    return out;
  },
});

// @w17/ssr-svelte — the Svelte adapter of the w17 gateway's server rendering
// for crawlers and link previews. It builds the server bundle's render(url)
// from the app's root component and the page's data, read through the
// generated client over ssrClientConfig() (its calls go to the gateway's
// in-process host, anonymous, nothing kept):
//
//   // src/entry-server.ts
//   import { createRender } from '../api/svelte/ssr';
//   import { Client } from '../api/index';
//   import { ssrClientConfig } from '../api/server/ssr';
//   import App from './App.svelte';
//
//   export const render = createRender({
//     app: App,
//     props: async (ctx) => {
//       const client = new Client(ssrClientConfig());
//       const m = /^\/widgets\/(\w+)$/.exec(ctx.url.pathname);
//       if (!m) { ctx.status(404); return { url: ctx.url.pathname }; }
//       return { url: ctx.url.pathname, widget: await client.getWidget({ id: m[1] }, { signal: ctx.signal }) };
//     },
//   });
//
// Svelte renders a component once and synchronously, so the data comes
// first: props(ctx) reads what the page shows (the render waits for it; pass
// ctx.signal on, so the engine's deadline cuts the reads short), then the
// root renders with those props. The RenderContext is in the component's
// context under SSR_CONTEXT (getContext), for the status, a redirect and the
// head; what <svelte:head> renders goes into the head after ctx.head. Each
// render gets a fresh context and nothing outlives it: no store
// subscription, stream or timer is started by a server render.

import type { Component } from "svelte";
import { render as renderSvelte } from "svelte/server";
import {
  composeResult,
  createRenderContext,
  renderSignal,
  type RenderContext,
  type RenderResult,
} from "@w17/ssr";

export type { RenderContext, RenderResult } from "@w17/ssr";

/** The context key the render's RenderContext is set under: getContext(SSR_CONTEXT). */
export const SSR_CONTEXT = "w17-ssr";

// eslint-disable-next-line @typescript-eslint/no-explicit-any
export interface SvelteRenderOptions<Props extends Record<string, any>> {
  /** The app's root component. */
  app: Component<Props>;
  /**
   * The root's props for one render: where the page's data is read (through
   * the generated client over ssrClientConfig(), passing ctx.signal). It may
   * set the status, a redirect or the head on ctx. Unset: no props.
   */
  props?: (ctx: RenderContext) => Props | Promise<Props>;
  /** More context entries the components read (getContext), beside SSR_CONTEXT. */
  context?: (ctx: RenderContext) => Map<unknown, unknown>;
  /** Extra head markup, after what the app set on ctx.head and <svelte:head>. */
  head?: (ctx: RenderContext) => string;
}

/** Builds render(url) → { html, head, status, location }. */
// eslint-disable-next-line @typescript-eslint/no-explicit-any
export function createRender<Props extends Record<string, any>>(
  options: SvelteRenderOptions<Props>,
): (url: string) => Promise<RenderResult> {
  const { app, props, context, head } = options;
  return async function render(url: string): Promise<RenderResult> {
    const ctx = createRenderContext(url, renderSignal());
    // A loader that returns after the deadline signal fired (it caught its
    // aborted reads) renders what it has, as the other adapters do; one that
    // throws fails the render (the gateway answers 503).
    const p = props ? await props(ctx) : ({} as Props);
    if (ctx.location !== undefined) {
      // A redirect answers instead of the page: nothing to render.
      return composeResult(ctx, "", head ? head(ctx) : "");
    }
    const entries = context ? context(ctx) : new Map<unknown, unknown>();
    entries.set(SSR_CONTEXT, ctx);
    // svelte/server's render is synchronous; a newer Svelte may hand back a
    // thenable of the same shape (async server rendering): awaited either way.
    const out = await renderSvelte(app, { props: p, context: entries });
    return composeResult(ctx, out.body, out.head + (head ? head(ctx) : ""));
  };
}

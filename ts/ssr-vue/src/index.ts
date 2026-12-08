// @w17/ssr-vue — the Vue adapter of the w17 gateway's server rendering for
// crawlers and link previews. It builds the server bundle's render(url)
// from the app and the generated client's renderWithData:
//
//   // src/entry-server.ts
//   import { createSSRApp } from 'vue';
//   import { createRender } from '@w17/ssr-vue';
//   import { renderWithData, createW17Client } from './w17-client/vue';
//   import { ssrClientConfig } from './w17-client/server/ssr';
//   import App from './App.vue';
//
//   export const render = createRender({
//     renderWithData,
//     app: (ctx) => {
//       const app = createSSRApp(App, { url: ctx.url.pathname });
//       app.provide('ssr', ctx);
//       app.use(createW17Client(ssrClientConfig()));
//       return app;
//     },
//   });
//
// Each render gets a fresh RenderContext (its URL, its deadline signal,
// status, redirect and head). app(ctx) is called once per PASS: Vue renders
// an app once, so every pass of renderWithData builds a fresh one (its
// Client and Session fresh too); the answers carry over in renderWithData's
// own record.

import type { App } from "vue";
import { renderToString } from "vue/server-renderer";
import { composeResult, createRenderContext, renderSignal, type RenderContext, type RenderResult } from "@w17/ssr";

export type { RenderContext, RenderResult } from "@w17/ssr";

/** The generated Vue client's renderWithData. */
export type RenderWithData = <T>(
  render: (install: (app: App) => App) => T | Promise<T>,
  options?: { maxPasses?: number; signal?: AbortSignal },
) => Promise<T>;

export interface VueRenderOptions {
  /** A fresh app for one pass of one render. */
  app: (ctx: RenderContext) => App;
  /** The generated client's renderWithData. */
  renderWithData: RenderWithData;
  /** The most passes one request may take (renderWithData's default when unset). */
  maxPasses?: number;
  /** Extra head markup, after what the app set on ctx.head. */
  head?: (ctx: RenderContext) => string;
}

/** Builds render(url) → { html, head, status, location }. */
export function createRender(options: VueRenderOptions): (url: string) => Promise<RenderResult> {
  const { app, renderWithData, maxPasses, head } = options;
  return async function render(url: string): Promise<RenderResult> {
    const ctx = createRenderContext(url, renderSignal());
    const opts: { maxPasses?: number; signal: AbortSignal } = { signal: ctx.signal };
    if (maxPasses !== undefined) opts.maxPasses = maxPasses;
    const html = await renderWithData((install) => {
      ctx.reset();
      return renderToString(install(app(ctx)));
    }, opts);
    return composeResult(ctx, html, head ? head(ctx) : "");
  };
}

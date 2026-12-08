// @w17/ssr-react — the React adapter of the w17 gateway's server rendering
// for crawlers and link previews. It builds the server bundle's
// render(url) from the app's root and the generated client's
// renderWithData:
//
//   // src/entry-server.tsx
//   import { createRender } from '@w17/ssr-react';
//   import { renderWithData, ClientProvider } from './w17-client/react';
//   import { ssrClientConfig } from './w17-client/server/ssr';
//   import { App } from './App';
//
//   export const render = createRender({
//     renderWithData,
//     app: (ctx) => (
//       <ClientProvider config={ssrClientConfig()}>
//         <App url={ctx.url} ssr={ctx} />
//       </ClientProvider>
//     ),
//   });
//
// Each render gets a fresh RenderContext (its URL, its deadline signal,
// status, redirect and head) and a fresh tree, so nothing of one render is
// seen by the next. renderWithData renders, fetches what the hooks could
// not answer from the cache (through the client's transport: the gateway's
// in-process host), and renders again, at most maxPasses times; the
// engine's deadline signal cuts it short.

import type { ReactElement, ReactNode } from "react";
import { renderToString } from "react-dom/server";
import { composeResult, createRenderContext, renderSignal, type RenderContext, type RenderResult } from "@w17/ssr";

export type { RenderContext, RenderResult } from "@w17/ssr";

/** The generated React client's renderWithData. */
export type RenderWithData = <T>(
  render: (wrap: (children: ReactNode) => ReactElement) => T | Promise<T>,
  options?: { maxPasses?: number; signal?: AbortSignal },
) => Promise<T>;

export interface ReactRenderOptions {
  /** The tree for one render: the app under its ClientProvider. Called once per render. */
  app: (ctx: RenderContext) => ReactNode;
  /** The generated client's renderWithData. */
  renderWithData: RenderWithData;
  /** The most renders one request may take (renderWithData's default when unset). */
  maxPasses?: number;
  /** Extra head markup, after what the app set on ctx.head. */
  head?: (ctx: RenderContext) => string;
}

/** Builds render(url) → { html, head, status, location }. */
export function createRender(options: ReactRenderOptions): (url: string) => Promise<RenderResult> {
  const { app, renderWithData, maxPasses, head } = options;
  return async function render(url: string): Promise<RenderResult> {
    const ctx = createRenderContext(url, renderSignal());
    const tree = app(ctx);
    const opts: { maxPasses?: number; signal: AbortSignal } = { signal: ctx.signal };
    if (maxPasses !== undefined) opts.maxPasses = maxPasses;
    const html = await renderWithData((wrap) => {
      ctx.reset();
      return renderToString(wrap(tree));
    }, opts);
    return composeResult(ctx, html, head ? head(ctx) : "");
  };
}

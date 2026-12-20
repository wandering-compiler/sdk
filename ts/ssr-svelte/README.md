# @w17/ssr-svelte

The Svelte adapter of the w17 gateway's server rendering for crawlers and
link previews. `createRender` builds the server bundle's `render(url)` from
the app's root component and the page's data, read through the generated
client over `ssrClientConfig()` (the gateway's in-process host: anonymous,
nothing kept):

```ts
// src/entry-server.ts
import { createRender } from '../api/svelte/ssr';
import { Client } from '../api/index';
import { ssrClientConfig } from '../api/server/ssr';
import App from './App.svelte';

export const render = createRender({
  app: App,
  props: async (ctx) => {
    const client = new Client(ssrClientConfig());
    return { url: ctx.url.pathname, widgets: await client.listWidgets({}, { signal: ctx.signal }) };
  },
});
```

Svelte renders a component once and synchronously, so the data comes first:
`props(ctx)` reads what the page shows — the render waits for it, and
`ctx.signal` (the engine's deadline) cuts the reads short — then the root
renders with those props. The `RenderContext` is in the components' context
under `SSR_CONTEXT` (`getContext(SSR_CONTEXT)`), for the status, a redirect
and the head; what `<svelte:head>` renders follows `ctx.head`. A redirect
set by `props` answers without rendering. Build the bundle with `w17Ssr()`
from `@w17/ssr/vite` beside `svelte()` from `@sveltejs/vite-plugin-svelte`.
`npm test` runs the tests (vitest).

# @w17/ssr-vue

The Vue adapter of the w17 gateway's server rendering for crawlers and link
previews. `createRender` builds the server bundle's `render(url)` from the
app and the generated client's `renderWithData`:

```ts
// src/entry-server.ts
import { createSSRApp } from 'vue';
import { createRender } from '@w17/ssr-vue';
import { renderWithData, createW17Client } from './w17-client/vue';
import App from './App.vue';

export const render = createRender({
  renderWithData,
  app: (ctx) => {
    const app = createSSRApp(App, { url: ctx.url.pathname });
    app.provide('ssr', ctx);
    app.use(createW17Client(/* the generated SSR client config */));
    return app;
  },
});
```

`app(ctx)` is called once per pass: Vue renders an app once, so each pass of
`renderWithData` builds a fresh one (its client fresh too); the answers carry
over in `renderWithData`'s own record. Each render gets a fresh
`RenderContext`; its status, redirect and head are reset before each pass.
Build the bundle with `w17Ssr()` from `@w17/ssr/vite`. `npm test` runs the
tests (vitest).

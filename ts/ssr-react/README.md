# @w17/ssr-react

The React adapter of the w17 gateway's server rendering for crawlers and
link previews. `createRender` builds the server bundle's `render(url)` from
the app's tree and the generated client's `renderWithData`:

```tsx
// src/entry-server.tsx
import { createRender } from '@w17/ssr-react';
import { renderWithData, ClientProvider } from './w17-client/react';
import { App } from './App';

export const render = createRender({
  renderWithData,
  app: (ctx) => (
    <ClientProvider config={/* the generated SSR client config */}>
      <App url={ctx.url} ssr={ctx} />
    </ClientProvider>
  ),
});
```

Each render gets a fresh `RenderContext` (URL, deadline signal, status,
redirect, head) and a fresh tree. `renderWithData` renders with
`renderToString`, fetches what the hooks could not answer through the
client's transport, and renders again, at most `maxPasses` times; the
engine's deadline signal cuts it short. The status, redirect and head are
reset before each pass, so the last pass decides. Build the bundle with
`w17Ssr()` from `@w17/ssr/vite`. `npm test` runs the tests (vitest).

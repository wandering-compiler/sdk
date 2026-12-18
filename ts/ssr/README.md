# @w17/ssr

The app's side of the w17 gateway's server rendering for crawlers and link
previews. A static frontend's server bundle runs inside the gateway's
embedded JavaScript engine (written in Go, no cgo, no Node at run time); this package is
what the bundle is built with.

- **The contract.** The bundle is one classic script that assigns
  `__ssr = { render }`, where `render(url)` resolves to
  `{ html, head?, status?, location? }`. `createRenderContext` and
  `composeResult` collect the status, a redirect (301/302/303/307/308 to a
  path or an http(s) URL) and the head (`title`, `meta`, `link`, escaped).
- **`hostFetch`.** A fetch over the engine's host function
  (`__w17_host.fetch`), which the gateway answers in process through its own
  handler and middleware. A render is anonymous: only `Accept`,
  `Content-Type` and `Accept-Language` are sent, never `Authorization`,
  `DPoP`, `Cookie` or `W17-Client`. Its answer is a Response-like object whose
  body methods settle at once. `renderSignal()` is the render's deadline
  signal (the engine aborts it at the soft deadline).
- **`@w17/ssr/polyfills`.** The virtual clock (timers that never sleep;
  `__ssr_runTimer`, `__ssr_clearTimers`), `MessageChannel`, `console` to the
  host's log, and fallbacks for the encoders, events and `AbortController`.
  Each installs only when the global is missing, so Node installs nothing.
- **`@w17/ssr/vite`.** `w17Ssr()`, the Vite plugin that builds the bundle:
  one IIFE, every dependency inlined, resolved with the `worker` /
  `edge-light` conditions, the polyfills first. `mutableIntrinsics: true`
  writes the banner `/*! w17-ssr: mutable-intrinsics */` for a bundle that
  replaces a builtin.
- **`@w17/ssr/intl`.** Opt-in helpers for FormatJS (the app's own
  dependency) when the engine lacks a locale's data: `ensureIntlGlobal()`,
  `memoizeFormatJS()`.

```ts
// vite.config.ssr.ts
import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';
import { w17Ssr } from '@w17/ssr/vite';
export default defineConfig({ plugins: [react(), w17Ssr()] });
// vite build -c vite.config.ssr.ts  →  dist/server/entry-server.js
```

The framework adapters are `@w17/ssr-react`, `@w17/ssr-vue` and
`@w17/ssr-svelte`. `npm test`
runs the tests (vitest).

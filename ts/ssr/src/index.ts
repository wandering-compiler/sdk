// @w17/ssr — the app's side of the w17 gateway's server rendering for
// crawlers and link previews: the render contract, the fetch a render reads
// its data through (hostFetch, over the engine's host), and the render's
// deadline signal. The engine polyfills are "@w17/ssr/polyfills", the Vite
// plugin "@w17/ssr/vite", the opt-in Intl helpers "@w17/ssr/intl".

export {
  composeResult,
  createRenderContext,
  escapeHTML,
  HeadCollector,
  type RenderContext,
  type RenderResult,
} from "./contract";
export {
  ALLOWED_HEADERS,
  filterHeaders,
  hasHost,
  hostFetch,
  HostFetchResponse,
  renderSignal,
  ResponseHeaders,
  type HostResponse,
  type W17Host,
} from "./host";

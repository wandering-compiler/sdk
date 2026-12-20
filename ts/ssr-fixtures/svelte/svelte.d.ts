// tsc reads .svelte imports through this declaration; the build compiles
// them with the Svelte plugin (vite.config.ts).
declare module "*.svelte" {
  import type { Component } from "svelte";
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  const component: Component<any>;
  export default component;
}

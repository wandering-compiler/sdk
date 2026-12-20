<script lang="ts">
  import { getContext } from "svelte";
  import { SSR_CONTEXT, type RenderContext } from "../src/index";

  let { what }: { what?: string } = $props();
  const ctx = getContext<RenderContext>(SSR_CONTEXT);
  const extra = getContext<string>("extra");
  ctx.status(404);
  ctx.head.title("Not found");
</script>

<p>not found{what ? `: ${what}` : ""}{extra ? ` (${extra})` : ""}</p>

<script lang="ts">
  import { getContext } from "svelte";
  import { SSR_CONTEXT, type RenderContext } from "../src/index";

  const p: { widget?: { id: string; name: string }; owner?: { name: string } } = $props();
  const ctx = getContext<RenderContext>(SSR_CONTEXT);
  if (p.widget) ctx.head.title(`Widget ${p.widget.id}`).meta({ property: "og:title", content: `Widget ${p.widget.id}` });
</script>

<svelte:head>
  <meta name="description" content="A widget" />
</svelte:head>

<article><h1>{p.widget ? p.widget.name : "…"}</h1><p>{p.owner ? p.owner.name : "-"}</p></article>

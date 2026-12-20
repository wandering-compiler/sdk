<!-- The Svelte fixture app: the React fixture's page, component for
     component, as snippets of one root. -->
<script lang="ts">
  import { getContext } from "svelte";
  import { SSR_CONTEXT, type RenderContext } from "@w17/ssr-svelte";
  import DateBadge from "./DateBadge.svelte";
  import type { Page, Widget } from "./types";

  const p: { path: string; id?: string; widget?: Widget; page?: Page } = $props();
  const ctx = getContext<RenderContext>(SSR_CONTEXT);

  const money = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" });
  const count = new Intl.NumberFormat("en-US");

  const found = p.path === "/" || p.id !== undefined;
  const title = p.path === "/" ? "Widgets" : `Widget ${p.id}`;
  if (!found) {
    ctx.status(404);
    ctx.head.title("Not found");
    ctx.head.meta({ name: "robots", content: "noindex" });
  } else {
    ctx.head
      .title(title)
      .meta({ property: "og:title", content: title })
      .link({ rel: "canonical", href: `https://example.test${p.path}` });
  }
  const total = (page: Page) => page.items.reduce((s, w) => s + w.price, 0);
</script>

{#snippet header()}
  <header class="hdr"><h1>{title}</h1><p class="sub">Server-rendered for crawlers</p></header>
{/snippet}

{#snippet nav()}
  <nav><a href="/">Home</a> <a href="/widgets/w1">First widget</a> <a href="/widgets/w25">Last widget</a></nav>
{/snippet}

{#snippet search()}
  <form method="get" action="/search" class="search">
    <label>Name <input name="q" type="search" placeholder="Widget name" /></label>
    <select name="sort"><option value="name" selected>Name</option><option value="price">Price</option></select>
    <button type="submit">Search</button>
  </form>
{/snippet}

{#snippet detail(w: Widget | undefined)}
  <section class="detail">
    {#if w}
      <h2>{w.name}</h2>
      <dl><dt>Id</dt><dd>{w.id}</dd><dt>Price</dt><dd>{money.format(w.price)}</dd><dt>Created</dt><dd><DateBadge iso={w.createdAt} /></dd></dl>
    {:else}
      Error: not found
    {/if}
  </section>
{/snippet}

{#snippet catalogue(page: Page | undefined)}
  <section class="catalogue">
    {#if page}
      <aside class="summary">{count.format(page.items.length)} widgets, {money.format(total(page))} in total</aside>
      <ul class="list">
        {#each page.items as w (w.id)}<li><a href="/widgets/{w.id}">{w.name}</a> — {money.format(w.price)}</li>{/each}
      </ul>
      <table>
        <thead><tr><th>Id</th><th>Name</th><th>Price</th><th>Created</th></tr></thead>
        <tbody>
          {#each page.items as w (w.id)}<tr><td>{w.id}</td><td>{w.name}</td><td>{money.format(w.price)}</td><td><DateBadge iso={w.createdAt} /></td></tr>{/each}
        </tbody>
      </table>
      <nav class="pager">{#if page.nextPageToken}<a href="/?page={page.nextPageToken}">Next page</a>{:else}<span>Last page</span>{/if}</nav>
    {:else}
      Error: no widgets
    {/if}
  </section>
{/snippet}

{#if found}
  <main>
    {@render header()}
    {@render nav()}
    {@render search()}
    {@render detail(p.widget)}
    {@render catalogue(p.page)}
    <footer>© Example widgets</footer>
  </main>
{:else}
  <p>Not found</p>
{/if}

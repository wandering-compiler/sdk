// The Vue fixture app: the React fixture's page, component for component,
// as render functions.
import { createSSRApp, defineComponent, h, inject, type App, type InjectionKey, type PropType } from "vue";
import type { RenderContext } from "@w17/ssr";
import { useQuery } from "./client";

interface Widget {
  id: string;
  name: string;
  price: number;
  createdAt: string;
}
interface Page {
  items: Widget[];
  nextPageToken?: string;
}

const money = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" });
const day = new Intl.DateTimeFormat("en-US", { dateStyle: "medium", timeZone: "UTC" });
const count = new Intl.NumberFormat("en-US");

const CtxKey: InjectionKey<RenderContext> = Symbol("w17-fixture-ctx");

const Header = defineComponent({
  props: { title: { type: String, required: true } },
  setup: (p) => () => h("header", { class: "hdr" }, [h("h1", p.title), h("p", { class: "sub" }, "Server-rendered for crawlers")]),
});

const Nav = defineComponent({
  setup: () => () =>
    h("nav", [h("a", { href: "/" }, "Home"), " ", h("a", { href: "/widgets/w1" }, "First widget"), " ", h("a", { href: "/widgets/w25" }, "Last widget")]),
});

const DateBadge = defineComponent({
  props: { iso: { type: String, required: true } },
  setup: (p) => () => h("time", { datetime: p.iso }, day.format(new Date(p.iso))),
});

const WidgetDetail = defineComponent({
  props: { id: { type: String, required: true } },
  setup(p) {
    const q = useQuery<Widget>(`/api/v1/widgets/${p.id}`);
    return () => {
      const w = q.data.value;
      if (!w) return h("section", { class: "detail" }, q.loading.value ? "Loading…" : `Error: ${q.error.value}`);
      return h("section", { class: "detail" }, [
        h("h2", w.name),
        h("dl", [h("dt", "Id"), h("dd", w.id), h("dt", "Price"), h("dd", money.format(w.price)), h("dt", "Created"), h("dd", [h(DateBadge, { iso: w.createdAt })])]),
      ]);
    };
  },
});

const pageProp = { page: { type: Object as PropType<Page>, required: true as const } };

const WidgetList = defineComponent({
  props: pageProp,
  setup: (p) => () =>
    h(
      "ul",
      { class: "list" },
      p.page.items.map((w) => h("li", { key: w.id }, [h("a", { href: `/widgets/${w.id}` }, w.name), ` — ${money.format(w.price)}`])),
    ),
});

const WidgetTable = defineComponent({
  props: pageProp,
  setup: (p) => () =>
    h("table", [
      h("thead", [h("tr", [h("th", "Id"), h("th", "Name"), h("th", "Price"), h("th", "Created")])]),
      h(
        "tbody",
        p.page.items.map((w) =>
          h("tr", { key: w.id }, [h("td", w.id), h("td", w.name), h("td", money.format(w.price)), h("td", [h(DateBadge, { iso: w.createdAt })])]),
        ),
      ),
    ]),
});

const PriceSummary = defineComponent({
  props: pageProp,
  setup: (p) => () =>
    h(
      "aside",
      { class: "summary" },
      `${count.format(p.page.items.length)} widgets, ${money.format(p.page.items.reduce((s, w) => s + w.price, 0))} in total`,
    ),
});

const Pager = defineComponent({
  props: { token: { type: String, default: "" } },
  setup: (p) => () => h("nav", { class: "pager" }, [p.token ? h("a", { href: `/?page=${p.token}` }, "Next page") : h("span", "Last page")]),
});

const SearchForm = defineComponent({
  setup: () => () =>
    h("form", { method: "get", action: "/search", class: "search" }, [
      h("label", ["Name ", h("input", { name: "q", type: "search", placeholder: "Widget name" })]),
      h("select", { name: "sort" }, [h("option", { value: "name", selected: true }, "Name"), h("option", { value: "price" }, "Price")]),
      h("button", { type: "submit" }, "Search"),
    ]),
});

const Catalogue = defineComponent({
  setup() {
    const q = useQuery<Page>("/api/v1/widgets?page=1");
    return () => {
      const page = q.data.value;
      if (!page) return h("section", { class: "catalogue" }, q.loading.value ? "Loading…" : `Error: ${q.error.value}`);
      return h("section", { class: "catalogue" }, [
        h(PriceSummary, { page }),
        h(WidgetList, { page }),
        h(WidgetTable, { page }),
        h(Pager, { token: page.nextPageToken ?? "" }),
      ]);
    };
  },
});

const Footer = defineComponent({ setup: () => () => h("footer", "© Example widgets") });

const Root = defineComponent({
  setup() {
    const ctx = inject(CtxKey)!;
    const path = ctx.url.pathname;
    if (path === "/old") {
      ctx.redirect("/");
      return () => null;
    }
    const m = /^\/widgets\/([A-Za-z0-9-]+)$/.exec(path);
    if (path !== "/" && !m) {
      ctx.status(404);
      ctx.head.title("Not found");
      ctx.head.meta({ name: "robots", content: "noindex" });
      return () => h("p", "Not found");
    }
    const id = m ? m[1]! : "w1";
    const title = m ? `Widget ${id}` : "Widgets";
    ctx.head.title(title).meta({ property: "og:title", content: title }).link({ rel: "canonical", href: `https://example.test${path}` });
    return () => h("main", [h(Header, { title }), h(Nav), h(SearchForm), h(WidgetDetail, { id }), h(Catalogue), h(Footer)]);
  },
});

export function createApp(ctx: RenderContext): App {
  const app = createSSRApp(Root);
  app.provide(CtxKey, ctx);
  return app;
}

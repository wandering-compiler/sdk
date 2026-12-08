// The React fixture app: one page of ten small components of the kind a
// showcase demo has, its data read through the stand-in client.
import type { RenderContext } from "@w17/ssr";
import { useQuery } from "./client";

export interface Widget {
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

function Header({ title }: { title: string }) {
  return (
    <header className="hdr">
      <h1>{title}</h1>
      <p className="sub">Server-rendered for crawlers</p>
    </header>
  );
}

function Nav() {
  return (
    <nav>
      <a href="/">Home</a> <a href="/widgets/w1">First widget</a> <a href="/widgets/w25">Last widget</a>
    </nav>
  );
}

function DateBadge({ iso }: { iso: string }) {
  return <time dateTime={iso}>{day.format(new Date(iso))}</time>;
}

function WidgetDetail({ id }: { id: string }) {
  const q = useQuery<Widget>(`/api/v1/widgets/${id}`);
  if (q.loading) return <section className="detail">Loading…</section>;
  if (!q.data) return <section className="detail">Error: {q.error}</section>;
  const w = q.data;
  return (
    <section className="detail">
      <h2>{w.name}</h2>
      <dl>
        <dt>Id</dt>
        <dd>{w.id}</dd>
        <dt>Price</dt>
        <dd>{money.format(w.price)}</dd>
        <dt>Created</dt>
        <dd>
          <DateBadge iso={w.createdAt} />
        </dd>
      </dl>
    </section>
  );
}

function WidgetList({ page }: { page: Page }) {
  return (
    <ul className="list">
      {page.items.map((w) => (
        <li key={w.id}>
          <a href={`/widgets/${w.id}`}>{w.name}</a> — {money.format(w.price)}
        </li>
      ))}
    </ul>
  );
}

function WidgetTable({ page }: { page: Page }) {
  return (
    <table>
      <thead>
        <tr>
          <th>Id</th>
          <th>Name</th>
          <th>Price</th>
          <th>Created</th>
        </tr>
      </thead>
      <tbody>
        {page.items.map((w) => (
          <tr key={w.id}>
            <td>{w.id}</td>
            <td>{w.name}</td>
            <td>{money.format(w.price)}</td>
            <td>
              <DateBadge iso={w.createdAt} />
            </td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

function PriceSummary({ page }: { page: Page }) {
  const total = page.items.reduce((s, w) => s + w.price, 0);
  return (
    <aside className="summary">
      {count.format(page.items.length)} widgets, {money.format(total)} in total
    </aside>
  );
}

function Pager({ token }: { token?: string }) {
  return <nav className="pager">{token ? <a href={`/?page=${token}`}>Next page</a> : <span>Last page</span>}</nav>;
}

function SearchForm() {
  return (
    <form method="get" action="/search" className="search">
      <label>
        Name <input name="q" type="search" placeholder="Widget name" />
      </label>
      <select name="sort" defaultValue="name">
        <option value="name">Name</option>
        <option value="price">Price</option>
      </select>
      <button type="submit">Search</button>
    </form>
  );
}

function Catalogue() {
  const q = useQuery<Page>("/api/v1/widgets?page=1");
  if (!q.data) return <section className="catalogue">{q.loading ? "Loading…" : `Error: ${q.error}`}</section>;
  return (
    <section className="catalogue">
      <PriceSummary page={q.data} />
      <WidgetList page={q.data} />
      <WidgetTable page={q.data} />
      <Pager {...(q.data.nextPageToken ? { token: q.data.nextPageToken } : {})} />
    </section>
  );
}

function Footer() {
  return <footer>© Example widgets</footer>;
}

export function App({ ctx }: { ctx: RenderContext }) {
  const path = ctx.url.pathname;
  if (path === "/old") {
    ctx.redirect("/");
    return null;
  }
  const m = /^\/widgets\/([A-Za-z0-9-]+)$/.exec(path);
  if (path !== "/" && !m) {
    ctx.status(404);
    ctx.head.title("Not found");
    ctx.head.meta({ name: "robots", content: "noindex" });
    return <p>Not found</p>;
  }
  const id = m ? m[1]! : "w1";
  const title = m ? `Widget ${id}` : "Widgets";
  ctx.head.title(title).meta({ property: "og:title", content: title }).link({ rel: "canonical", href: `https://example.test${path}` });
  return (
    <main>
      <Header title={title} />
      <Nav />
      <SearchForm />
      <WidgetDetail id={id} />
      <Catalogue />
      <Footer />
    </main>
  );
}

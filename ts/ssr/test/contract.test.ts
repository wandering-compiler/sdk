import { describe, expect, it } from "vitest";
import { composeResult, createRenderContext, escapeHTML } from "../src/contract";

describe("render context", () => {
  it("parses a path or an absolute URL", () => {
    expect(createRenderContext("/p/1?x=2").url.pathname).toBe("/p/1");
    expect(createRenderContext("https://www.example.test/a?b=1").url.host).toBe("www.example.test");
  });

  it("escapes text and attribute values in the head; the last title wins", () => {
    const ctx = createRenderContext("/");
    ctx.head
      .title("first")
      .meta({ property: "og:title", content: `"Tom & <Jerry>'` })
      .link({ rel: "canonical", href: "https://example.test/?a=1&b=2" })
      .title("A <b>title</b>")
      .raw('<script type="application/ld+json">{}</script>');
    expect(ctx.head.toString()).toBe(
      "<title>A &lt;b&gt;title&lt;/b&gt;</title>" +
        '<meta property="og:title" content="&quot;Tom &amp; &lt;Jerry&gt;&#39;">' +
        '<link rel="canonical" href="https://example.test/?a=1&amp;b=2">' +
        '<script type="application/ld+json">{}</script>',
    );
    expect(() => ctx.head.meta({ 'x" onload="y': "1" })).toThrow(RangeError);
    expect(escapeHTML(`<&>"'`)).toBe("&lt;&amp;&gt;&quot;&#39;");
  });

  it("accepts only redirect statuses and a path or http(s) URL a URL parser cannot rewrite", () => {
    const ctx = createRenderContext("/old");
    expect(() => ctx.redirect("/", 200)).toThrow(RangeError);
    expect(() => ctx.redirect("javascript:alert(1)")).toThrow(RangeError);
    expect(() => ctx.redirect("//evil.test/")).toThrow(RangeError);
    expect(() => ctx.redirect("/a\r\nSet-Cookie: x=1")).toThrow(RangeError);
    expect(() => ctx.redirect("")).toThrow(RangeError);
    // A URL parser strips tabs and newlines and reads a backslash as a
    // slash: each of these would become another host.
    for (const l of ["/\t/evil.test", "/\n/evil.test", "/\\evil.test", "\\/evil.test", "/a\\b", "/a\0", " /x", "/x y", "/\x7f/x", "https://good.test\\@evil.test", "http:\\\\evil.test"]) {
      expect(() => ctx.redirect(l), JSON.stringify(l)).toThrow(RangeError);
    }
    expect(ctx.statusCode).toBe(200);
    ctx.redirect("https://example.test/new", 301);
    expect([ctx.statusCode, ctx.location]).toEqual([301, "https://example.test/new"]);
    ctx.redirect("/");
    expect([ctx.statusCode, ctx.location]).toEqual([307, "/"]);
    ctx.redirect("/a?b=c%20d#e");
    expect(ctx.location).toBe("/a?b=c%20d#e");
    expect(() => ctx.status(99)).toThrow(RangeError);
    expect(() => ctx.status(404.5)).toThrow(RangeError);
  });

  it("composes the result from what the render set", () => {
    const ctx = createRenderContext("/missing");
    ctx.status(404);
    ctx.head.title("Not found");
    expect(composeResult(ctx, "<p>nope</p>", "<meta name=x>")).toEqual({
      html: "<p>nope</p>",
      head: "<title>Not found</title><meta name=x>",
      status: 404,
    });
    ctx.reset();
    expect(composeResult(ctx, "")).toEqual({ html: "", head: "", status: 200 });
    const r = createRenderContext("/old");
    r.redirect("/");
    expect(composeResult(r, "")).toEqual({ html: "", head: "", status: 307, location: "/" });
  });
});

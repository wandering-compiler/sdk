# sdk/go/lib

Runtime helper libraries the wandering-compiler **emits calls into** —
they run inside a generated service binary but are **not hand-imported**.
A developer writing a custom business layer never imports these directly;
that surface is `sdk/go/service` (`runtime.Serve` + `bootstrap`). These are
here so the compiler's generated code has a public home for its runtime
dependencies (eventbus dispatch, REST/JSON marshaling, i18n,
ACL enforcement, KV storage, DQL binding, gRPC client/server helpers, …).

Named by *nature* (libraries), unlike the audience-named `core` / `service`
/ `tooling` tiers — because their only consumer is the compiler's emitted
code, which has no human role to name.

**Public is not stable.** Most packages here are runtime support for
generated code and carry no compatibility promise: each says so in its package
comment, and they change shape between minor releases as the generator does.
The few a hand-written handler or plugin may import (`principal`, `acllock`,
`paging`, `egress`, `i18n`, `typere`, `randstr`, `storage`, the `eventlog`
consumer types) are listed in [../README.md](../README.md), "What carries a
compatibility promise".

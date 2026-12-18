# ssr-fixtures (private)

Three small fixture apps, React, Vue and Svelte, one page of ten components
each with the data read through `hostFetch` (the Svelte one reads it before
its single render, in the entry's `props`), built with the real `w17Ssr()`
plugin into the server bundles the Go engine's tests and benchmark load:
`go/lib/ssr/moejs/testdata/bundles/{react,vue,svelte}.js` (not committed).

`make ssr-bundles` (from the repository root) installs the packages, builds
both bundles and runs `check.mjs`, which renders them under Node in a `vm`
context shaped like the engine (no timers, no fetch, no console; a stub
`__w17_host` answering like the Go tests' fake host).

`check.mjs` also writes, next to each bundle, the API answers it gave
(`<name>.answers.json`) and Node's page of each checked route
(`<name>.node.json`): the build check's test
(`go/lib/ssr/cmd/w17-ssrcheck`, `TestFixtureBundlesMatchNode`) renders the
same routes on moejs in a worker process against those answers and fails on
any byte that differs.

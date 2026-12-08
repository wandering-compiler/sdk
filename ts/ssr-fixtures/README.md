# ssr-fixtures (private)

Two small fixture apps, React and Vue, one page of ten components each with
the data read through `hostFetch`, built with the real `w17Ssr()` plugin
into the server bundles the Go engine's tests and benchmark load:
`go/lib/ssr/moejs/testdata/bundles/{react,vue}.js` (not committed).

`make ssr-bundles` (from the repository root) installs the packages, builds
both bundles and runs `check.mjs`, which renders them under Node in a `vm`
context shaped like the engine (no timers, no fetch, no console; a stub
`__w17_host` answering like the Go tests' fake host).

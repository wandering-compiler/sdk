# Translation vectors

The behaviour every SDK's runtime translation (`T` / `t`) must share, in data:

- `catalogs/*.po`: the catalogs, one per language, named the way codegen names
  them (`pt_BR.po` serves `pt-BR`).
- `vectors.json`: `default_language`, then cases. Each sets the request's
  `w17-language` value (`""` for none), a `msgid`, optional `params`, and the
  string `want`.

Go reads them in `go/lib/i18n/vectors_test.go`; Python, TypeScript and Rust in
their own tests. A behaviour change is a change here first.

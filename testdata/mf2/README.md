# MessageFormat 2 vectors

`vectors.json` is what every w17 MessageFormat 2 runtime must produce: each
case a compiled message (the specification's data model), a locale, arguments,
and the expected text and errors. The Go runtime (`go/lib/mf2`) writes it
(`MF2_UPDATE_VECTORS=1 go test ./lib/mf2/`) from the Unicode MessageFormat
conformance suite and w17's own cases; the TypeScript (`ts/mf2`), Python and
Rust runtimes are held to it byte for byte. Cases with a `:test:…` function
need the suite's test functions, which each runtime's test mirrors.

The catalogs a runtime serves are in `../i18n/mf2`.

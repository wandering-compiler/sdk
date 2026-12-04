# Extractor fixtures

Every SDK ships an extractor that reads the sentences a project's handlers
raise and writes them as a `w17-i18n-extract/1` catalog. These cases hold the
four to the same output.

Each case directory holds the same handler in every language (`src/*.go`,
`*.py`, `*.ts`, `*.rs`), with each sentence on the same line, and:

- `want.json`: the catalog, byte for byte, with `EXT` standing for the
  language's file extension;
- `warnings.txt`: the `path:line` of each call whose sentence is not a constant
  (the extractor warns there instead of guessing).

Locations are relative to the case directory. A new case goes in all four
languages at once.

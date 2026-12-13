"""The data tables the runtime ships with: plurals.gen.json (CLDR plural rules,
compiled by go/lib/mf2/internal/genplurals) and formats.json (w17's frozen
format table, go/internal/i18nformat/formats.json). Both are copies kept equal
to their Go originals by tools/mf2-data.sh; never edit them here."""

from __future__ import annotations

import json
from functools import cache
from importlib.resources import files
from typing import Any


@cache
def load(name: str) -> Any:
    return json.loads(files(__package__).joinpath(name).read_text(encoding="utf-8"))

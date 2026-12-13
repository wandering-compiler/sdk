#!/bin/sh
# The Python and Rust MessageFormat 2 runtimes carry the two data tables the
# TypeScript one does — the pinned CLDR plural rules and w17's frozen format
# table — as copies (each package is built from its own directory). ts/mf2/src
# holds them, guarded by the Go runtime's test (go/lib/mf2 writes them).
#
#   tools/mf2-data.sh sync    copy them over
#   tools/mf2-data.sh check   fail when a copy differs
set -eu

root=$(dirname "$0")/..
src=$root/ts/mf2/src
files="plurals.gen.json formats.json"
dsts="$root/py/src/w17_business/mf2 $root/rs/w17-business/src/mf2"

case "${1:-}" in
sync)
	for d in $dsts; do
		mkdir -p "$d"
		for f in $files; do cp "$src/$f" "$d/$f"; done
	done
	echo "mf2-data sync ok"
	;;
check)
	for d in $dsts; do
		for f in $files; do
			if ! cmp -s "$src/$f" "$d/$f"; then
				echo "$d/$f has drifted from $src/$f: run tools/mf2-data.sh sync (or make sync-mf2-data)"
				exit 1
			fi
		done
	done
	echo "mf2-data check ok"
	;;
*)
	echo "usage: $0 sync|check" >&2
	exit 2
	;;
esac

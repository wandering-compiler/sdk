#!/bin/sh
# The TypeScript business runtime carries a copy of the MessageFormat 2
# runtime (ts/mf2/src → ts/business/src/mf2). A copy, not a dependency: a
# business tier is built from ts/business alone (npm pack of the SDK
# source), so an @w17/mf2 dependency would point at a package that is not
# there. ts/mf2 is where the runtime is authored and tested against the Go
# runtime's vectors. (The platform keeps its own copy for the generated web
# clients, checked the same way.)
#
#   tools/ts-mf2.sh sync    copy the files over
#   tools/ts-mf2.sh check   fail when the copy differs from the source,
#                           or holds a file the source does not
set -eu

root=$(dirname "$0")/..
src=$root/ts/mf2/src
dst=$root/ts/business/src/mf2

case "${1:-}" in
sync)
	rm -rf "$dst"
	mkdir -p "$dst"
	cp "$src"/* "$dst"/
	echo "ts-mf2 sync ok: $dst from $src"
	;;
check)
	if ! diff -r "$src" "$dst" >/dev/null 2>&1; then
		echo "the business runtime's copy of the MF2 runtime has drifted:"
		diff -rq "$src" "$dst" || true
		echo "run: tools/ts-mf2.sh sync (or make sync-business-mf2)"
		exit 1
	fi
	echo "ts-mf2 check ok: $dst matches $src"
	;;
*)
	echo "usage: $0 sync|check" >&2
	exit 2
	;;
esac

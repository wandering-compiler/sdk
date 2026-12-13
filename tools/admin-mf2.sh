#!/bin/sh
# The admin runtime carries a copy of the MessageFormat 2 runtime (ts/mf2/src
# → ts/admin-runtime/src/mf2), for the reason it carries the DPoP client: the
# platform embeds ts/admin-runtime alone into w17ctl and a generated admin
# depends on it by path. One mechanical change: relative module specifiers
# lose their `.js` (the admin is compiled by a browser bundler, which wants
# them extensionless). ts/mf2 is where the runtime is authored and tested.
#
#   tools/admin-mf2.sh sync    copy the files over
#   tools/admin-mf2.sh check   fail when the copy differs from the source
#                              (after that one change), or holds a file the
#                              source does not
set -eu

root=$(dirname "$0")/..
src=$root/ts/mf2/src
dst=$root/ts/admin-runtime/src/mf2

render() { sed -E 's#(from "\./[A-Za-z0-9_-]+)\.js"#\1"#' "$1"; }

case "${1:-}" in
sync)
	rm -rf "$dst"
	mkdir -p "$dst"
	for f in "$src"/*; do
		n=$(basename "$f")
		case "$n" in
		*.ts) render "$f" >"$dst/$n" ;;
		*) cp "$f" "$dst/$n" ;;
		esac
	done
	echo "admin-mf2 sync ok: $dst from $src"
	;;
check)
	tmp=$(mktemp -d)
	trap 'rm -rf "$tmp"' EXIT
	for f in "$src"/*; do
		n=$(basename "$f")
		case "$n" in
		*.ts) render "$f" >"$tmp/$n" ;;
		*) cp "$f" "$tmp/$n" ;;
		esac
	done
	if ! diff -r "$tmp" "$dst" >/dev/null 2>&1; then
		echo "the admin runtime's copy of the MF2 runtime has drifted:"
		diff -rq "$tmp" "$dst" || true
		echo "run: tools/admin-mf2.sh sync (or make sync-admin-mf2)"
		exit 1
	fi
	echo "admin-mf2 check ok: $dst matches $src"
	;;
*)
	echo "usage: $0 sync|check" >&2
	exit 2
	;;
esac

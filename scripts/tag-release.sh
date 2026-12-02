#!/usr/bin/env bash
# tag-release.sh <version> [commit] — tag an SDK release in every language and
# push the tags ONE AT A TIME.
#
# A release is four tags on one commit: go/<v>, py/<v>, rs/<v>, ts/<v>. GitHub
# creates no push event when more than three tags arrive in one push, so
# `git push origin <four tags>` never starts the images workflow (go/v*) — the
# images then have to be dispatched by hand. One push per tag starts it.
#
#   scripts/tag-release.sh v0.2.5            # tags origin/main's HEAD
#   scripts/tag-release.sh v0.2.5 <commit>
#
# Refuses a version that is not vX.Y.Z[-rc.N], a tag that already exists
# locally or on origin, and a commit that origin/main does not contain.
set -euo pipefail

v=${1:?usage: tag-release.sh <vX.Y.Z[-rc.N]> [commit]}
[[ $v =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-rc\.[0-9]+)?$ ]] || { echo "tag-release: $v is not vX.Y.Z or vX.Y.Z-rc.N" >&2; exit 2; }

git fetch -q origin main --tags
commit=$(git rev-parse --verify "${2:-origin/main}^{commit}")
git merge-base --is-ancestor "$commit" origin/main || { echo "tag-release: $commit is not on origin/main" >&2; exit 2; }

langs=(py rs ts go) # go last: its tag starts the images workflow
for l in "${langs[@]}"; do
	t=$l/$v
	if git rev-parse -q --verify "refs/tags/$t" >/dev/null || [ -n "$(git ls-remote --tags origin "refs/tags/$t")" ]; then
		echo "tag-release: $t exists already" >&2
		exit 2
	fi
done
for l in "${langs[@]}"; do
	git tag -a "$l/$v" -m "$l/$v" "$commit"
done
for l in "${langs[@]}"; do
	git push -q origin "refs/tags/$l/$v"
	echo "pushed $l/$v -> $commit"
done

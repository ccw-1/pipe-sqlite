#!/bin/sh
# Make a release: scripts/release.sh X.Y.Z [--push]
set -eu
usage() { echo "usage: $0 X.Y.Z [--push]" >&2; exit 2; }
[ $# -ge 1 ] && [ $# -le 2 ] || usage
VER=$1
PUSH=no
if [ $# -eq 2 ]; then [ "$2" = "--push" ] || usage; PUSH=yes; fi
echo "$VER" | grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+$' || { echo "version must be MAJOR.MINOR.PATCH, got '$VER'" >&2; exit 1; }
cd "$(dirname "$0")/.."
[ -z "$(git status --porcelain)" ] || { echo "working tree not clean" >&2; git status --porcelain >&2; exit 1; }
git rev-parse -q --verify "refs/tags/v$VER" >/dev/null && { echo "tag v$VER already exists" >&2; exit 1; }
grep -q "## \[$VER\]" CHANGELOG.md || { echo "CHANGELOG.md missing ## [$VER]" >&2; exit 1; }
echo "$VER" > VERSION
make vet
make test
git add VERSION CHANGELOG.md
git commit -m "release: v$VER"
git tag -a "v$VER" -m "pipe-sqlite $VER"
echo "tagged v$VER"
if [ "$PUSH" = yes ]; then
  git push origin HEAD "v$VER"
else
  echo "run: git push origin HEAD v$VER"
fi

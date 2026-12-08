#!/usr/bin/env bash
# Prints the next release version from the latest semver tag.
# Usage: scripts/next-version.sh patch|minor|major
# Tags are plain semver (1.2.3), as Swift Package Manager expects. With no tags yet, the base is 0.0.0.
set -euo pipefail

bump="${1:?usage: scripts/next-version.sh patch|minor|major}"

latest="$(git tag --list '[0-9]*.[0-9]*.[0-9]*' --sort=-v:refname | grep -E '^[0-9]+\.[0-9]+\.[0-9]+$' | head -n 1 || true)"
IFS=. read -r major minor patch <<< "${latest:-0.0.0}"

case "$bump" in
    major) major=$((major + 1)); minor=0; patch=0 ;;
    minor) minor=$((minor + 1)); patch=0 ;;
    patch) patch=$((patch + 1)) ;;
    *) echo "unknown bump '$bump': use patch, minor or major" >&2; exit 64 ;;
esac

next="$major.$minor.$patch"
if git rev-parse -q --verify "refs/tags/$next" > /dev/null; then
    echo "tag $next already exists" >&2
    exit 1
fi
echo "$next"

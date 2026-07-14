#!/usr/bin/env bash
# scripts/release.sh — cut a new castfan release.
#
# With no argument, prompts for the new version (default: next patch
# bump from the current workspace version). Bumps the version under
# [workspace.package] in Cargo.toml, refreshes Cargo.lock, commits on a
# `release/vX.Y.Z` branch, pushes it, and opens the PR with `gh`.
#
# Tagging and the GitHub release happen automatically when that PR
# merges into main — see `.github/workflows/release-on-merge.yml`.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

die() { printf 'error: %s\n' "$*" >&2; exit 1; }
info() { printf '==> %s\n' "$*"; }

current_version() {
    awk '
        /^\[workspace\.package\]/ { in_pkg = 1; next }
        /^\[/                     { in_pkg = 0 }
        in_pkg && /^version[[:space:]]*=/ {
            match($0, /"[^"]+"/);
            print substr($0, RSTART + 1, RLENGTH - 2);
            exit
        }
    ' Cargo.toml
}

CUR="$(current_version)"
[ -n "$CUR" ] || die "could not parse workspace version from Cargo.toml"
IFS='.' read -r major minor patch <<<"${CUR%%-*}"
SUGGESTED="$major.$minor.$((patch + 1))"

if [ $# -ge 1 ] && [ -n "${1:-}" ]; then
    NEW="$1"
else
    printf 'Current version: %s\nNew version [%s]: ' "$CUR" "$SUGGESTED"
    read -r NEW
    NEW="${NEW:-$SUGGESTED}"
fi

[[ "$NEW" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-(beta|rc)\.[0-9]+)?$ ]] \
    || die "version must be X.Y.Z or X.Y.Z-(beta|rc).N, got: $NEW"
[ "$NEW" != "$CUR" ] || die "new version equals current version ($CUR)"

TAG="v$NEW"
BRANCH="release/$TAG"

# Preconditions: clean tree, on main, in sync with origin, tag/branch free.
git diff --quiet && git diff --cached --quiet || die "working tree not clean"
[ "$(git branch --show-current)" = "main" ] || die "not on main"
git fetch origin --tags
[ "$(git rev-parse main)" = "$(git rev-parse origin/main)" ] \
    || die "main is not in sync with origin/main"
git rev-parse --verify --quiet "refs/tags/$TAG" >/dev/null \
    && die "tag $TAG already exists"
git ls-remote --exit-code origin "refs/heads/$BRANCH" >/dev/null 2>&1 \
    && die "branch $BRANCH already exists on origin"

info "releasing $CUR → $NEW (branch: $BRANCH, tag-on-merge: $TAG)"

# Bump [workspace.package] version only (first version = line after it).
awk -v new="$NEW" '
    /^\[workspace\.package\]/ { in_pkg = 1 }
    /^\[/ && !/^\[workspace\.package\]/ { in_pkg = 0 }
    in_pkg && /^version[[:space:]]*=/ && !done {
        sub(/"[^"]+"/, "\"" new "\""); done = 1
    }
    { print }
' Cargo.toml > Cargo.toml.tmp && mv Cargo.toml.tmp Cargo.toml

# Refresh Cargo.lock for the workspace members without touching deps.
cargo update --workspace --offline 2>/dev/null || cargo update --workspace

git checkout -b "$BRANCH"
git add Cargo.toml Cargo.lock
git commit -m "release: $TAG"
git push -u origin "$BRANCH"

if command -v gh >/dev/null 2>&1; then
    gh pr create --base main --head "$BRANCH" \
        --title "release: $TAG" \
        --body "Version bump for $TAG. Merging this PR tags the merge commit and publishes the release automatically."
else
    info "open a PR: https://github.com/agouin/castfan/compare/main...$BRANCH"
fi

#!/usr/bin/env bash
# Fails when git tracks anything under .cortexkit/ outside the paths meant to be
# public: release notes, rules, WORKER.md and top-level project settings files
# (.cortexkit/<module>.jsonc, which the daemon reads). Everything else there is
# private and stays ignored. Skills live in .agents/skills/, not here.
#
# It lists every tracked path rather than only tracked-and-ignored ones, so a
# private file that a stray `!` rule un-ignores is still caught. A failing
# `git ls-files` stops the check instead of reading as an empty list.
set -euo pipefail

if ! all="$(git ls-files -- .cortexkit)"; then
    echo "BLIND: git ls-files failed" >&2
    exit 2
fi
bad="$(printf '%s\n' "$all" \
    | grep -vE '^\.cortexkit/(release-notes/|rules/|WORKER\.md$|[a-z0-9-]+\.jsonc$)' \
    | grep -v '^$' || true)"
if [ -n "$bad" ]; then
    printf 'tracked outside the .cortexkit allowlist:\n%s\n' "$bad" >&2
    exit 1
fi

#!/usr/bin/env bash
set -euo pipefail

# Frame each untracked entry as path, Git mode and blob ID. A symlink's
# content is the link text itself, even if its target is missing or external.
untracked_entries() {
    local path
    git ls-files --others --exclude-standard -z |
    while IFS= read -r -d '' path; do
        printf '%s\0' "$path"
        if [[ -L "$path" ]]; then
            printf '120000\0'
            readlink -n "./$path" | git hash-object --stdin || exit 1
        elif [[ -f "$path" ]]; then
            if [[ -x "$path" ]]; then printf '100755\0'; else printf '100644\0'; fi
            git hash-object --no-filters -- "$path" || exit 1
        else
            printf 'Unsupported untracked entry: %q\n' "$path" >&2
            exit 1
        fi
    done
}

head="$(git rev-parse --verify HEAD)"
changes="$(git status --porcelain --untracked-files=normal)"
if [[ -n "$changes" ]]; then
    # Hash without -w so no working files are stored in Git.
    digest="$(
        {
            git diff --no-ext-diff --no-textconv --binary "$head" -- || exit 1
            untracked_entries
        } | git hash-object --stdin
    )"
    head="$head-dirty-$digest"
fi
printf '%s\n' "$head"

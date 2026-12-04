#!/usr/bin/env bash
# Run from the mini-k6 checkout. Argument: a k6 Git checkout containing v2.4.0.
set -euo pipefail
if [[ $# != 1 ]]; then
    echo "usage: $0 PATH_TO_K6_GIT_CHECKOUT" >&2
    exit 2
fi
upstream=$(git -C "$1" rev-parse --absolute-git-dir)
commit=dd9395906d48437a8d7ab53e309afa47ad8d67e0
git --git-dir="$upstream" cat-file -e "$commit^{commit}"
cd "$(git rev-parse --show-toplevel)"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

read_upstream() {
    git --git-dir="$upstream" cat-file blob "$commit:$1"
}

exact=0
imports=0
trimmed=0
# internal/fleet is mini-k6's cross-process controller and worker protocol.
git ls-files -z --cached --others --exclude-standard -- errext internal lib metrics ':!internal/fleet/**' > "$tmp/files"
while IFS= read -r -d '' path; do
    [[ $path == *.go && $path != *_test.go ]] || continue
    read_upstream "$path" > "$tmp/up"
    if cmp -s "$tmp/up" "$path"; then
        exact=$((exact + 1))
        continue
    fi
    sed -e '/^import ($/,/^)/s|"go\.k6\.io/k6/v2/|"github.com/sine-io/mini-k6/|g' \
        -e '/^import /s|"go\.k6\.io/k6/v2/|"github.com/sine-io/mini-k6/|g' "$tmp/up" > "$tmp/relocated"
    if cmp -s "$tmp/relocated" "$path"; then
        imports=$((imports + 1))
        continue
    fi

    # Pin each intentional extraction to its reviewed Git blob (see NOTICE.md).
    case "$path" in
        internal/execution/scheduler.go) expected=212ac670d5c47bec911ac603095ede6f17fda95f ;;
        lib/archive.go)                  expected=ee4731b6de48e41dda0fc4afb6cd0822ffda151a ;;
        lib/test_state.go)               expected=f443a680e2f909666ed1453d708a2e5f8b18de6e ;;
        lib/vu_state.go)                 expected=7f125bfd3cae02685d71186e5fb867a5f197ce8d ;;
        lib/executor/helpers.go)         expected=3ee592b6ff4968fb0ebe0e7037eda7e35a9768d9 ;;
        lib/executor/ramping_arrival_rate.go) expected=fec83bc56cb977c3624ed2932d9a8f650cb48fc2 ;;
        *)                               expected='' ;;
    esac
    if [[ $(git hash-object -- "$path") != "$expected" ]]; then
        echo "Unreviewed difference from k6: $path" >&2
        exit 1
    fi
    trimmed=$((trimmed + 1))
done < "$tmp/files"

read_upstream LICENSE.md | cmp - LICENSE.md
pattern='/^func iterationSamples(/,/^}/p'
read_upstream internal/js/runner.go | sed -n "$pattern" > "$tmp/function"
test -s "$tmp/function"
sed -n "$pattern" engine/runner.go | cmp "$tmp/function" -
printf 'k6 v2.4.0: %d identical, %d import-path only, %d reviewed adaptations. License and iterationSamples verified.\n' "$exact" "$imports" "$trimmed"

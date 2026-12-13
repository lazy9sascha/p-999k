#!/bin/sh
# Run the local first-connection checks with synthetic enrollment and mailbox fixtures.
set -eu

if [ "${1:-}" = "--hermes-smoke" ] && [ "$#" -eq 2 ]; then
    output=$(mktemp)
    trap 'rm -f "$output"' EXIT
    # The output can include provider details. Report only the outcome.
    if ! hermes chat --provider "$2" --oneshot -q 'Reply only with P999K_HERMES_OK, without punctuation.' >"$output" 2>&1; then
        if grep -qi 'no active subscription or usable credits' "$output"; then
            printf '%s\n' 'Hermes provider rejected inference because the account has no subscription or usable credits.' >&2
        else
            printf '%s\n' 'Hermes provider did not complete the synthetic request.' >&2
        fi
        exit 1
    fi
    if ! grep -Eq '^[[:space:]]*P999K_HERMES_OK[[:space:]]*$' "$output"; then
        printf '%s\n' 'Hermes did not return the expected synthetic reply.' >&2
        exit 1
    fi
    printf '%s\n' 'Hermes returned the synthetic reply. Peer pairing and project replies are separate.'
    exit 0
fi
if [ "$#" -ne 0 ]; then
    printf '%s\n' 'Usage: check-hosted-onboarding.sh [--hermes-smoke <provider>]' >&2
    exit 2
fi

cd "$(dirname "$0")/.."
exec cargo xtask onboarding

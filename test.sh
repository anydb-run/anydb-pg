#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
# Keep live Cargo build units and incremental directories out of the local
# hourly cache sweep. Do not touch files or require a pre-existing target.
for profile in debug release; do
  for tree in "${CARGO_TARGET_DIR:-target}/$profile"/{build,incremental}; do
    if [[ -d $tree ]]; then
      find "$tree" -maxdepth 2 -type d -exec touch -c {} + 2>/dev/null || true
    fi
  done
done

# Run every suite on the full pass. Forward Cargo selectors so focused runs
# can skip compilation of unrelated test binaries.
if (( $# == 0 )); then
  set -- --no-fail-fast
fi
exec cargo nextest run --all-features --failure-output immediate \
  --status-level slow --final-status-level slow --show-progress=none "$@"

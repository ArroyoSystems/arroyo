#!/usr/bin/env bash
source "$(dirname "$0")/lib.sh"

phase "postgres" start_postgres
stub_console
phase "clippy" cargo clippy --no-deps --all-features --all-targets --workspace -- -D warnings
if [ -n "${CI_SAVE_CACHE:-}" ]; then
  phase "prepare cache" prepare_cache
fi

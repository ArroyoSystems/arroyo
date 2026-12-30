#!/usr/bin/env bash
# Compiles everything that the other jobs run
source "$(dirname "$0")/lib.sh"

# Just what backtraces need. With split-debuginfo (see Cargo.toml), most of the rest would be in
# separate files, which the other jobs don't get.
export CARGO_PROFILE_DEV_DEBUG=line-tables-only

check_rust_version() {
  local toolchain version dockerfile status=0
  toolchain=$(sed -n 's/^channel = "\(.*\)"$/\1/p' rust-toolchain.toml)
  for dockerfile in docker/Dockerfile ci/Dockerfile; do
    version=$(sed -n 's/^ARG RUST_VERSION=//p' "${dockerfile}")
    if [ -z "${toolchain}" ] || [ "${toolchain}" != "${version}" ]; then
      echo "RUST_VERSION in ${dockerfile} (${version}) does not match rust-toolchain.toml (${toolchain})"
      status=1
    fi
  done
  return "${status}"
}

compile_tests() {
  mkdir -p "${BUILD_DIR}"
  cargo nextest archive --workspace --all-features --lib --test '*' --archive-file "${BUILD_DIR}/tests.tar.zst"
  cp target/debug/arroyo "${BUILD_DIR}/arroyo"
}

phase "rust version" check_rust_version
phase "fmt" cargo fmt -- --check
phase "postgres" start_postgres
stub_console
phase "compile arroyo" cargo build --workspace --all-features --bin arroyo
phase "compile tests" compile_tests
if [ -n "${CI_ARTIFACT_URL:-}" ]; then
  phase "upload" upload_build
fi
if [ -n "${CI_SAVE_CACHE:-}" ]; then
  phase "prepare cache" prepare_cache
fi

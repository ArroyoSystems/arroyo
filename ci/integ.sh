#!/usr/bin/env bash
# Runs the integration tests, using the given type of database:
#   ci/integ.sh postgres|sqlite
source "$(dirname "$0")/lib.sh"

database="$1"

cluster_pid=""

stop_cluster() {
  if [ -n "${cluster_pid}" ]; then
    # the whole process group, which includes the workers
    kill -- "-${cluster_pid}" 2>/dev/null || true
    wait "${cluster_pid}" 2>/dev/null || true
    cluster_pid=""
  fi
}

# start a cluster, and run the tests against it
run_integ() {
  local status=0
  trap stop_cluster EXIT
  if listening 5115; then
    echo "Something is already listening on port 5115"
    return 1
  fi

  rm -rf "/tmp/arroyo-integ-${database}"
  mkdir -p "/tmp/arroyo-integ-${database}" /tmp/artifacts
  set -m # gives the cluster its own process group
  env \
    ARROYO__DISABLE_TELEMETRY=true \
    ARROYO__DATABASE__TYPE="${database}" \
    ARROYO__CHECKPOINT_URL="file:///tmp/arroyo-integ-${database}" \
    ARROYO__COMPILER__ARTIFACT_URL=file:///tmp/artifacts \
    "${BUILD_DIR}/arroyo" cluster &
  cluster_pid=$!
  set +m

  wait_for_port 5115 20
  run_tests 'package(integ) and kind(test)' || status=$?
  stop_cluster
  return "${status}"
}

phase "fetch build" fetch_build
phase "kafka" start_kafka
if [ "${database}" = postgres ]; then
  phase "postgres" start_postgres
fi
stub_console
phase "test" run_integ

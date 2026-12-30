# Shared helpers for the CI scripts, which can also be run by hand from a checkout. Services that are
# already listening are left alone.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

export CARGO_INCREMENTAL=0
export DATABASE_URL="${DATABASE_URL:-postgres://arroyo:arroyo@localhost:5432/arroyo}"

# phase <name> <command...>: run a command and record how long it took, for the check on GitHub
phase() {
  local name="$1" start=$SECONDS status=0
  shift
  echo "==> ${name}"
  # run in a subshell with errexit on, so that a failing line in a function fails the phase
  set +e
  (set -e; "$@")
  status=$?
  set -e
  echo "<== ${name}: $((SECONDS - start))s (exit ${status})"
  if [ -n "${CI_PHASES:-}" ]; then
    printf '%s\t%s\t%s\n' "${name}" "$((SECONDS - start))" "${status}" >> "${CI_PHASES}"
  fi
  return "${status}"
}

listening() {
  nc -z localhost "$1" 2>/dev/null
}

wait_for_port() {
  local port="$1" timeout="${2:-60}"
  while ! listening "${port}"; do
    timeout=$((timeout - 1))
    if [ "${timeout}" -le 0 ]; then
      echo "Timed out waiting for port ${port}"
      return 1
    fi
    sleep 1
  done
}

# Postgres is needed to compile, as well as to run: arroyo-api's build script checks its queries
# against a migrated database
start_postgres() {
  listening 5432 && return
  service postgresql start
  wait_for_port 5432
  sudo -u postgres psql -c "CREATE USER arroyo WITH PASSWORD 'arroyo' SUPERUSER;"
  sudo -u postgres createdb arroyo
  # prints the full text of every migration to stdout
  refinery migrate -e DATABASE_URL -p crates/arroyo-api/migrations > /dev/null
}

start_kafka() {
  listening 9092 && return
  mkdir -p /tmp/kraft-combined-logs
  "${KAFKA_HOME}/bin/kafka-storage.sh" format --standalone -t 9v5PspiySuWU2l5NjTgRuA -c "${KAFKA_HOME}/config/server.properties"
  "${KAFKA_HOME}/bin/kafka-server-start.sh" -daemon "${KAFKA_HOME}/config/server.properties"
  wait_for_port 9092
}

start_mosquitto() {
  listening 1883 && return
  mosquitto -d
  wait_for_port 1883
}

# arroyo-api embeds the console, so the directory has to exist, but nothing in the Rust jobs uses it
stub_console() {
  mkdir -p webui/dist
}

# The build job leaves two files here, for the jobs that run after it:
#   tests.tar.zst   the test binaries, packed by nextest
#   arroyo          the main binary
BUILD_DIR=target/ci

# In CI, those jobs run in other containers, so the files have to be passed on
upload_build() {
  gzip -1 "${BUILD_DIR}/arroyo" # nextest has already compressed the tests
  tar -cf "${BUILD_DIR}/build.tar" -C "${BUILD_DIR}" tests.tar.zst arroyo.gz
  ls -lh "${BUILD_DIR}"
  /opt/ci/ci-artifact put "${BUILD_DIR}/build.tar"
}

# Without CI's artifacts, use what ci/build.sh left here when it was run by hand
fetch_build() {
  if [ -n "${CI_ARTIFACT_URL:-}" ]; then
    mkdir -p "${BUILD_DIR}"
    /opt/ci/ci-artifact get build "${BUILD_DIR}/build.tar"
    tar -xf "${BUILD_DIR}/build.tar" -C "${BUILD_DIR}"
    rm "${BUILD_DIR}/build.tar"
    gunzip "${BUILD_DIR}/arroyo.gz"
  elif [ ! -f "${BUILD_DIR}/tests.tar.zst" ]; then
    echo "Run ci/build.sh first"
    return 1
  fi
}

# For jobs with `cache = true`. If later runs will start from this container, delete what they don't
# need, and leave the database as start_postgres expects to find it.
prepare_cache() {
  rm -rf "${BUILD_DIR}"
  sudo -u postgres dropdb arroyo
  sudo -u postgres dropuser arroyo
  service postgresql stop
}

# run_tests <filter>: run some of the tests that the build job compiled
run_tests() {
  cargo nextest run --archive-file "${BUILD_DIR}/tests.tar.zst" -E "$1"
}

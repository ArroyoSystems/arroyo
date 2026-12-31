#!/usr/bin/env bash
source "$(dirname "$0")/lib.sh"

phase "fetch build" fetch_build
phase "kafka" start_kafka
phase "mosquitto" start_mosquitto
stub_console
phase "test" run_tests 'kind(lib)'

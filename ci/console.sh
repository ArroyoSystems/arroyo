#!/usr/bin/env bash
source "$(dirname "$0")/lib.sh"
cd webui

phase "install" pnpm install --frozen-lockfile
phase "check" pnpm check
phase "build" pnpm build

#!/usr/bin/env bash
# Print the sanitized effective configuration (Unix/bash).
# On Windows, use bin\show-effective-config.cmd instead.

set -euo pipefail

KCT_SCRIPT_NAME="$(basename "$0")"
# shellcheck source=kct-common.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/kct-common.sh"

kct_require_config "$@"
PROJECT_ROOT="$(kct_project_root)"

kct_run "${PROJECT_ROOT}" \
  "--spring.config.additional-location=file:${KCT_CONFIG}" \
  "--kafka-consumer-test.execution-mode=SHOW_EFFECTIVE_CONFIG"

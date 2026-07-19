#!/usr/bin/env bash
# Validate a run YAML without connecting to Kafka (Unix/bash).
# On Windows, use bin\validate-config.cmd instead.

set -euo pipefail

KCT_SCRIPT_NAME="$(basename "$0")"
# shellcheck source=kct-common.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/kct-common.sh"

kct_require_config "$@"
PROJECT_ROOT="$(kct_project_root)"

kct_run "${PROJECT_ROOT}" \
  "--spring.config.additional-location=file:${KCT_CONFIG}" \
  "--kafka-consumer-test.execution-mode=VALIDATE"

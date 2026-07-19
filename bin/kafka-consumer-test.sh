#!/usr/bin/env bash
# Kafka Consumer Test Tool launcher (Unix/bash).
# On Windows, use bin\kafka-consumer-test.cmd instead.
#
# Usage:
#   ./bin/kafka-consumer-test.sh config/runs/local-plaintext.yaml
#
# Optional:
#   KCT_DEBUG=true ./bin/kafka-consumer-test.sh config/runs/local-plaintext.yaml

set -euo pipefail

KCT_SCRIPT_NAME="$(basename "$0")"
# shellcheck source=kct-common.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/kct-common.sh"

kct_require_config "$@"
PROJECT_ROOT="$(kct_project_root)"

kct_run "${PROJECT_ROOT}" \
  "--spring.config.additional-location=file:${KCT_CONFIG}"

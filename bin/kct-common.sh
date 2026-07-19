#!/usr/bin/env bash
# Shared launcher helpers for Kafka Consumer Test Tool (Unix/bash).
# On Windows, use the matching .cmd scripts instead.

set -euo pipefail

kct_project_root() {
  local script_dir
  script_dir="$(cd "$(dirname "${BASH_SOURCE[1]}")" && pwd)"
  cd "${script_dir}/.." && pwd
}

kct_require_config() {
  if [[ $# -lt 1 || -z "${1:-}" ]]; then
    echo "Usage: ${KCT_SCRIPT_NAME} <path-to-run-yaml>" >&2
    exit 1
  fi
  if [[ ! -f "$1" ]]; then
    echo "Config file not found: $1" >&2
    exit 1
  fi
  local config_dir config_name
  config_dir="$(cd "$(dirname "$1")" && pwd)"
  config_name="$(basename "$1")"
  KCT_CONFIG="${config_dir}/${config_name}"
}

kct_jvm_opts() {
  KCT_JVM_OPTS=()
  if [[ "${KCT_DEBUG:-false}" == "true" ]]; then
    KCT_JVM_OPTS+=("-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=*:5005")
  fi
}

kct_find_jar() {
  local project_root="$1"
  local candidate
  KCT_JAR=""
  for candidate in "${project_root}"/target/kafka-consumer-test-tool-*.jar; do
    if [[ -f "${candidate}" \
      && "${candidate}" != *"-sources.jar" \
      && "${candidate}" != *"-javadoc.jar" \
      && "${candidate}" != *".original" ]]; then
      KCT_JAR="${candidate}"
      return 0
    fi
  done
}

kct_run() {
  local project_root="$1"
  shift
  local -a spring_args=("$@")

  cd "${project_root}"
  kct_jvm_opts
  kct_find_jar "${project_root}"

  if [[ -n "${KCT_JAR}" ]]; then
    if [[ ${#KCT_JVM_OPTS[@]} -gt 0 ]]; then
      exec java "${KCT_JVM_OPTS[@]}" -jar "${KCT_JAR}" "${spring_args[@]}"
    else
      exec java -jar "${KCT_JAR}" "${spring_args[@]}"
    fi
  fi

  local jvm_arg_string=""
  if [[ ${#KCT_JVM_OPTS[@]} -gt 0 ]]; then
    jvm_arg_string="${KCT_JVM_OPTS[*]}"
  fi
  local arg_string=""
  local arg
  for arg in "${spring_args[@]}"; do
    if [[ -n "${arg_string}" ]]; then
      arg_string+=" "
    fi
    arg_string+="${arg}"
  done

  if [[ -n "${jvm_arg_string}" ]]; then
    exec ./mvnw -q spring-boot:run \
      "-Dspring-boot.run.jvmArguments=${jvm_arg_string}" \
      "-Dspring-boot.run.arguments=${arg_string}"
  else
    exec ./mvnw -q spring-boot:run \
      "-Dspring-boot.run.arguments=${arg_string}"
  fi
}

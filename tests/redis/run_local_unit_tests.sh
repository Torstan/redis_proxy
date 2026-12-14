#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
PROXY="${1:-${ROOT}/build/redis_proxy}"
HOST="127.0.0.1"

if ! command -v tclsh >/dev/null 2>&1; then
  echo "missing tclsh; install it to run Redis unit tests" >&2
  exit 2
fi

if ! command -v redis-server >/dev/null 2>&1; then
  echo "missing redis-server; install it to run Redis unit tests" >&2
  exit 2
fi

if [[ ! -x "${PROXY}" ]]; then
  echo "missing executable redis_proxy binary: ${PROXY}" >&2
  exit 2
fi

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/redis-proxy-unit.XXXXXXXX")"
REDIS_LOG="${TMP_DIR}/redis.log"
PROXY_LOG="${TMP_DIR}/proxy.log"
REDIS_PID=""
PROXY_PID=""

cleanup() {
  if [[ -n "${PROXY_PID}" ]]; then
    kill "${PROXY_PID}" 2>/dev/null || true
    wait "${PROXY_PID}" 2>/dev/null || true
  fi
  if [[ -n "${REDIS_PID}" ]]; then
    kill "${REDIS_PID}" 2>/dev/null || true
    wait "${REDIS_PID}" 2>/dev/null || true
  fi
  rm -rf "${TMP_DIR}"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

read -r REDIS_PORT PROXY_PORT < <(tclsh <<'EOF'
proc noop {args} {}
set s1 [socket -server noop -myaddr 127.0.0.1 0]
set s2 [socket -server noop -myaddr 127.0.0.1 0]
set p1 [lindex [fconfigure $s1 -sockname] 2]
set p2 [lindex [fconfigure $s2 -sockname] 2]
close $s1
close $s2
puts "$p1 $p2"
EOF
)

if [[ -z "${REDIS_PORT}" || -z "${PROXY_PORT}" ]]; then
  echo "failed to reserve ephemeral localhost ports" >&2
  exit 1
fi

wait_for_ping() {
  local name="$1"
  local pid="$2"
  local port="$3"
  local log_file="$4"
  local attempt
  for ((attempt = 0; attempt < 50; attempt++)); do
    if ! kill -0 "${pid}" 2>/dev/null; then
      echo "${name} exited before becoming ready" >&2
      [[ -f "${log_file}" ]] && cat "${log_file}" >&2
      return 1
    fi
    if [[ "$(tclsh "${ROOT}/tests/redis/harness/resp_command.tcl" "${HOST}" "${port}" PING 2>/dev/null || true)" == "PONG" ]]; then
      return 0
    fi
    sleep 0.1
  done
  echo "timed out waiting for ${name} on ${HOST}:${port}" >&2
  [[ -f "${log_file}" ]] && cat "${log_file}" >&2
  return 1
}

redis-server --bind "${HOST}" --port "${REDIS_PORT}" --save "" --appendonly no \
  --dir "${TMP_DIR}" --loglevel warning >"${REDIS_LOG}" 2>&1 &
REDIS_PID=$!

wait_for_ping "redis-server" "${REDIS_PID}" "${REDIS_PORT}" "${REDIS_LOG}"

"${PROXY}" --listen "${HOST}:${PROXY_PORT}" --redis "${HOST}:${REDIS_PORT}" \
  --workers 2 --backend-conns 2 >"${PROXY_LOG}" 2>&1 &
PROXY_PID=$!

wait_for_ping "redis_proxy" "${PROXY_PID}" "${PROXY_PORT}" "${PROXY_LOG}"

bash "${ROOT}/tests/redis/run_unit_tests.sh" "${HOST}" "${PROXY_PORT}"

if [[ -n "${PROXY_PID}" ]]; then
  kill "${PROXY_PID}" 2>/dev/null || true
  wait "${PROXY_PID}" 2>/dev/null || true
  PROXY_PID=""
fi

SANITIZER_RE="ERROR: AddressSanitizer|ERROR: LeakSanitizer|WARNING: ThreadSanitizer|SUMMARY: UndefinedBehaviorSanitizer|runtime error:"
if grep -E -q "${SANITIZER_RE}" "${PROXY_LOG}" 2>/dev/null; then
  echo "FAIL [sanitizer]: detected sanitizer report in redis_proxy log" >&2
  grep -E -n -C 3 "${SANITIZER_RE}" "${PROXY_LOG}" >&2 || true
  exit 1
fi

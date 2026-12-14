#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TLA_DIR="${ROOT_DIR}/formal/tla"
TLA_JAR="${TLA2TOOLS_JAR:-${ROOT_DIR}/formal/.cache/tla2tools-v1.8.0.jar}"
JAVA_BIN="${JAVA_BIN:-java}"
MODE="${1:-verify}"

if [[ ! -f "${TLA_JAR}" ]]; then
  echo "ERROR: tla2tools.jar not found at ${TLA_JAR}" >&2
  echo "Place TLA+ tools v1.8.0 at formal/.cache/tla2tools-v1.8.0.jar or set TLA2TOOLS_JAR." >&2
  exit 1
fi

run_tlc() {
  local name="$1" spec="$2" cfg="$3"
  local tmp_meta
  tmp_meta="$(mktemp -d /tmp/tlc_meta.XXXXXX)"
  trap 'rm -rf "${tmp_meta}"' RETURN

  local out
  if out="$("${JAVA_BIN}" -XX:+UseParallelGC -cp "${TLA_JAR}" tlc2.TLC \
      -workers auto -deadlock -cleanup -noGenerateSpecTE \
      -metadir "${tmp_meta}" -config "${cfg}" "${spec}" 2>&1)"; then
    local stats
    stats="$(printf '%s\n' "${out}" | grep -E "distinct states found|Finished in" | tail -n 2 | tr '\n' ' ')"
    echo "  PASS  ${name} (${stats})"
    return 0
  else
    echo "  FAIL  ${name}"
    printf '%s\n' "${out}" | grep -E "Error:|Invariant|Temporal|violated" | head -n 10
    return 1
  fi
}

run_tlc_expect_fail() {
  local name="$1" spec="$2" cfg="$3" expected="$4"
  local tmp_meta
  tmp_meta="$(mktemp -d /tmp/tlc_mut_meta.XXXXXX)"
  trap 'rm -rf "${tmp_meta}"' RETURN

  local out=""
  if out="$("${JAVA_BIN}" -XX:+UseParallelGC -cp "${TLA_JAR}" tlc2.TLC \
      -workers auto -deadlock -cleanup -noGenerateSpecTE \
      -metadir "${tmp_meta}" -config "${cfg}" "${spec}" 2>&1)"; then
    echo "  MISSED  ${name} (unexpectedly passed TLC!)"
    return 1
  elif printf '%s\n' "${out}" | grep -Eq "${expected}"; then
    local matched
    matched="$(printf '%s\n' "${out}" | grep -Em 1 "${expected}")"
    echo "  CAUGHT  ${name} -> ${matched}"
    return 0
  else
    echo "  ERROR   ${name} failed unexpectedly:"
    printf '%s\n' "${out}" | tail -n 15
    return 1
  fi
}

if [[ "${MODE}" == "verify" ]]; then
  echo "[formal/tla] Exhaustive model checking (8 Safety + 2 Liveness)..."
  run_tlc "Core (1 sess x 1 ch, MaxCmds=2, Reconnects=1)" \
    "${TLA_DIR}/ProxySessionChannel.tla" "${TLA_DIR}/ProxySessionChannel_Core.cfg"
  run_tlc "MultiChannel (1 sess x 2 ch, MaxCmds=2)" \
    "${TLA_DIR}/ProxySessionChannel.tla" "${TLA_DIR}/ProxySessionChannel_MultiChannel.cfg"
  run_tlc "MultiSession (2 sess x 1 ch, MaxCmds=1, Reconnects=1)" \
    "${TLA_DIR}/ProxySessionChannel.tla" "${TLA_DIR}/ProxySessionChannel_MultiSession.cfg"
  echo "[formal/tla] ALL 3 TLA+ model configurations verified (8 Safety + 2 Liveness)."
elif [[ "${MODE}" == "--mutate" ]]; then
  echo "[formal/tla] Running TLA+ defect & mutation checks..."
  TMP_DIR="$(mktemp -d /tmp/tla_mutants.XXXXXX)"
  trap 'rm -rf "${TMP_DIR}"' EXIT

  # BUG-1: Reproduce current production src/backend_channel.cpp:160 idle read_timeout_ms defect
  sed 's/FixIdleReadTimeout = TRUE/FixIdleReadTimeout = FALSE/' \
    "${TLA_DIR}/ProxySessionChannel_Core.cfg" > "${TMP_DIR}/Bug1_ProdIdleTimeout.cfg"
  run_tlc_expect_fail \
    "BUG-1 (current prod idle read_timeout_ms kills healthy channel / fresh req)" \
    "${TLA_DIR}/ProxySessionChannel.tla" \
    "${TMP_DIR}/Bug1_ProdIdleTimeout.cfg" \
    "Invariant Inv_NoSpuriousIdleTimeout is violated"

  # TLA-M1: Drop client_out_bytes_ == 0 guard on D011 direct-write fast path
  sed 's/\/\\ r.outBytes = 0/\/\\ TRUE/' \
    "${TLA_DIR}/ProxySessionChannel.tla" > "${TMP_DIR}/ProxySessionChannel.tla"
  run_tlc_expect_fail \
    "TLA-M1 (drop D011 client_out_bytes_==0 guard)" \
    "${TMP_DIR}/ProxySessionChannel.tla" \
    "${TLA_DIR}/ProxySessionChannel_Core.cfg" \
    "Invariant Inv_(DirectWriteExclusion|ClientReplyStrictFIFO) is violated"

  # TLA-M2: Omit NullPQ in detachOwner (dangling ReplySink* UAF)
  sed 's/!.pQ = NullPQ(@, s)/!.pQ = @/' \
    "${TLA_DIR}/ProxySessionChannel.tla" > "${TMP_DIR}/ProxySessionChannel.tla"
  run_tlc_expect_fail \
    "TLA-M2 (omit pending_queue_ detachOwner)" \
    "${TMP_DIR}/ProxySessionChannel.tla" \
    "${TLA_DIR}/ProxySessionChannel_Core.cfg" \
    "Invariant Inv_(NoDanglingOwnerAfterFinish|SessionChannelAffinity) is violated"

  # TLA-M3: Lost wakeup: omit writer_signal_.notify() on reader_done_
  sed 's/!.readerDone = TRUE, !.wSig = TRUE/!.readerDone = TRUE/' \
    "${TLA_DIR}/ProxySessionChannel.tla" > "${TMP_DIR}/ProxySessionChannel.tla"
  run_tlc_expect_fail \
    "TLA-M3 (lost wakeup: omit writer_signal_.notify on reader_done_)" \
    "${TMP_DIR}/ProxySessionChannel.tla" \
    "${TLA_DIR}/ProxySessionChannel_Core.cfg" \
    "Temporal property Live_ChannelStopTerminates was violated"

  echo "[formal/tla] ALL 4 defect & mutation checks caught."
else
  echo "Usage: $0 [verify|--mutate]" >&2
  exit 2
fi

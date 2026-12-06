#!/usr/bin/env bash
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
JAVA_BIN="${JAVA_HOME:+${JAVA_HOME}/bin/java}"
JAVA_BIN="${JAVA_BIN:-java}"
WORK_TMP="$(mktemp -d "${TMPDIR:-/tmp}/amoro-009-tlc.XXXXXX")"
trap 'rm -rf "$WORK_TMP"' EXIT

TLA2TOOLS_URL="https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar"
TLA2TOOLS_SHA256="28db9aefb82351b746c3d87cfab58a9c82ae704ebcc9ee7544b79e68462d6f1b"

verify_sha256() {
  local file="$1"
  local expected="$2"
  local actual=""
  if command -v shasum >/dev/null 2>&1; then
    actual="$(shasum -a 256 "${file}" | awk '{print $1}')"
  elif command -v sha256sum >/dev/null 2>&1; then
    actual="$(sha256sum "${file}" | awk '{print $1}')"
  else
    echo "ERROR: neither shasum nor sha256sum is available to verify tla2tools.jar" >&2
    exit 1
  fi
  if [[ "${actual}" != "${expected}" ]]; then
    echo "ERROR: SHA-256 mismatch for ${file}: expected ${expected}, got ${actual}" >&2
    exit 1
  fi
}

if [[ -n "${TLA2TOOLS_JAR:-}" && -f "${TLA2TOOLS_JAR}" ]]; then
  TLC_JAR="${TLA2TOOLS_JAR}"
else
  TLC_JAR="${WORK_TMP}/tla2tools.jar"
  curl -fsSL "${TLA2TOOLS_URL}" -o "${TLC_JAR}"
  verify_sha256 "${TLC_JAR}" "${TLA2TOOLS_SHA256}"
fi

cp "${SCRIPT_DIR}"/*.tla "${SCRIPT_DIR}"/*.cfg "${WORK_TMP}/"
cd "${WORK_TMP}"

echo "=== [1/2] Exhaustive Check: OptimizingTaskLifecycleAndQuota (Safety + Temporal Liveness) ==="
"${JAVA_BIN}" -XX:+UseParallelGC -cp "${TLC_JAR}" tlc2.TLC -workers auto -cleanup \
  -config OptimizingTaskLifecycleAndQuota.cfg OptimizingTaskLifecycleAndQuota

echo "=== [2/2] Exhaustive Check: PlanningAdmissionAndPayloadBudget (Safety + Temporal Liveness) ==="
"${JAVA_BIN}" -XX:+UseParallelGC -cp "${TLC_JAR}" tlc2.TLC -workers auto -cleanup \
  -config PlanningAdmissionAndPayloadBudget.cfg PlanningAdmissionAndPayloadBudget

VERIFY_008="${VERIFY_008_MODELS:-true}"
if [[ "${VERIFY_008}" == "true" ]]; then
  SCRIPT_008="${REPO_ROOT}/specs/008-ams-scheduling-control-plane/tla/verify-nextgen-tla.sh"
  if [[ ! -x "${SCRIPT_008}" ]]; then
    echo "ERROR: VERIFY_008_MODELS=true but ${SCRIPT_008} is missing or not executable." >&2
    exit 1
  fi
  echo "=== [3/3] Regression Check: 008 Control-Plane TLA+ Suite ==="
  TLA2TOOLS_JAR="${TLC_JAR}" "${SCRIPT_008}"
  echo "ALL 009 + 008 OPTIMIZING CONTROL PLANE TLA+ SPECIFICATIONS (5 MODELS) VERIFIED WITH 0 ERRORS."
else
  echo "ALL 009 OPTIMIZING CONTROL PLANE TLA+ SPECIFICATIONS (2 MODELS) VERIFIED WITH 0 ERRORS (008 regression skipped)."
fi

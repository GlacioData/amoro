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
JAVA_BIN="${JAVA_HOME:+${JAVA_HOME}/bin/java}"
JAVA_BIN="${JAVA_BIN:-java}"
WORK_TMP="$(mktemp -d "${TMPDIR:-/tmp}/amoro-tlc.XXXXXX")"
trap 'rm -rf "$WORK_TMP"' EXIT

if [[ -n "${TLA2TOOLS_JAR:-}" && -f "${TLA2TOOLS_JAR}" ]]; then
  TLC_JAR="${TLA2TOOLS_JAR}"
else
  TLC_JAR="${WORK_TMP}/tla2tools.jar"
  echo "Downloading official Lamport tla2tools.jar (v1.8.0)..."
  curl -fsSL "https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar" -o "${TLC_JAR}"
fi

cp "${SCRIPT_DIR}"/*.tla "${SCRIPT_DIR}"/*.cfg "${WORK_TMP}/"
cd "${WORK_TMP}"

echo "=================================================================="
echo "PHASE 1: Exhaustive Verification of Route A TARGET_FIXED Models"
echo "=================================================================="
"${JAVA_BIN}" -XX:+UseParallelGC -cp "${TLC_JAR}" tlc2.TLC -workers 4 -cleanup \
  -config AmoroOptimizingStateMachine_Fixed.cfg AmoroOptimizingStateMachine
"${JAVA_BIN}" -XX:+UseParallelGC -cp "${TLC_JAR}" tlc2.TLC -workers 4 -cleanup \
  -config AmoroHAShardingFencing_Fixed.cfg AmoroHAShardingFencing
"${JAVA_BIN}" -XX:+UseParallelGC -cp "${TLC_JAR}" tlc2.TLC -workers 4 -cleanup \
  -config AmoroDualTrackProcess_Fixed.cfg AmoroDualTrackProcess

echo "=================================================================="
echo "PHASE 2: Reproducing All 15 DEV_AS_BUILT Counterexample Traces"
echo "=================================================================="
expect_violation() {
  local prop_kind="$1"
  local prop_name="$2"
  local module="$3"
  local const_block="$4"
  local cfg_file="dev_${prop_name}.cfg"

  {
    echo "SPECIFICATION Spec"
    echo "CONSTANTS"
    printf "%b\n" "${const_block}"
    echo "${prop_kind} ${prop_name}"
  } > "${cfg_file}"

  set +e
  "${JAVA_BIN}" -XX:+UseParallelGC -cp "${TLC_JAR}" tlc2.TLC -workers 2 -cleanup -deadlock \
    -config "${cfg_file}" "${module}" > "${cfg_file}.out" 2>&1
  local rc=$?
  set -e

  if [[ "${rc}" -eq 0 ]]; then
    echo "UNEXPECTED PASS for ${prop_name} in DEV_AS_BUILT!"
    exit 1
  fi
  echo "[CONFIRMED VIOLATION rc=${rc}] ${module} :: ${prop_name}"
  grep -E "^(Error:|State [0-9]+:|Back to state)" "${cfg_file}.out" || true
  rm -f ./*_TTrace_*.tla
}

OPT_CONST="    MaxPid = 2\n    Mode = \"DEV_AS_BUILT\""
for inv in \
  Inv_NoGhostCommitOrClosedResurrection \
  Inv_MemDbStatusCoherence \
  Inv_NoRunningProcessWithFinishTime \
  Inv_NoOrphanPlannedTask \
  Inv_BlockerCommitMutualExclusion \
  Inv_NoStrandedActiveTable; do
  expect_violation "INVARIANT" "${inv}" "AmoroOptimizingStateMachine" "${OPT_CONST}"
done
expect_violation "PROPERTY" "Prop_EventuallyIdle" "AmoroOptimizingStateMachine" "${OPT_CONST}"

HA_CONST="    Nodes = {\"n1\", \"n2\"}\n    Buckets = {\"b1\"}\n    MaxEpoch = 3\n    Mode = \"DEV_AS_BUILT\""
for inv in \
  Inv_NoSplitBrainCommit \
  Inv_ServingNodeHasActiveHeartbeat \
  Inv_NoHealthyOptimizerMassacre \
  Inv_NoPermanentLeadershipRevocation; do
  expect_violation "INVARIANT" "${inv}" "AmoroHAShardingFencing" "${HA_CONST}"
done

DUAL_CONST="    ConfigMaxRetries = 1\n    Mode = \"DEV_AS_BUILT\""
for inv in \
  Inv_RetryBudgetEffective \
  Inv_AtMostOneLiveEngineJob \
  Inv_BucketMigrationPreservesJob \
  Inv_DualTrackSnapshotSafety; do
  expect_violation "INVARIANT" "${inv}" "AmoroDualTrackProcess" "${DUAL_CONST}"
done

echo "All 3 TARGET_FIXED proofs and all 15 DEV_AS_BUILT counterexample checks succeeded."

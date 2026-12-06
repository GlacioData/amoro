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
WORK_TMP="$(mktemp -d "${TMPDIR:-/tmp}/amoro-nextgen-tlc.XXXXXX")"
trap 'rm -rf "$WORK_TMP"' EXIT

if [[ -n "${TLA2TOOLS_JAR:-}" && -f "${TLA2TOOLS_JAR}" ]]; then
  TLC_JAR="${TLA2TOOLS_JAR}"
else
  TLC_JAR="${WORK_TMP}/tla2tools.jar"
  curl -fsSL "https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar" -o "${TLC_JAR}"
fi

cp "${SCRIPT_DIR}"/*.tla "${SCRIPT_DIR}"/*.cfg "${WORK_TMP}/"
cd "${WORK_TMP}"

echo "=== [1/3] Exhaustive Check: NextGenReconcileKernel (Safety + Temporal Liveness) ==="
"${JAVA_BIN}" -XX:+UseParallelGC -cp "${TLC_JAR}" tlc2.TLC -workers 4 -cleanup \
  -config NextGenReconcileKernel.cfg NextGenReconcileKernel

echo "=== [2/3] Exhaustive Check: NextGenMultiFormatCoordinator (Iceberg / Paimon / Lance) ==="
"${JAVA_BIN}" -XX:+UseParallelGC -cp "${TLC_JAR}" tlc2.TLC -workers 4 -cleanup \
  -config NextGenMultiFormatCoordinator.cfg NextGenMultiFormatCoordinator

echo "=== [3/3] Exhaustive Check: NextGenShardedScaleScheduler (Epoch Sharding + 2-Phase Resource) ==="
"${JAVA_BIN}" -XX:+UseParallelGC -cp "${TLC_JAR}" tlc2.TLC -workers 4 -cleanup \
  -config NextGenShardedScaleScheduler.cfg NextGenShardedScaleScheduler

echo "ALL 3 NEXT-GEN CONTROL PLANE TLA+ SPECIFICATIONS VERIFIED WITH 0 ERRORS."

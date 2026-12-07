<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Spec 009 Verification Evidence Report (Java 11)

- **Branch**: `feat/ams-optimizing-control-plane`
- **Verification Runtime**: Oracle JDK `11.0.28+12-LTS-279` (macOS aarch64), Maven `3.9.11` (offline reactor `-o -B -ntp`)
- **Source Compatibility**: Strict JDK 8 stdlib API compliance (`0` JDK 9+ stdlib leaks across all `258` existing/added `.java` files in `50443105a..working`; `0` missing Apache License 2.0 headers; `0` Checkstyle violations across all modules)

---

## 1. Gate 1 — 5-Model Exhaustive TLA+ Formal Verification (TLC on JDK 11)

Executed via:
```bash
JAVA_HOME=/Library/Java/JavaVirtualMachines/jdk-11.jdk/Contents/Home \
TLA2TOOLS_JAR=.../tla2tools.jar \
bash specs/009-optimizing-control-plane-unification/tla/verify-optimizing-tla.sh
```
(`tla2tools.jar v1.8.0` SHA-256 pinned: `28db9aefb82351b746c3d87cfab58a9c82ae704ebcc9ee7544b79e68462d6f1b`)

| # | TLA+ Model | Properties Checked | Generated States | Distinct Reachable States | Depth | Result |
| ---: | :--- | :--- | ---: | ---: | ---: | :--- |
| 1 | `OptimizingTaskLifecycleAndQuota` (009) | Safety + Temporal Liveness | 5,931,110 | 1,678,229 | 37 | **0 errors** (1m 08s) |
| 2 | `PlanningAdmissionAndPayloadBudget` (009) | Safety + Temporal Liveness | 87,118 | 16,143 | 21 | **0 errors** (4s) |
| 3 | `NextGenReconcileKernel` (008) | Safety + Temporal Liveness | 511 | 274 | 33 | **0 errors** (<1s) |
| 4 | `NextGenMultiFormatCoordinator` (008) | Safety (Iceberg/Paimon/Lance) | 27,987 | 5,664 | 19 | **0 errors** (<1s) |
| 5 | `NextGenShardedScaleScheduler` (008) | Safety (Epoch Sharding + 2-Phase) | 46,557 | 7,351 | 19 | **0 errors** (<1s) |
| **Total** | **5 Models (009 + 008)** | **30 Safety + 5 Temporal Liveness** | **6,093,283** | **1,707,661** | — | **ALL VERIFIED (0 ERRORS)** |

---

## 2. Gate 2 — P1 Deny-by-Default ASM Architecture Guard, Retirement & Lance Contract

| Check | Suite / Command | Observed Result |
| :--- | :--- | :--- |
| P1 `CodeSource` ASM Guard (`amoro-ams`) | `ControlPlaneFormatDecouplingArchitectureTest` | **3/3 PASS** (`0` violations across all non-whitelisted `org.apache.amoro.server..` classes; SHA-256-locked shrink-only P2 canonical baseline) |
| Monolith Retirement | `grep -rn "OptimizingQueue\|LegacySchedulingFixture\|LegacyCommitFixture\|OptimizingCommitGuard" amoro-ams/src/` | **0 matches** (`OptimizingQueue.java`, `OptimizingCommitGuard.java`, `OptimizingCommitExecutor.java` deleted) |
| Lance Independent Module (`amoro-format-lance`) | `TestLanceFormatLifecyclePlugin` + `TestLanceFormatLifecycleContract` | **8/8** + **5/5 PASS** (single compile dep `amoro-common`, `GPU_VECTOR` ring routing verified in `amoro-ams`) |
| Spotless + Checkstyle (8 Modules) | `spotless:check checkstyle:check` | **0 Checkstyle violations**, Spotless clean |
| Protected Contract Files | `git diff --exit-code -- amoro-ams/pom.xml dist/pom.xml '**/*.thrift'` | **0 edits** (100% Thrift wire compatibility) |

---

## 3. Gate 3 — Chaos, Security & Recovery Regression (JDK 11)

| Suite | Scope | Result |
| :--- | :--- | :--- |
| `TestOptimizingUnificationChaosRegression` | BUG-01..07, poison-pill timeout convergence, detach/reattach overlap, fenced writes | **10/10 PASS** |
| `TestControlPlaneChaosTlaRegression` | All 008 + `testTla06` TLA+ chaos scenarios | **16/16 PASS** |
| `TestOptimizingPayloadCodecSecurity` + `TestOptimizingPayloadCodec` | CWE-409 Zip Bomb, CWE-502 exact allowlist, streaming decode | **6/6** + **19/19 PASS** |
| `TestPlanningAdmissionAndTieredReadyRing` | Two-tier quota ring, per-table dynamic quota, O(1) worker index, waiter wakeup, `configVersion` ABA | **17/17 PASS** |
| `TestOptimizingRecoveryCoordinator` | Legacy `RUNNING` + `attempt_id` backfill, `COMMITTING`/`RECOVERY_REPLAY`, corrupt close, 15m stale owner | **22/22 PASS** |
| `TestControlPlaneProductionCutover` | Live wired AMS cutover (Iceberg + Paimon + cancel + group switch + drop + `OptimizingQueue` absent) | **2/2 PASS** |
| `TestDefaultOptimizingService` | Full live Thrift Optimizing RPC + Hive Metastore | **26/26 PASS** |
| `TestOptimizingRecoveryWithMySQL` | Real Docker MySQL recovery, Paimon PK publication survival, CAS conflict rollback | **12/12 PASS** |
| `TestJdbcConnectionTimeoutWithMySQL` | Real Docker MySQL `testWhileIdle` & JDBC timeout resilience | **15/15 PASS** |

---

## 4. Gate 4 — 100k-Table Performance, IO & Memory Budget Benchmarks (JDK 11)

Measured post-final-edit by `TestOptimizingThroughputAndMemoryBudgetBenchmark` (`6/6 PASS` in `2.82 s`) and `TestControlPlaneHundredThousandTableScale` (`4/4 PASS` in `0.925 s`):

| Dimension | Legacy Baseline (`OptimizingQueue`) | Spec 009 Hard Gate | Real Measured Result (JDK 11.0.28) | Improvement |
| :--- | :--- | :--- | :--- | :--- |
| **100,000 idle tables retained heap** | `1–3 GB` (`10–30 KB/table`) | `<= 64 MiB` (`<= 384 B/table`) | **`24,404,544 B` (`244.05 B/table`, allocated `324.41 B/table`)**; scale suite: **`32,575,792 B` (`325.76 B/table`, allocated `359.38 B/table`)** | **40×–122× lower memory** |
| **Idle patrol DB writes & steady reads** | `~3,333 writes/s + ~8,333 reads/s` | `0` DB writes (`>= 100×` drop) | **`0` DB writes, `0` JDBC writes, `0` steady DB reads** across `5,100` idle reconciles + **0 DB writes** on 55+ timer/`requestManagedEvaluation` no-op cycles (`TestTableLifecycleController`) | **∞ / >100× IO reduction** |
| **100k tables / 1,000 ready `pollTask` P99** | Worst-case `3,000 ms` (fair lock + `tryLock(10ms)`) | `< 10 ms` (`>= 100×` faster) | **P50 `0.6710 ms`, P95 `3.2086 ms`, P99 `6.9039 ms`** (`3.0584 ms` in scale suite); **`4,375.99 polls/s`**, **`13,127.97 ops/s`** | **434×–980× lower P99** |
| **Batch cancel `M = 500` tasks SQL count** | `500` per-row `UPDATE` SQLs | `1` fenced batch `UPDATE` SQL | **`1` SQL** (`m4_batch_cancel_sql_count = 1`, `m4_batch_cancel_jdbc_count = 1`; `3` total process lifecycle updates) | **500× fewer task-cancel SQLs** |
| **DB connection hold during remote commit** | Seconds–minutes (`OptimizingCommitGuard`) | `0 ms` | **`0.0000 ms`**, `0` active conns, `0` DBCP2 `getNumActive()` observed during `272.19 ms` remote commit | **100% eliminated** |
| **`PlanningMemoryBudget` & 48 MiB streaming codec** | Unbounded OOM + 3× `unGzip` heap spike | `<=` node budget, `0 B` leak, bounded stream | **Peak `463,312 B <= 2 MiB`**, **`0 B` leak** (analysis/payload/total across real `OptimizingGroupCoordinator` waves); `48 MiB` GZIP (`142,178 B` compressed) decoded in **`31,432 B` decode alloc / `3,145,728 B` heap** inside `-Xmx32m` subprocess | **>50×–100× decode peak drop** |
| **External maintenance tracking (500 jobs)** | 500 sleeping threads (`Thread.sleep`) | 0 sleeping threads | **500/500 completed in `235.70 ms`** with `0` blocking sleep threads | **∞ thread reduction** |

---

## 5. Gate 5A — Full 8-Module Local Java 11 Unit Test Regression (Phase 1 Baseline + Post-Final-Edit Re-Verification)

Post-final-edit re-verification after the live MySQL 5.7 zero-write idle `IDLE -> EVALUATING -> IDLE` + `TableSummary` deduplication fixes passed **`255/255`** tests with **`0` failures / `0` errors / `0` skipped** (`235/235` across the 19 `amoro-ams` suites + `8/8` `TestLanceFormatLifecyclePlugin` + `12/12` `TestOptimizingRecoveryWithMySQL`) and `0` Checkstyle violations across all 6+ reactor modules. The full 8-module unfiltered Phase 1 sweep executed prior to the follow-up passes:

| Module | Tests Run | Passed | Failed | Errors | Skipped | Status |
| :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| `amoro-common` | 198 | 198 | 0 | 0 | 0 | **PASS** |
| `amoro-format-lance` | 8 | 8 | 0 | 0 | 0 | **PASS** |
| `amoro-format-iceberg` | 528 | 527 | 0 | 0 | 1 | **PASS** |
| `amoro-format-mixed/amoro-mixed-hive` | 186 | 186 | 0 | 0 | 0 | **PASS** |
| `amoro-format-paimon` | 1,911 | 1,909 | 0 | 0 | 2 | **PASS** |
| `amoro-optimizer/amoro-optimizer-common` | 32 | 32 | 0 | 0 | 0 | **PASS** |
| `amoro-optimizer/amoro-optimizer-standalone` | 0 | 0 | 0 | 0 | 0 | **PASS** (compiled & Spotless/Checkstyle clean) |
| `amoro-ams` (Docker MySQL isolated JVMs) | 27 | 27 | 0 | 0 | 0 | **PASS** (`12/12` + `15/15`) |
| `amoro-ams` (full non-MySQL unfiltered) | 1,931 | 1,901 | 5* | 6* | 19 | **0 Spec-009 Regressions** |
| **Total (8 Modules)** | **4,821** | **4,788** | **5*** | **6*** | **22** | **100% Spec-009 Green** |

*\*Pre-existing untouched base-branch failures verified via `git blame`/`git show` prior to `50443105a`:*
1. `TestOptimizerGroupKeeper` (`4` failures): ancestor commit `b90b4468d` added `Thread.sleep(1000)` to `AbstractKeeper.run()`, exceeding the `200–300 ms` waits in `TestOptimizerGroupKeeper` (`ca9b07d90`).
2. `TestPaimonPluginLoading.yamlInstallsPaimonOptimizerFactoryDisabledByDefault` (`1` failure): ancestor commit `20ef55662` already set `enabled: true` for `paimon` in `dist/src/main/amoro-bin/conf/plugins/process-factories.yaml`.
3. `TestDefaultProcessService` (`5` timeout errors): untouched `ActionCoordinatorScheduler.getStartDelay` (`55696c58c`/`20ef55662`) waits on `24h` mock interval.
4. `LdapPasswdAuthenticationProviderTest` (`1` error): BouncyCastle signed-JAR `SecurityException` on JDK 11 (`11989906a`).

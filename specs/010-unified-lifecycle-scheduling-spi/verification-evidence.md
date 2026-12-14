<!--
 - Licensed to the Apache Software Foundation (ASF) under one
 - or more contributor license agreements.  See the NOTICE file
 - distributed with this work for additional information
 - regarding copyright ownership.  The ASF licenses this file
 - to you under the Apache License, Version 2.0 (the
 - "License"); you may not use this file except in compliance
 - with the License.  You may obtain a copy of the License at
 -
 -   http://www.apache.org/licenses/LICENSE-2.0
 -
 - Unless required by applicable law or agreed to in writing,
 - software distributed under the License is distributed on an
 - "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 - KIND, either express or implied.  See the License for the
 - specific language governing permissions and limitations
 - under the License.
 -->

# Verification Evidence: 010 Unified Lifecycle Scheduling & Multi-Lake SPI (`S010-PR1` – `S010-PR7`)

**Branch**: `feat/ams-unified-lifecycle-scheduling` (base `feat/ams-optimizing-control-plane` / design commit `8352195d1`)
**Verification Date**: 2026-12-14
**Runtime**: Native arm64 JDK 17 (`Java SE 17.0.12`, `/Library/Java/JavaVirtualMachines/jdk-17.jdk/Contents/Home`) + Maven `3.9.11` + ByteBuddy Agent `1.12.19` + Production JDK 8 API gate (`-Dmaven.compiler.release=8`, bytecode major ≤ 52)

---

## 1. Local Commit Chain (`S010-PR1` – `S010-PR7`)

| Slice | Commit SHA | Scope | Tasks |
| :--- | :--- | :--- | :--- |
| Design | `8352195d1` | Converged 010 specs, plan, data model, contracts, quickstart, HTML blueprint, and tasks | Design |
| `S010-PR1` | `12ca6c415` | `amoro-common` 3-channel SPI, typed `ExecuteEngine` probe, `LocalExecutionEngine`, `syncFenced`, broken/dup SPI cleanup | `T001`–`T009` |
| `S010-PR2` | `e21b12796` | Independent 010 3-DB DDL (`upgrade-unified-lifecycle-010.sql`), portable optimizing isolation, 3-class lock fencing, single-owner `ActionLaneStore` | `T010`–`T017` |
| `S010-PR3` | `d6b52df00` | 3-channel unified control plane core, HA liveness & two-phase lock-free drain, safe two-phase table drop, unified cancel routing, 8-dim isolation | `T018`–`T030` |
| `S010-PR4` | `a4d358001` | Standalone `ExecuteEngineManager`, transactional 7-step `FormatLifecyclePluginManager`, `lifecycle-plugins.yaml`, native Iceberg/Paimon/Lance plugins, atomic production cutover | `T031`–`T036` |
| `S010-PR5` | `d099e021a` | Bottom-up zero legacy residue removal (`98 files, +2,674 / -14,645`), immutable read-only `AbstractTableRuntime.getProcessStates()` view, doc updates | `T037`–`T042` |
| `S010-PR6` | `b6b5b2acb` | Multi-lake 6+3 equivalence, Lance real control-plane integration, single-table fairness, 4-format 3-channel execution, Q1/Q2 chaos recovery, 8-dim isolation, REST + real Thrift cancel suites (`17 files, +11,517`) | `T043`–`T049` |
| `S010-PR7` | *(this commit)* | 1,024-table mixed backpressure + mailbox zero-I/O + 3-layer resource budget benchmark (`T050`), Derby 7,600-row seeded upgrade test (`T051`), live Docker MySQL 5.7 / PG 15 `EXPLAIN` (`T053`), dist tarball audit (`T054`), and this evidence report | `T050`–`T054` |

---

## 2. Gate 0 & `T052`: JDK 8 API Compatibility, Compliance & Guardrails

- **Production JDK 8 API Compilation** (`clean spotless:check checkstyle:check compile -Dmaven.compiler.release=8` across `amoro-common`, `amoro-format-lance`, `amoro-format-iceberg`, `amoro-format-mixed/amoro-mixed-hive`, `amoro-format-paimon`, `amoro-ams`, `amoro-optimizer/amoro-optimizer-common`, `amoro-optimizer/amoro-optimizer-standalone`, `dist`):
  - **Result**: `BUILD SUCCESS`
  - **Spotless**: `0` violations
  - **Checkstyle**: `0` violations
  - **Bytecode Major Version Audit**: `2,307 / 2,307` compiled `.class` files verified with `major <= 52` (`major > 52 count = 0`).
- **Apache RAT License Check (`apache-rat:check`)**:
  - Verified across all `171` changed/new 010 files (`8352195d1..HEAD` + PR7 additions): **`0` unapproved license violations**.
  - *(Pre-existing 8 unapproved files in base repo such as `build.sh`, `release-notes/1.0.x.MD`, `specs/009-.../*.cfg`, `upgrade-0.8.0-to-0.9.0.sql`, `update_amoro.sh` were untouched by 010.)*
- **Frozen 20+2 P2 Outer-Ring Classes & Thrift IDL Zero-Diff (`8352195d1..HEAD`)**:
  - `git diff --name-only 8352195d1..HEAD` over all 20 frozen P2 paths (`RestCatalogService`, `TableManagementService`, `CatalogBuilder`, `InternalCatalog*`, `table/internal/*`, `InternalTableUtil`, `MixedAndIcebergTableDescriptor`, `ServerTableDescriptor`, `dashboard/component/reverser/*`, `TableStatCollector`, `TableController`, `CatalogController`) and `amoro-common/src/main/thrift/**`: **strictly empty (`0` files changed)**.
- **`quickstart.md` §2.1 Zero-Residue & Paimon SPI Audit**:
  - Legacy files (`ProcessFactory`, `ActionCoordinator`, `ProcessTriggerStrategy`, `LegacyProcessFactoryBridge`, `SupportsProcessPlugins`, `ProcessService`, `ActionCoordinatorScheduler`, `TableProcessFactoryManager`, `ProcessFactoryRouter`, `TableProcessExecutor`, `DefaultActionCoordinator`, `SupportProcessManagement`, `IcebergProcessFactory`, `AbstractIcebergMaintenanceProcess`, `HiveCommitSyncProcess`, `PaimonProcessFactory`, `PaimonMaintainProcessFactory`, `PaimonTableMetaSyncProcess`, `process-factories.yaml`, `amoro-ams/.../META-INF/services/org.apache.amoro.process.ExecuteEngine`, `**/META-INF/services/org.apache.amoro.process.ProcessFactory`): **`0` files remaining**.
  - Legacy symbol scan across `amoro-common/src`, `amoro-ams/src`, `amoro-format-{iceberg,mixed,paimon,lance}/src`: **`0` legacy symbol references**.
  - Broken Paimon SPIs (`TableMaintainerProvider`, `TableFormatPlugin`): **absent**; all 4 valid Paimon SPIs (`FormatCatalogFactory`, `FormatTableDescriptor`, `FormatLifecyclePlugin`, `TaskRecoveryCodecProvider`): **intact**.

---

## 3. Gates 1–4 (`S010-PR6` `T049` Fresh Surefire XML Verification)

All old `surefire-reports` were deleted before execution; every listed test class was verified from freshly generated Surefire XMLs (`tests - skipped > 0 && failures == 0 && errors == 0`):

| Gate | Module | Test Class | Tests | Failures | Errors | Skipped |
| :--- | :--- | :--- | ---: | ---: | ---: | ---: |
| Gate 1 | `amoro-ams` | `ControlPlaneFormatDecouplingArchitectureTest` | 3 | 0 | 0 | 0 |
| Gate 1 | `amoro-ams` | `TestFormatLifecyclePluginManager` | 9 | 0 | 0 | 0 |
| Gate 2 | `amoro-ams` | `TestSingleTableSerialArbitrationAndFairness` | 16 | 0 | 0 | 0 |
| Gate 2 | `amoro-ams` | `TestUnifiedThreeChannelExecution` | 1 | 0 | 0 | 0 |
| Gate 2 | `amoro-ams` | `TestUnifiedThreeChannelTransitions` | 23 | 0 | 0 | 0 |
| Gate 3 | `amoro-ams` | `TestThreeChannelCrashAndHandoffRecovery` | 30 | 0 | 0 | 0 |
| Gate 3 | `amoro-ams` | `TestLegacyMaintenanceUpgradeNormalization` | 7 | 0 | 0 | 0 |
| Gate 3 | `amoro-ams` | `TestSafeTwoPhaseTableDrop` | 14 | 0 | 0 | 0 |
| Gate 3 | `amoro-ams` | `TestUnifiedLifecyclePersistenceAndLockOrder` | 67 | 0 | 0 | 0 |
| Gate 4 | `amoro-common` | `TestUnifiedLifecycleSpiContracts` | 12 | 0 | 0 | 0 |
| Gate 4 | `amoro-format-iceberg` | `TestIcebergUnifiedLifecycleEquivalence` | 49 | 0 | 0 | 0 |
| Gate 4 | `amoro-format-iceberg` | `TestIcebergAndMixedControlPlaneAdapters` | 16 | 0 | 0 | 0 |
| Gate 4 | `amoro-format-paimon` | `TestPaimonUnifiedLifecycleEquivalence` | 52 | 0 | 0 | 0 |
| Gate 4 | `amoro-format-paimon` | `TestPaimonControlPlaneAdapters` | 15 | 0 | 0 | 0 |
| Gate 4 | `amoro-format-lance` | `TestLanceFormatLifecyclePlugin` | 12 | 0 | 0 | 0 |
| Gate 4 | `amoro-ams` | `TestLanceControlPlaneIntegration` | 3 | 0 | 0 | 0 |
| Gate 4 | `amoro-ams` | `TestSelfOptimizingTableMetrics` | 6 | 0 | 0 | 0 |
| Gate 4 | `amoro-ams` | `TestMaintenanceZeroPollutionIsolation` | 3 | 0 | 0 | 0 |
| Gate 4 | `amoro-ams` | `TestUnifiedThreeChannelCancelRouting` | 9 | 0 | 0 | 0 |
| Gate 4 | `amoro-ams` | `TestDefaultOptimizingService` | 26 | 0 | 0 | 0 |
| **Total** | **5 modules** | **20 classes** | **373** | **0** | **0** | **0** |

Additionally verified in `S010-PR5` final gate (`d099e021a`): **32 suites = 426 / 426 PASS (0 fail, 0 err, 0 skip)** across `amoro-common`, `amoro-format-{iceberg,paimon,lance}`, and `amoro-ams`.

---

## 4. Gate 5.1 (`T050`): 1,024-Table Mixed Backpressure, Mailbox Zero-I/O & 3-Layer Resource Budget

Fresh Surefire verification on `s010-pr7-gate`: `TestUnifiedLifecycleBackpressureAndScaleBenchmark` — **`4 / 4 PASS` (`failures=0, errors=0, skipped=0`)**.

### 4.1 Mixed Load, Saturation Backpressure & Isolation
- **Workload**: `1,024` tables (`128` slow local maintenance + `16` remote async + `880` distributed optimizing).
- **Queue & Thread Bounds**: `ams_lifecycle_local_maintenance_queue_depth = 28/28`, `eval_queue = 64/64`, `peak_workers = 17`, `mailbox_workers = 4`, `rejections = 36`, final `queue_depth = 0`, all capacity reservations cleanly returned (`local_free = 32/32`, `eval_free = 66/66`).
- **Post-Saturation Wakeup**: `resumed = 49 / 49` (**`100.00%`**), `local_success = 128`, `remote_success = 16`.
- **Maintenance Eval Isolation**: While `maintenance_eval_free = 0` (100% saturated), `evalPlanExecutor()` completed **`880` optimizing plans in `1,847.165 ms`** without starvation.

### 4.2 Instrumented Mailbox-Thread Direct I/O (`== 0` Hard Threshold)
- Exercised cold/TTL-expired/explicitly-invalidated `ActiveBlockerCache` loads (`blocker_loads = 3`), initial attach recovery, recovery retry after transient SQL failure (`attempts = 2`, `retry_delay_ms = 30000`), and saturation backoff:
  - Total JDBC calls: **`38,627`** → Mailbox-thread direct JDBC calls: **`0`**
  - Total HTTP callbacks: **`1,682`** → Mailbox-thread direct HTTP calls: **`0`**
  - Total storage callbacks: **`630`** → Mailbox-thread direct storage calls: **`0`**

### 4.3 Latency P99 (`< 10 ms` Hard Threshold, 160 Warmup + 1,600 Measured Samples)
| Operation | P50 | P95 | P99 | Threshold | Verdict |
| :--- | ---: | ---: | ---: | ---: | :---: |
| Hot-table reconcile | `0.372 ms` | `1.246 ms` | **`2.436 ms`** | `< 10.0 ms` | PASS |
| `pollTask` | `0.298 ms` | `1.058 ms` | **`2.048 ms`** | `< 10.0 ms` | PASS |

### 4.4 3-Layer Resource Budgets (`F25-D`)
1. **Layer 1 — Resident Memory (`100,000` tables, controlled GC heap delta)**:
   - `TableControlEnvelope` allocated: `268.24 B/table`; retained: **`268.63 B/table`** (threshold `<= 384 B/table`, **30% headroom**).
   - Full `Envelope + Controller + Checkpoint + Registry` retained: `920.46 B/table`.
2. **Layer 2 — Checkpoint JSON Size Ceilings**:
   | Scenario | Schedules | UTF-8 Bytes | Ceiling | Verdict |
   | :--- | ---: | ---: | ---: | :---: |
   | `idle` | 0 | `164 B` | `512 B` | PASS |
   | `active_remote` | 6 | `1,227 B` | `1,536 B` | PASS |
   | `active_local` | 6 | `1,307 B` | `1,536 B` | PASS |
   | `handoff` | 6 | `1,659 B` | `2,048 B` | PASS |
   | `recovery_cancel` | 6 | `1,821 B` | `2,048 B` | PASS |
3. **Layer 3 — Transient Allocations (`ThreadMXBean.getThreadAllocatedBytes`)**:
   - `idle_reconcile` (`2,048` ops): `345.90` → `343.97 B/op` (retained delta `2,104 B`)
   - `arbitration` (`8,192` ops): `336.54` → `336.00 B/op` (retained delta `2,240 B`)
   - `serialization` (`4,096` ops): `11,673.15` → `11,672.33 B/op` (retained delta `3,072 B`)
   - `recovery` (`1,024` ops): `116,224.92` → `116,400.83 B/op` (retained delta `2,168 B`)

---

## 5. Gate 5.2 (`T051` & `T053`): 3-Database New Install, `009 → 010` Seeded Upgrade & `EXPLAIN`

### 5.1 Embedded Derby (`TestUnifiedLifecycleDatabaseUpgrade`)
- Fresh Surefire XML on `s010-pr7-gate`: **`2 / 2 PASS` (`failures=0, errors=0, skipped=0`)**.
- Verified fresh `derby/ams-derby-init.sql` and real pre-010 → `derby/upgrade-unified-lifecycle-010.sql` upgrade seeded with `7,600` rows (`table_id=1`: 1,200 rows / 600 optimizing; `table_id=2`: 6,400 rows / 533 optimizing, 91.7% maintenance ratio), `NULL` vs `""` `external_process_identifier` normalization, `OFFSET 0` / `OFFSET 500` / `COUNT(*)` / `latestSuccessfulOptimizingProcess` isolation, and `SYSCS_GET_RUNTIMESTATISTICS()` confirming `INDEX SCAN RESULTSET FOR TABLE_PROCESS` with zero full table scans.

### 5.2 Live Docker MySQL 5.7 (`feat/ams-optimizing-control-plane` → `upgrade-unified-lifecycle-010.sql`)
- Fresh install (`mysql/ams-mysql-init.sql`) and real `009 → 010` upgrade on `7,600` seeded rows (`FROM_UNIXTIME` timestamps) + `ANALYZE TABLE table_process`:
  - `table_id = 1` (50% maintenance): `COUNT(*) = 600` (expected `600`), `OFFSET 500 LIMIT 20` returned `20` rows (expected `20`).
  - `table_id = 2` (91.7% maintenance, `6,400` rows):
    - Page-1 (`LIMIT 20`): `type=range`, `key=idx_table_process_id`, `Using index condition; Using where`.
    - Deep page (`LIMIT 20 OFFSET 500`): `type=range`, **`key=idx_table_action_class_process`**, `rows=535`, `filtered=100.00%` (skips all 5,867 maintenance rows).
    - `COUNT(*)`: `type=range`, **`key=idx_table_action_class_process`**, `rows=535`, `filtered=100.00%`.
    - Verified `COUNT(*) = 533` (expected `533`), `OFFSET 500 LIMIT 20` returned `20` rows (expected `20`).

### 5.3 Live Docker PostgreSQL 15 (`feat/ams-optimizing-control-plane` → `upgrade-unified-lifecycle-010.sql`)
- Fresh install (`postgres/ams-postgres-init.sql`) and real non-transactional `CONCURRENTLY` `009 → 010` upgrade on `7,600` seeded rows (`to_timestamp` `timestamptz`) + `ANALYZE table_process`:
  - `table_id = 1`: `COUNT(*) = 600`, `OFFSET 500 LIMIT 20` = `20` rows; Page-1 `Index Scan using idx_table_optimizing_history` (`0.040 ms`), `OFFSET 500` `Bitmap Index Scan on idx_table_optimizing_history` (`0.310 ms`), `COUNT(*)` (`0.073 ms`).
  - `table_id = 2` (91.7% maintenance, `6,400` rows): `COUNT(*) = 533`, `OFFSET 500 LIMIT 20` = `20` rows;
    - Page-1 (`LIMIT 20`): **`Index Scan using idx_table_optimizing_history`** — Execution Time **`0.032 ms`**.
    - Deep page (`LIMIT 20 OFFSET 500`): **`Index Scan using idx_table_optimizing_history`** — Execution Time **`0.185 ms`**.
    - `COUNT(*)`: **`Bitmap Index Scan on idx_table_optimizing_history`** — Execution Time **`0.217 ms`**.

---

## 6. Gate 5.3 (`T054`): Distribution Tarball (`apache-amoro-1.0.5-bin.tar.gz`) Full Audit

- Built distribution tarball via Maven offline reactor (`-pl amoro-common,amoro-format-lance,amoro-format-iceberg,amoro-format-mixed/amoro-mixed-hive,amoro-format-paimon,amoro-ams,amoro-optimizer/amoro-optimizer-common,amoro-optimizer/amoro-optimizer-standalone,dist -am -Pskip-dashboard-build`):
  - **Artifact**: `dist/target/apache-amoro-1.0.5-bin.tar.gz` (`1.4G`)
  - **Unpacked Root**: `amoro-1.0.5`
  - **Config Check**: `amoro-1.0.5/conf/plugins/lifecycle-plugins.yaml` **PRESENT**; `process-factories.yaml` count **`== 0`**.
  - **Full JAR Scan (`402` JARs inspected across `lib/` and `plugin/`)**:
    - Legacy `org.apache.amoro.*` deleted classes & `META-INF/services/org.apache.amoro.process.ProcessFactory`: **`0` hits across all `402` JARs**.
    - `amoro-1.0.5/lib/amoro-ams-1.0.5.jar` contains **zero** duplicate `META-INF/services/org.apache.amoro.process.ExecuteEngine` registration (retained solely in `amoro-common-1.0.5.jar` and shaded standalone plugin JARs).

### 6.2 Affected-Module Full Unit-Test Reactor (`task-1643` + PR7 Gate, JDK 17)

| Module | Suites | Tests | Failures | Errors | Skipped |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `amoro-common` | 35 | 203 | 0 | 0 | 0 |
| `amoro-format-iceberg` | 59 | 598 | 0 | 0 | 17 |
| `amoro-format-mixed/amoro-mixed-hive` | 20 | 237 | 0 | 0 | 51 |
| `amoro-format-paimon` | 125 | 1,949 | 0 | 0 | 2 |
| `amoro-format-lance` *(Gate 4d)* | 1 | 12 | 0 | 0 | 0 |
| `amoro-optimizer/amoro-optimizer-common` | 8 | 32 | 0 | 0 | 0 |
| `amoro-ams` *(PR7 `T050`+`T051`+ASM Arch)* | 3 | 9 | 0 | 0 | 0 |
| **Total** | **251** | **3,040** | **0** | **0** | **70** |

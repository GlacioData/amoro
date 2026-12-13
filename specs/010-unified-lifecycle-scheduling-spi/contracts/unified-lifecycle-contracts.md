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

# Phase 1 Contracts: 多湖 SPI、统一插件配置、三通道执行、围栏 SQL、行为等价与清零清单

**Feature**: `010-unified-lifecycle-scheduling-spi`
**Date**: 2026-12-13 (Post-Codex `/code-review-and-quality` Revision)

---

## 1. `amoro-common` 多湖 SPI 演进契约（无冗余、零非法组合）

### 1.1 `ExecutionMode`、`PinExclusionCapability` 与评估期 `ExecutionRequirement`（C-05 / C-16 / R-09）
- **包路径**: `org.apache.amoro.controlplane.spi`
- **`ExecutionMode`**: `OPTIMIZER_TASKS`, `LOCAL_AMS_MAINTENANCE`, `EXTERNAL_ASYNC_ENGINE`。
- **`PinExclusionCapability`**: `NONE`（**默认保守拒绝**）, `FINE_GRAINED_LOCAL_MAINTAINER`（仅允许具体经验证的本地 `TableMaintainer` 动作声明）。
- **`ExecutionRequirement`**（不可变判别式值对象，绑定至 `TableActionEvaluation` 必要结果，**在仲裁阶段即可确定全部资源与保护前提**）：
  ```java
  public final class ExecutionRequirement {
    public static ExecutionRequirement optimizerTasks(CapabilityTag requiredCapability);
    public static ExecutionRequirement localMaintenance(
        int concurrencyLimit, PinExclusionCapability pinCapability);
    public static ExecutionRequirement externalAsyncEngine(
        String engineName, PinExclusionCapability pinCapability);

    public ExecutionMode getMode();
    public CapabilityTag getRequiredCapability();      // non-null iff OPTIMIZER_TASKS
    public String getEngineName();                     // non-null iff EXTERNAL_ASYNC_ENGINE
    public int getConcurrencyLimit();                  // >= 0, LOCAL_AMS_MAINTENANCE
    public PinExclusionCapability getPinCapability();  // never null; default NONE
  }
  ```
  - **规划传递与一致性契约（F03）**：`ActionPlanContext` 携带本次已准入的 `@Nullable ExecutionRequirement`（`TableActionEvaluation.confirmDemand()` 同步透传原 `ExecutionRequirement`，保留旧 `necessary(...)` 兼容重载以防中间 PR 断编译）；`FormatLifecyclePlugin.plan(ActionPlanContext)` 必须遵守本次准入对应的 `ExecutionRequirement`；若表状态漂移导致所需通道、引擎、能力或 Pin 能力发生变化，必须复用既有 `TableActionPlan.replanRequired(...)` 释放当前预留、Lane 与 Pin 并重回仲裁。

### 1.2 `LocalMaintenanceSpec` 与受限本地执行上下文（R-02 / R-09 / C-16）
```java
public enum StandardMaintenanceOp {
  EXPIRE_SNAPSHOTS,
  CLEAN_ORPHAN_FILES,
  CLEAN_DANGLING_DELETE_FILES,
  EXPIRE_DATA,
  AUTO_CREATE_TAGS
}

public enum CleanupTimestampField {
  NONE,
  LAST_SNAPSHOTS_EXPIRING_TIME,
  LAST_ORPHAN_FILES_CLEAN_TIME,
  LAST_DANGLING_DELETE_FILES_CLEAN_TIME,
  LAST_DATA_EXPIRING_TIME
}

@FunctionalInterface
public interface LocalActionTask {
  /** Lightweight non-TableMaintainer local work (e.g., Hive sync, Paimon meta sync, static watermark). */
  Map<String, String> execute(LocalActionExecutionContext context) throws Exception;
}

public interface LocalActionExecutionContext {
  ServerTableIdentifier getTableIdentifier();
  TableConfiguration getTableConfiguration();
  Map<String, String> getTableConfig();
  AmoroTable<?> loadTable();
  TableMaintainerContext getMaintainerContext();
  long getProcessId();
  long getExpectedShardEpoch();
  /** Context-bound fenced metadata sync (validates snapshot.tableId == getTableIdentifier().getId()). */
  void syncExternalTableMetadata(ExternalTableMetadataSnapshot snapshot);
  /** Context-bound fenced format state write (e.g., PaimonTableCreationTime.KEY; propagates epoch conflict). */
  <T> void updateFormatStateFenced(StateKey<T> stateKey, Function<T, T> updater);
  boolean isCancelled();
}
```
- **`LocalMaintenanceSpec`**（纯净执行载荷，不再重复声明 Pin 能力、并发限额或 `processType`——动作名统一取自 `ActionDescriptor.getActionName()`）：
  - `StandardMaintenanceOp getStandardOp()` XOR `LocalActionTask getCustomTask()`
  - `CleanupTimestampField getTimestampField()`（完成后由 AMS 在**单次 `FencedTableTransaction`** 内原子更新 `TableCleanupState`）
  - `@Nullable Long getTimestampOverrideMillis()`（可选：冻结触发时刻用于 `clean-orphans` 水位）
  - `Map<String, String> getProcessParameters()`
- **`TableActionPlan`** 新增静态工厂：
  ```java
  public static TableActionPlan localMaintenance(
      ActionDescriptor descriptor,
      TableVersionStamp pinnedVersion,
      long plannedProcessId,
      LocalMaintenanceSpec localSpec)
  ```
- **`TableMaintainerContext` 完整 Pin 视图补齐（C-16）**：
  - 新增 `default List<VersionPin> getActiveVersionPins()` 与 `default List<VersionPin> getActiveVersionPins(String versionDomain)`（保留既有 `getPinnedVersionIds` 兼容），完整保留 `retentionOrderMillis`（含未知时间戳对应的保守 `0` 下界）；`IcebergTableMaintainer` / `MixedTableMaintainer` 直接消费完整 `VersionPin` 列表传入 `VersionPinRetentionGuard`。

### 1.3 `FormatLifecyclePlugin` 与 `TableRuntimeFactory` 契约演进
- **`FormatLifecyclePlugin`**（`org.apache.amoro.controlplane.spi.FormatLifecyclePlugin`）：
  - `S010-PR1` 新增向后兼容默认方法：
    - `default void validateProperties(Map<String, String> properties) {}`（无副作用预校验契约，供 `FormatLifecyclePluginManager` 在调用任何插件 `open()` 前执行全量格式专属 YAML 校验，避免 AMS 硬编码格式规则，F20）
    - `default boolean isOptimizingEnabled(TableFormat format)`（默认 `supportedActionClasses(format).stream().anyMatch(TableActionClass::isOptimizingLane)`）
    - `default List<StateKey<?>> requiredStates(TableFormat format)`（默认空列表，**仅用于真正新增的插件私有持久化状态**，严禁重复声明 `PaimonRuntimeSupport` 已声明的 `PaimonTableCreationTime.KEY`，R-08）
    - `default Optional<Duration> initialDelay(TableFormat format, String actionName)`（默认 `Optional.empty()`：**区分未配置 `START_DELAY + interval` 与显式 `0s` `START_DELAY + 0s`**，对齐 `ActionCoordinatorScheduler.java:84–89`，R-04！）
    - `default Optional<Duration> scheduleInterval(TableFormat format, TableRuntime runtime, String actionName)`（提供周期动作真实 `nextDueAtMs` 计算基线，驱动 C-08 防饥饿）
  - `S010-PR5` 彻底移除 `bindProcessFactory(ProcessFactory)`。
- **`TableRuntimeFactory`**（`org.apache.amoro.table.TableRuntimeFactory`）：
  - 避免 `initialize(List<ProcessFactory>)` 与 `initialize(List<FormatLifecyclePlugin>)` Java 泛型擦除冲突（C-20）：在 `S010-PR4` 新增 **`default void initializeLifecyclePlugins(List<FormatLifecyclePlugin> plugins) {}`** 并同 PR 迁移全部生产与测试调用方；在 `S010-PR5` 删除 `supportedCoordinators()` 与 `initialize(List<ProcessFactory>)`。

### 1.4 `ExecuteEngine` 类型化恢复探针与 `ExternalTableMetadataSyncer` 围栏契约（C-10 / R-02）
- **`ExecuteEngine`**（`org.apache.amoro.process.ExecuteEngine`）：
  ```java
  public enum SubmitRecoveryCapability {
    NONE,
    IDEMPOTENT_SUBMIT,
    LOOKUP,
    IDEMPOTENT_SUBMIT_AND_LOOKUP
  }

  public final class SubmitProbeResult {
    public enum Outcome { FOUND, DEFINITELY_NOT_SUBMITTED, UNKNOWN }
    public static SubmitProbeResult found(String externalProcessId);
    public static SubmitProbeResult definitelyNotSubmitted();
    public static SubmitProbeResult unknown();
    // getters
  }
  ```
  - 新增默认方法：
    - `default SubmitRecoveryCapability submitRecoveryCapability() { return SubmitRecoveryCapability.NONE; }`
    - `default String submitTableProcess(TableProcess tableProcess, @Nullable String submitIntentKey)` -> 委托 `submitTableProcess(tableProcess)`
    - `default SubmitProbeResult probeSubmitIntent(String submitIntentKey) { return SubmitProbeResult.unknown(); }`
  - 新增 **`RemoteSubmitRejectedBeforeDispatchException extends RuntimeException`**：仅在请求确定尚未发出前校验/构造失败时抛出。`HttpRemoteSparkStandAloneSubmit` 在传输前执行完整参数与 SQL 合法性验证（R-03），其 `submitRecoveryCapability()` 返回 `NONE`。
- **`ExternalTableMetadataSyncer`**（精确路径：**`amoro-common/src/main/java/org/apache/amoro/maintainer/ExternalTableMetadataSyncer.java`**，修正 R-02 / F06）：
  - 新增带可信目标表 ID 的默认方法：
    ```java
    default void syncFenced(
        long expectedTableId, long expectedShardEpoch, ExternalTableMetadataSnapshot snapshot) {
      throw new UnsupportedOperationException("Fenced metadata sync is required");
    }
    ```
  - 绝不降级调用无围栏 `sync()`！`ExternalTableMetadataSyncerImpl` 强校验 `snapshot.getTableIdentifier().getId() == expectedTableId`（由 AMS 受限上下文绑定真实 `tableId` 传入，绝不仅信任 snapshot 自身字段），在同一 `NestedSqlSession` 内执行 `lockTableRuntimeAtEpoch(expectedTableId, expectedShardEpoch)` → `updateTableMeta` / `insertTableMeta`；`ServiceLoader` 缺失或发现重复 provider 时显式抛异常（R-02 / F06）。

---

## 2. 统一插件配置契约（`lifecycle-plugins.yaml`）与动作等价行为矩阵

### 2.1 `FormatLifecyclePluginManager` 事务化启动与 HA 生命周期（R-07）
- **唯一配置文件**：`dist/src/main/amoro-bin/conf/plugins/lifecycle-plugins.yaml`（顶层键 `lifecycle-plugins:`）。
- **废弃旧文件检测**：检测 `process-factories.yaml`——与新配置共存打 `WARN` 并忽略旧文件；仅存在旧文件而缺新配置立即启动快败并给迁移指引；生产配置缺失或顶层键拼写错误严禁静默加载空插件集。
- **7 步事务化启动顺序（任一步失败立即逆序关闭已打开插件，绝不发布半初始化注册表）**：
  1. `discover`（SPI `ServiceLoader<FormatLifecyclePlugin>` + 外置插件目录；禁用插件不得在构造器产生运行时副作用）
  2. `parse & validate all YAML`（拒重复名、拒未知插件、拒未知属性键、拒非法布尔值，并按配置键精确校验数值与时长边界：**`initial-delay >= 0`**（显式 `"0s"` 合法！）、**`interval > 0`**、**`trigger-parallelism > 0`**、**`static-table-threshold > 0`**，B-07）
  3. `validate format ownership`（拒两个及以上已启用插件声明重叠 `TableFormat`）
  4. `open(properties)`（仅对启用插件，按 `priority` 升序）
  5. `initializeServerRuntime(serviceConfig)`（仅对启用插件，取代 `AmoroServiceContainer.java:806–810` 无条件扫描）
  6. `availableExecuteEngines(executeEngines)`（仅对启用插件）
  7. `publish immutable registry`；停机或 HA 失主/重选主时按**安装逆序**对称 `close()` 全部插件与 `ExecuteEngineManager`。

### 2.2 标准配置模板（含 Lance 真实键名对齐 R-10）
```yaml
lifecycle-plugins:
  - name: iceberg
    enabled: true
    priority: 100
    properties:
      optimizing.enabled: "true"
      # Optional per-format overrides (strictly validated; unknown keys fail fast):
      # iceberg.optimizing.enabled: "true"
      # mixed-iceberg.optimizing.enabled: "true"
      # mixed-hive.optimizing.enabled: "true"
      expire-snapshots.enabled: "true"
      expire-snapshots.interval: "1h"
      clean-orphan-files.enabled: "true"
      clean-orphan-files.interval: "1d"
      clean-dangling-delete-files.enabled: "true"
      clean-dangling-delete-files.interval: "1d"
      expire-data.enabled: "true"
      expire-data.interval: "1d"
      auto-create-tags.enabled: "true"
      auto-create-tags.interval: "1min"
      sync-hive-tables.enabled: "false"
      sync-hive-tables.interval: "10min"

  - name: paimon
    enabled: true
    priority: 100
    properties:
      optimizing.enabled: "true"
      sync-table-meta.enabled: "true"
      sync-table-meta.initial-delay: "0s"
      sync-table-meta.interval: "48h"
      sync-table-meta.trigger-parallelism: "2"
      expire-snapshots.enabled: "true"
      expire-snapshots.interval: "24h"
      expire-snapshots.engine: "sl-spark-http"
      clean-orphans.enabled: "true"
      clean-orphans.interval: "48h"
      clean-orphans.static-table-threshold: "6d"
      clean-orphans.engine: "sl-spark-http"
      spark-version: "354"

  # Optional Lance contract plugin (enable only when amoro-format-lance JAR is installed on classpath;
  # kept commented out in default dist YAML so strict unknown-plugin validation passes cleanly, B-07):
  # - name: lance
  #   enabled: false
  #   priority: 100
  #   properties:
  #     optimizing.enabled: "true"
  #     prune-versions.enabled: "false"
  #     reclaim-storage.enabled: "false"
```

### 2.3 Iceberg 6 项 + Paimon 3 项逐动作行为等价契约（R-03 / R-04 / R-05）

| 格式与动作 | 通道与 Pin 能力 | 精确判定顺序与触发条件 | 水位、副作用与特殊边界 |
| :--- | :--- | :--- | :--- |
| **Iceberg/Mixed `expire-snapshots`** | `LOCAL_AMS_MAINTENANCE` / `FINE_GRAINED_LOCAL_MAINTAINER` | 插件开关 → `tableConfig.isExpireSnapshotEnabled()` → `now - lastSnapshotsExpiringTime >= interval` | 调用 `IcebergTableMaintainer`/`MixedTableMaintainer.expireSnapshots()`（传完整 `VersionPin` 视图）；单围栏事务写 `lastSnapshotsExpiringTime` |
| **Iceberg/Mixed `clean-orphan-files`** | `LOCAL_AMS_MAINTENANCE` / `FINE_GRAINED_LOCAL_MAINTAINER` | 插件开关 → `tableConfig.isCleanOrphanEnabled()` → `now - lastOrphanFilesCleanTime >= interval` | 同上，保护 Hive 路径与活跃 Pin；单围栏事务写 `lastOrphanFilesCleanTime` |
| **Iceberg `clean-dangling-delete-files`** | `LOCAL_AMS_MAINTENANCE` / `NONE` | **仅 `ICEBERG` 适用**（Mixed 在 `evaluate()` 明确跳过，R-05）；插件开关 → `isDeleteDanglingDeleteFilesEnabled()` → interval | 单围栏事务写 `lastDanglingDeleteFilesCleanTime` |
| **Iceberg/Mixed `expire-data`** | `LOCAL_AMS_MAINTENANCE` / `NONE` | 插件开关 → `getExpiringDataConfig().isEnabled()` → interval | 单围栏事务写 `lastDataExpiringTime` |
| **Iceberg `auto-create-tags`** | `LOCAL_AMS_MAINTENANCE` / `NONE` | **仅 `ICEBERG` 适用**（Mixed 在 `evaluate()` 跳过，不触碰 `MixedTableMaintainer` 的 `UnsupportedOperationException`）；插件开关 → `getTagConfiguration().isAutoCreateTag()` → interval | `TableMaintainer.autoCreateTags()` 为 `void`，由执行器包装为空 Map；周期记入 `ActionScheduleState.lastSuccessAtMs` |
| **Mixed-Hive `sync-hive-tables`** | `LOCAL_AMS_MAINTENANCE` (`LocalActionTask`) / `NONE` | **仅 `MIXED_HIVE` 适用**；插件开关 → interval；**若显式启用但 `MixedHiveExtension` 缺失须显式报错**（禁用静默 `ifPresent`） | 调用 `MixedHiveExtension.syncHiveMetadataIdempotently`（HMS 幂等同步；AMS DB 围栏仅保护过程状态，不承诺锁 HMS） |
| **Paimon `sync-table-meta`** | `LOCAL_AMS_MAINTENANCE` (`LocalActionTask`) / `NONE` | **不依赖优化资格**；插件开关 → 启动延迟 `START_DELAY(10s) + (initialDelay == empty ? interval : initialDelay)` → interval → 触发/执行并发限流 `trigger-parallelism` | 顺序执行：best-effort `syncCreationTime`（`updateFormatStateFenced`，**epoch 冲突必须传播不吞掉**）→ 刷新 snapshot → `syncExternalTableMetadata`（围栏写 `table_metadata`） |
| **Paimon `expire-snapshots`** | `EXTERNAL_ASYNC_ENGINE` / `NONE` | `PaimonOptimizingEligibility`（`write-only && self-optimizing.enabled`）→ `effectiveInterval`（`snapshot.time-retained > 1h` 时覆盖，否则用配置 `interval`）→ `now - lastSnapshotsExpiringTime >= effectiveInterval` → `snapshotCount > max(10, snapshot.num-retained.max)` | **规划发布时严格校验并转义 SQL/options，冻结 `hql` 与 `older_than`**（重试不重算！）；成功时与过程终态同围栏事务写 `lastSnapshotsExpiringTime` |
| **Paimon `clean-orphans`** | `EXTERNAL_ASYNC_ENGINE` 或 静态表 `LOCAL_AMS_MAINTENANCE` / `NONE` | `PaimonOptimizingEligibility` → interval → 读 `lastCommitTime`（不可读抛异常退避）→ 若 `now - lastCommitTime >= staticTableThreshold`：**返回 `LOCAL_AMS_MAINTENANCE` 静态表水位推进任务**（冻结判定时刻写 `lastOrphanFilesCleanTime`）→ 否则若 `lastCommitTime <= lastExecuteTime` 跳过 → 否则返回 `EXTERNAL_ASYNC_ENGINE` | **规划发布时转义 db/table 并冻结 `clean-orphans-trigger-time` 与完成水位指令于不可变 `table_process.process_parameters`**（`009` 遗留记录只读兼容回退读取 `summary`）；远程成功时（含重启/禁用插件）在同围栏事务内用冻结触发时刻回写 `lastOrphanFilesCleanTime`（F17） |

### 2.4 新增 AMS 服务配置项（`AmoroManagementConf`）
| ConfigOption Key | 类型 | 默认值 | 说明 |
| :--- | :---: | :---: | :--- |
| `lifecycle.local-maintenance.thread-count` | `Integer` | `10` | `BoundedAsyncStagePools` 本地维护有界工作线程数 |
| `lifecycle.local-maintenance.queue-capacity` | `Integer` | `256` | 本地维护有界队列容量（配合资源预留，严禁无界） |
| `lifecycle.local-maintenance.eval-thread-count` | `Integer` | `4` | 独立维护评估池线程数（隔离存储型维护评估与优化规划池，C-23） |
| `lifecycle.local-maintenance.drain-timeout` | `Duration` | `30s` | 主动两阶段迁移/停机前本地维护排空等待上限 |
| `lifecycle.local-maintenance.takeover-safety-window` | `Duration` | `30s` | 异常失权时叠加在 `ha.lease-ttl` 之上的接管安全窗口 |
| `lifecycle.maintenance-starvation-threshold` | `Duration` | `30m` | 单表周期维护防饥饿提升阈值（基于真实 `nextDueAtMs`） |
| `lifecycle.remote-maintenance.max-retry-count` | `Integer` | `3` | 远程异步维护有界失败重试上限 |
| `lifecycle.remote-maintenance.retry-delay` | `Duration` | `30s` | 远程异步维护重试退避间隔 |

---

## 3. 持久化、锁序与状态键所有权契约（C-04 / C-09 / C-11 / R-08 / R-11）

### 3.1 `TableProcessMapper` 与 `DefaultTableProcessStore` 契约
1. **统一优化过滤谓词**（Java `ProcessChannelResolver` 与三库 SQL 100% 同口径，兼容 Derby 10.14 无 `REPLACE()`，B-08）：
   ```sql
   AND (action_class IN ('REWRITE_DATA', 'BUILD_INDEX')
        OR (action_class IS NULL
            AND UPPER(process_type) IN (
                'MINOR', 'MAJOR', 'FULL', 'REWRITE',
                'REWRITE_DATA', 'REWRITE-DATA',
                'BUILD_INDEX', 'BUILD-INDEX')))
   ```
   - 仅修改 `AmsOptimizingHistory` 调用 `listOptimizingProcessMeta*`（**零修改冻结 P2 类 `MixedAndIcebergTableDescriptor`**，C-18）。
2. **`selectNonTerminalProcesses(Collection<Long> tableIds, long afterTableId, long afterProcessId, int limit)`**：覆盖全部 5 个非终态 `status IN ('PENDING', 'SUBMITTED', 'RUNNING', 'CANCELING', 'UNKNOWN')`，按 `(table_id ASC, process_id ASC)` 游标分页排序（支持单表海量遗留 PID 跨页续读，F13）；同步为 `latestSuccessfulOptimizingProcess` 补齐统一优化分类谓词（F18）。
3. **`selectExpiredTerminalIds` / `deleteExpiredTerminalProcesses`（C-11 ④）**：
   `(status IN ('SUCCESS', 'CLOSED', 'CANCELED', 'KILLED') OR (status = 'FAILED' AND (process_stage = 'failed_terminal' OR retry_number >= #{maxRetryTime})))`。
4. **`DefaultTableProcessStore.validTransition()`、`ProcessEvent` 与重试取消守卫（C-09 / B-05 / F10 / F16）**：
   - 允许 `CANCEL_REQUESTED` 目标为 `CANCELING` 或 `CANCELED`；
   - `CANCELING` 态放行远端终态事件（`SUCCESS`/`FAILED`/`KILLED`/`CANCELED`），解除 `highestPriority` 与 `terminalRequested` 锁存对 `CANCELING -> terminal` 的阻拦，同步 `applyMetaLocked()` 的 `processStage`、`isTerminal()` 对 `failed_terminal` 的判定以及重试清空外部 ID 为 `NULL`（非空串）；
   - 区分**创建下一次尝试** `canCreateNextAttempt = !cancelRequested && actionEnabled && !tableDropping && retryNumber < maxRetryCount` 与**派发已创建的 `PREPARED` 尝试** `canDispatchPreparedAttempt = !cancelRequested && actionEnabled && !tableDropping && retryNumber <= maxRetryCount`（仅当 `currentExternalId != null` 时归档 `qid`）。

### 3.2 三类互斥锁序与状态键所有权表（C-04 / R-08）
- **锁序铁律**：
  1. 独立 runtime 公开更新：`JVM tableLock` → `TableRuntimeMapper.lockTableRuntimeAtEpoch` → `setStateValueIfVersion` CAS；
  2. 控制面原子事务（`FencedTableTransaction`）：可选 `lockTableIdentifier` → `lockRuntimeRow` + `selectShardEpoch`（冲突抛 `RuntimeStateConflictException`）→ `table_process` / `DefaultTableRuntime.writeManagedState(...)` CAS / `OptimizingProcessMapper`（7 条既有围栏 SQL）→ `afterCommitProjection()`；**严禁在持行锁期间重入 `JVM tableLock` 或反向查询 `bucket_shard_epoch`**；
  3. 分片迁移（`EpochShardCoordinator`）：`bucket_shard_epoch` CAS → 按 `table_id` 升序推进 `table_runtime.shard_epoch`。
- **状态键单一所有权表（R-08）**：

| 状态类别 | 唯一声明方 | 备注 |
| :--- | :--- | :--- |
| `optimizing_state` / `process_id` / `cleanup_state` / `optimizing_commit_guard` | `DefaultTableRuntime` | 公共运行态 |
| `paimon_table_creation_time` 等格式固有键 | `TableRuntimeSupport`（`PaimonRuntimeSupport`） | 禁用插件不丢失识别能力，插件不得重复声明 |
| 健康统计状态键 | `TableHealthSupport` | 既有保持不变 |
| `table_lifecycle` / `version_pins` / `commit_receipt` / `action_lanes` | `DefaultTableRuntimeStore.PROTECTED_STATE_KEYS` | 控制面受保护键 |
| 未来新增插件私有持久化键 | `FormatLifecyclePlugin.requiredStates(TableFormat)` | 仅限真正新增私有键 |

---

## 4. 对外最薄兼容、指标与统一取消路由契约（C-18 / R-01 / FR-008 / FR-011）

- **Thrift `OptimizingService`**：0 IDL 改动；`cancelProcess(long processId)` 内部路由至 `UnifiedProcessCancelService`。
- **Dashboard REST 路由（`DashboardServer.java:316–321`，零修改 `TableController`！）**：
  - `POST /tables/catalogs/{catalog}/dbs/{db}/tables/{table}/optimizing-processes/{processId}/cancel` 与新增 `POST /tables/catalogs/{catalog}/dbs/{db}/tables/{table}/processes/{processId}/cancel` **共同绑定至 `ProcessController`**；
  - `ProcessController` 解析 `{catalog}/{db}/{table}` 取得真实 `ServerTableIdentifier`，委托 `UnifiedProcessCancelService.cancel(tableId, processId)`：**先校验 `processId` 归属 `tableId`（覆盖有行记录、尚无过程行的 `PLANNING` 及遗留多 PID），拒绝跨表越权后**才按幂等 / 非本地分片显式报错 / 三通道安全中止处理。
- **Prometheus 指标**：
  - `ams_self_optimizing_tables`（tags: `catalog, format, enabled`）：改由 `FormatLifecyclePluginManager` 严格按五条件联合判定（**不引入在线核心或 group 判定**）；
  - 新增增量告警与观测指标：`ams_lifecycle_remote_unknown_processes`、`ams_lifecycle_local_handoff_wait_tables`、`ams_lifecycle_local_maintenance_queue_depth`、`ams_lifecycle_local_maintenance_rejected_total`、`ams_lifecycle_maintenance_starvation_promotions_total`。

---

## 5. 零历史内部包袱五类清零清单（C-21 / R-06 / FR-005–007）

### 5.1 前置抽取（`S010-PR4` 完成）
1. `ProcessService.ExecuteEngineManager` → 独立顶层类 `org.apache.amoro.server.process.ExecuteEngineManager`
2. `ActionCoordinatorScheduler.PROCESS_MAX_RETRY_NUMBER` → `AmoroManagementConf.LIFECYCLE_REMOTE_MAINTENANCE_MAX_RETRY_COUNT` 与公共常量
3. `ProcessService.java:414–449` 远程失败重试与 `buildRetrySummary` `qids` 归档 → `AsyncExternalActionTracker`

### 5.2 必须删除的定义与旧壳（`S010-PR5`）
- `amoro-common`：`SupportsProcessPlugins.java`、`ProcessFactory.java`、`ActionCoordinator.java`、`ProcessTriggerStrategy.java`、`LegacyProcessFactoryBridge.java`
- `amoro-ams`：`ProcessService.java`、`ActionCoordinatorScheduler.java`、`TableProcessFactoryManager.java`、`ProcessFactoryRouter.java`、`TableProcessExecutor.java`、`DefaultActionCoordinator.java`、`SupportProcessManagement.java`
- `amoro-format-iceberg`：`IcebergProcessFactory.java`、`AbstractIcebergMaintenanceProcess.java`、`SnapshotsExpiringProcess.java`、`OrphanFilesCleaningProcess.java`、`DanglingDeleteFilesCleaningProcess.java`、`DataExpiringProcess.java`、`TagsAutoCreatingProcess.java`、`IcebergFormatLifecyclePlugin.UnboundIcebergProcessFactory`
- `amoro-format-mixed/amoro-mixed-hive`：`HiveCommitSyncProcess.java`
- `amoro-format-paimon`：`PaimonProcessFactory.java`、`PaimonMaintainProcessFactory.java`、`PaimonTableMetaSyncProcess.java`（逻辑原生合入 `PaimonFormatLifecyclePlugin` 的围栏 `LocalActionTask`）

### 5.3 必须同步清理的生产调用方（对应 PR 内同步完成，不留断编译）
- `TableRuntime.java`（移除 `ProcessFactory` import；`getProcessStates()` 改为控制面只读视图）、`AbstractTableRuntime.java`（移除 `SupportProcessManagement` 实现及旧写容器，修复 `L85–86` 空指针）
- `TableRuntimeFactory.java` & `DefaultTableRuntimeFactory.java`（`PR4` 切 `initializeLifecyclePlugins`，`PR5` 删旧签名）
- `FormatLifecyclePlugin.java`（`PR5` 删 `bindProcessFactory`）
- `OptimizingRecoveryCoordinator.java`（`L25,420–427` 移除 `LegacyProcessFactoryBridge` 分支）、`OptimizingControlPlaneRuntime.java`（`L130–149` 移除 `ServiceLoader<ProcessFactory>` 兜底）
- `DefaultTableProcessStore.java`（`L76`）& `ProcessDataExpiringExecutor.java`（`L95–97`）
- `MixedHiveExtension.java`（`L93–103`）、`MixedHiveExtensionLoader.java`（复用既有 `L59–65` `require()` 供显式启用时使用，`PR5` 移除 `L86–94` `triggerHiveCommitSync`/`recoverHiveCommitSync` 并保留 `L100` 幂等同步入口）、`MixedHiveExtensionImpl.java`（`L200–224` 移除 `HiveCommitSyncProcess` 创建/恢复）
- Javadoc 与旧流程名残留清理：`AmoroPlugin.java:22`、`TableOptimizingCommitter.java:24`、`TableOptimizingPlanner.java:25–26`、`PaimonTableCommit.java:113`、`IcebergTableMaintainer.java:1270`

### 5.4 必须清除的 SPI 与已跟踪配置资源
- **`S010-PR1` 首步清理**：
  - `amoro-ams/src/main/resources/META-INF/services/org.apache.amoro.process.ExecuteEngine`（去重，仅保留 `amoro-common` 注册）
  - 工作区未跟踪损坏文件（在主工作区直接清理并独立验证）：`amoro-format-paimon/src/main/resources/META-INF/services/org.apache.amoro.maintainer.TableMaintainerProvider`、`amoro-format-paimon/src/main/resources/META-INF/services/org.apache.amoro.table.format.TableFormatPlugin`
- **`S010-PR4` 清理（消除 PR4 中间发行包双 YAML 并存窗口，F25-C）**：
  - `dist/src/main/amoro-bin/conf/plugins/process-factories.yaml`（与新增 `lifecycle-plugins.yaml` 同步替换）
- **`S010-PR5` 清理**：
  - `amoro-format-iceberg/src/main/resources/META-INF/services/org.apache.amoro.process.ProcessFactory`
  - `amoro-format-paimon/src/main/resources/META-INF/services/org.apache.amoro.process.ProcessFactory`
  - **`prev-conf/plugins/process-factories.yaml`**（仓库已跟踪的第二份旧配置，C-21！）
  - 文档旧配置指引同步更新：`docs/admin-guides/deployment.md`、`docs/formats/paimon.md`、`docs/user-guides/metrics.md`、`docs/user-guides/using-tables.md`
  - *保留合法 SPI*：`amoro-format-paimon` 中的 `FormatLifecyclePlugin`、`TaskRecoveryCodecProvider`、`FormatCatalogFactory`、`FormatTableDescriptor` 全部完整保留（R-06）。

---

## 6. 冻结 P2 白名单零改动与默认拒绝 ASM 守门契约（FR-012 / C-18）

- **冻结 P2 类范围守恒**：本轮 `git diff` 对 `CANONICAL_20_P2_CLASSES`（20 顶层类）与 `CANONICAL_P2_INNER_CLASSES`（2 嵌套类）全部源文件改动行数严格为 **`0`**（包括 `MixedAndIcebergTableDescriptor`、`ServerTableDescriptor`、`TableController`）；
- **ASM 字节码守门**：`ControlPlaneFormatDecouplingArchitectureTest`（顶层 SHA-256 `1b2777c0a711b96edbff112bfb92cc70752f4ce6e9025a6c88956cb80b41e287`，嵌套 SHA-256 `853796174234cc6f9d0a290b91e02108ae7817331fdde73835ed6bfe0108d014`）持续 100% 通过、0 违例。

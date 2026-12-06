<!--
 - Licensed to the Apache Software Foundation (ASF) under one
 - or more contributor license agreements.  See the NOTICE file distributed with
 - this work for additional information regarding copyright ownership.
 - The ASF licenses this file to You under the Apache License, Version 2.0
 - (the "License"); you may not use this file except in compliance with
 - the License.  You may obtain a copy of the License at
 -
 -   http://www.apache.org/licenses/LICENSE-2.0
 -
 - Unless required by applicable law or agreed to in writing, software
 - distributed under the License is distributed on an "AS IS" BASIS,
 - WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 - See the License for the specific language governing permissions and
 - limitations under the License.
 -->

# Apache Amoro AMS 声明式调度控制面重构：改进全景对比、第一性原理释义与性能实证报告

> **分支**：`feat/ams-scheduling-control-plane`（基于 `refs/heads/dev@b2871f13d`）
> **代码范围**：12 笔分步提交（含 `PR-01 ~ PR-07` 与跨 PR 集成修复），共变更 171 个文件（`+34,954 / -1,050` 行）
> **验证环境**：macOS aarch64、Oracle JDK `11.0.28`（目标字节码严格 Java 8 / class major version `52`）、Apache Maven `3.9.11`（离线模式）、Apache Derby 嵌入式库 + Leslie Lamport 官方 `tlc2.TLC` v2026.12
> **红线守卫**：`DR-001`（零触碰既有 Iceberg / Mixed / Paimon Compaction、Rewrite、DV、CommitGuard 算法内核）、`TableFormat.java` 零差异、`*.thrift` IDL 零改动、11 个 Maven 模块 Checkstyle `0` 违规

---

## 一、核心架构跃迁总览：改了什么 vs 为什么这样做

从第一性原理出发，旧 `dev` 分支调度体系的本质病根不是“某段代码写慢了”，而是**命令式多轨拼凑架构在 10 万表与多格式湖仓场景下的结构性失稳**：6+ 套彼此无感知的定时线程池、12 套靠隐式布尔字段维持的状态机、表级全量扫描式派发、`Thread.sleep` 阻塞线程、热路径同步写库、以及以 Iceberg 私有假设硬编码的提交流程。

本次重构以**声明式单飞控制面（Declarative Single-Flight Control Plane）**为核心，将调度器从“多线程加锁互搏”重构为“状态代数 + 乐观并发 CAS + 无锁单飞邮箱 + 分区索引堆”的工业级控制面：

| 改进维度 | 旧 `dev` 架构（Before） | 新控制面架构（After） | 为什么这样做（第一性原理） |
| :--- | :--- | :--- | :--- |
| **1. 状态机拓扑** | 4 套显式状态机 + **12 套隐式状态机**（`detached`/`hasCommitted`/`pendingRecovery`/`leadershipRevoked` 等分散布尔旗标），Track 1（通用维护）与 Track 2（自优化）互盲 | 单一权威 **7 态声明式控制循环**（`IDLE → EVALUATING → PLANNING → EXECUTING → COMMITTING → RECONCILING_COMMIT → DRAINING`）+ `ActionLaneStore` 统一活跃动作槽 | 隐式布尔旗标的组合空间呈 $2^N$ 爆炸，人工审查无法穷举竞态（TLC 直接扫出 15 个可复现漏洞）；收敛到有限显式状态 + 纯确定性 `Transition` 后，才具备可数学证明的 Safety 与 Temporal Liveness |
| **2. 调度与并发模型** | 6+ 套独立 `ScheduledThreadPoolExecutor` + 8 级嵌套锁（`L1–L8`），存在 `DefaultTableRuntime.dispose()` `L2→L1` ABBA 死锁与单表并发重入 | 全局统一 **`SingleFlightMailBoxScheduler`**：每表原子位掩码（`IDLE/QUEUED/RUNNING/DIRTY_WAKEUP/DETACHED`）+ 侵入式索引最小堆；`DefaultTableRuntime.dispose()` 在锁外关闭过程 | 多套线程池各自维护副本必然导致锁序倒挂、事件丢唤醒与重复扫描；单飞邮箱从结构上保证**同一张表同一时刻至多 1 个工作线程执行调和**，用 `DIRTY_WAKEUP` 位以 $O(1)$ 无锁方式吸收唤醒风暴，彻底消除表级竞争锁 |
| **3. 10 万表常驻内存** | 每张表常驻重型 `TableRuntime` + 独立 `HashMap` 配置拷贝 + `ScheduledFuture` 节点 + 缓存分析对象，十万表易引发 GC 抖动与 OOM | **`TableControlEnvelope`** 极简标量信封（全原始字段 + 1B `formatCode` + 侵入式 `heapIndex`）+ **`ConfigProfilePool`** 不可变配置享元池（模板去重）+ 字符串组名驻留 | 10 万表场景中 95%+ 都是空闲冷表；如果每张表复制一份 `TableConfiguration` Map 和定时器包装节点，仅空闲态就会吞噬数 GB 堆内存。标量信封 + 享元池将常驻内存压到 **271.65 B/表（10 万表仅 27.16 MB）** |
| **4. 任务派发复杂度与吞吐** | `OptimizingQueue.pollTask()` 线性扫描队列 + 持锁 `tryLock(3s)` 阻塞；且先内存 `taskQueue.poll()` 再落库 `task.schedule()`（DB 失败即丢任务 `TLA-04`） | **`ReadyProcessRing`**：按 `(groupName, CapabilityTag)` 分区，仅索引当前有 `PLANNED` 任务的活跃过程（$K_{\text{ready}}$，99k 空闲表占 **0** 槽），$O(\log K_{\text{ready}})$ 虚拟完成时间最小堆 + **先 DB CAS（`scheduleTaskIfPlanned`）后 `afterCommit` 出队** | 派发复杂度应仅与“真有任务要跑的活跃表数 $K_{\text{ready}}$”相关，绝不能随 10 万张空闲表线性退化；先 DB CAS 后内存出队确保数据库故障时任务原样保留在环内，实现零孤儿任务 |
| **5. 数据库 I/O 与锁优化** | ① `table_runtime` 无 `bucket_id` 索引（全表扫）；② 每次状态写无版本覆盖且预读 `SELECT`；③ 每次 `touch()` RPC 同步 `UPDATE` DB；④ 取消过程逐任务 $N$ 条 SQL；⑤ 冷表周期巡检仍刷库 | ① 三库新增 `idx_bucket_id` / `idx_table_status` + 游标分页加载；② `VersionPinStore`/`CommitReceiptStore`/`ActionLaneStore` 写穿版本缓存（稳态读 **0 DB 会话**）；③ `touch()` 内存合并 + 周期单事务批量刷库；④ `cancelUnfinishedTasks` 单 SQL 批量取消；⑤ 冷表版本未变 **0 DB 写入** | 数据库连接池与行锁是 AMS 控制面的第一瓶颈。将读热路径收敛到提交后同步的写穿缓存、将高频心跳合并批写、将冷表巡检做成纯内存短路、将 $O(M)$ 任务取消折叠为 1 条 SQL，才能在单关系库上撑起 10 万表级控制面 |
| **6. 事务边界与内存一致性** | `NestedSqlSession` 内层 `commit()` 是空操作，但 `DefaultTableRuntimeStore.makeVisible()` 和 `TaskRuntime.future.complete()` 在外层 JDBC 提交前就改写共享内存（外层回滚产生幽灵状态 `TLA-02`） | `NestedSqlSession` 新增顶层 `afterCommit` / `afterRollback` 钩子，且严格在 **`sqlSession.close()` 归还 JDBC 连接并清理 `ThreadLocal` 之后**派发；嵌套事务使用线程局部投影隔离 | 共享内存是数据库的只读投影，绝不能领先于真实 JDBC 提交而对外可见；将回调推迟到 `sqlSession.close()` 之后执行，既消除幽灵投影，又彻底杜绝回调二次借连接导致的单连接池/满连接池死锁 |
| **7. 湖表提交 Fencing 与崩溃自愈** | `OptimizingCommitGuard` 采用正负整数编码，Tx1 写 `+pid` 后 Tx2 失败永久锁死 `COMMITTING`（`TLA-07`）；`commit()` 缺状态检查导致取消后幽灵提交（`TLA-01`）；异常时提前写 `hasCommitted=true` 导致 `RUNNING + finish_time>0`（`TLA-03`） | **`FencedCommitCoordinator`** + **`CommitReceipt`**（`EMPTY → IN_FLIGHT → COMMITTED / SEALED` + 退休日历水位）+ 只读 **`CommitPublicationProbe`**；湖表提交全程在 DB 事务和表锁之外执行 | 分布式存储提交本质上是“意图落盘 → 无锁外部提交 → 不确定态幂等探测”的两阶段问题。通过不可逆 `SEALED` 阻断迟到幽灵提交，通过只读探针在崩溃/超时后将 `IN_FLIGHT` 确定性收敛到 `COMMITTED` 或 `SEALED`（`INDETERMINATE` 则退避重试），根治永久卡死 |
| **8. 外部异步作业（Spark/Flink）追踪** | `TableProcessExecutor` 为每个运行中作业独占一条线程循环 `Thread.sleep(pollIntervalMs)`；遇到瞬时 `UNKNOWN` 直接退出循环并解除追踪，导致重复提交作业（`TLA-13`） | **`AsyncExternalActionTracker`** + **`BoundedAsyncStagePools`**：事件驱动定时轮询，**0 条 `Thread.sleep` 线程**；遇 `UNKNOWN`/RPC 异常保留句柄并按斐波那契退避重试，直至明确终态或超期安全取消 | 500 个外部作业不该白白养 500 个睡眠 OS 线程；更关键的是网络抖动返回 `UNKNOWN` 不等于作业结束——在未确认终态前释放追踪句柄必然引发重复 Spark/Flink 作业并发写同一张表 |
| **9. 多格式统一 SPI 与薄适配边界** | 调度层硬编码 Iceberg 单调 snapshotId 与 Mixed 双表假设；Paimon 靠大量 `if (format == PAIMON)` 补丁胶水；无法扩展 Lance 向量索引与 GPU 路由 | `amoro-common` 冻结格式无关 **`FormatLifecyclePlugin`** + `TableActionClass`（5 类动作）+ `TableVersionStamp`（单/双域 + 随机 64 位 UUID）+ `ActionConflictPolicy` + `CapabilityTag`（`CPU_GENERAL`/`GPU_VECTOR` 等零 Thrift 透传）；Iceberg/Mixed/Paimon 仅做薄层适配器（`DR-001`） | 控制面只应表达“版本坐标、动作互斥代数、算力亲和、提交存证与保留下界”五项通用不变量，把具体 Compaction/Rewrite/DV 算法留在各格式模块内。这样新增 Lance 向量索引（与 Fragment Compaction 互斥、路由至 `GPU_VECTOR`）无需改动一行调度内核或 Thrift IDL |
| **10. 高可用、分片移交与两阶段资源** | ① `leadershipRevoked` 不可逆自杀门闩让失租节点永久失能且停发心跳（`TLA-09/11`）；② `assignedBucketIds.isEmpty()` 早退跳过卸载致双主脑裂（`TLA-08`）；③ 迁桶误杀外部在途作业（`TLA-14`）；④ 切主 `touchTime` 冻结团灭存活 Optimizer（`TLA-10`）；⑤ 卡在 `PROVISIONING` 的 Pod 因无 `optimizer` 行无法释放 | ① 移除自杀门闩 + 独立心跳 + DB 时钟抗漂移；② `EpochShardCoordinator` 原子递增 `shard_epoch` + 空分片强制卸载 + `SHARD_MIGRATED` 无损脱离；③ Follower 刷新交集 `touchTime` + 切主先水合 DB；④ `TwoPhaseResourceManager`（`PROVISIONING → AUTHENTICATED → DRAINING → RELEASED`）支持零 `optimizer` 行直接释放并同步驱逐 token | 云原生环境中 GC 停顿、网络抖动、分片再平衡与 Pod 拉起失败是常态而非异常。节点失租必须可自愈、分片切换必须靠单调 `shard_epoch` 强 Fencing 且不误杀在途远程计算、资源扩容必须先落库再拉起以确保任何阶段都可观测且可回收 |

---

## 二、15 项 TLA+ 数学证明缺陷 + ABBA 死锁逐项根除对比

每一项漏洞均经过 **Phase 0 官方 TLC 复现反例 → 新控制面架构根除 → Next-Gen TLA+ 全状态证明 → Derby 混沌故障注入测试（`TestControlPlaneChaosTlaRegression` 16/16 全绿）** 四重闭环验证：

| 编号 | 旧 `dev` 致命漏洞与根因位置 | 新架构根除机制 | 为什么必须这样设计 | 回归测试方法与结果 |
| :--- | :--- | :--- | :--- | :--- |
| **`TLA-01`** | `OptimizingQueue.java:2354-2402`：关闭/取消后 `commit()` 未校验 `RUNNING` 且未置 `detached=true`，导致已关闭过程发出**幽灵提交** | `FencedCommitCoordinator` + `CommitReceiptStore` 强约束：取消先原子置 `SEALED` 并保留 `retiredProcessId` 水位，后续 `markInFlight` 直接拒签；同时加固旧 `OptimizingQueue.commit()` | 仅靠内存锁无法防止取消与提交竞态或跨节点迟到提交，必须以持久化不可逆 `SEALED` 存证作为物理栅栏 | `testTla01_cancelSealsBeforeLateCommitCanPublish`（**PASS**，`committer.commit()` 调用 `0` 次） |
| **`TLA-02`** | `TaskRuntime.java:150-154`、`DefaultTableRuntimeStore.java:398-415`、`NestedSqlSession.java:71-85`：内层 `commit()` 提前改写内存并完成 `future`，外层回滚造成**内存幽灵状态** | `NestedSqlSession` 顶层 `close()` 归还连接后才触发 `afterCommit`；`DefaultTableRuntimeStore` 使用线程局部事务投影；`TaskRuntime` 全状态字段 `volatile` 且延后 `future.complete()` | 数据库事务具备原子回滚语义，内存缓存和异步通知若在顶层提交前暴露，系统将永久偏离持久态 | `testTla02_outerRollbackNeverPublishesRuntimeProjection` + 单连接池无死锁测试（**PASS**） |
| **`TLA-03`** | `OptimizingQueue.java:2365-2425`：先置 `hasCommitted=true` 再调 `buildCommit().commit()`，失败后落库 `status=RUNNING` 且 `finish_time > 0` 的撕裂行 | `FencedCommitCoordinator` 仅在湖表提交确认后才原子写 `SUCCESS + finish_time`；提交抛错转入 `RECONCILING_COMMIT`；旧路径将 `hasCommitted=true` 后置 | 终态时间戳与状态属于原子不变量，绝不能在外部 I/O 成功前预设提交标记 | `testTla03_finalizeRollbackCannotLeavePartiallySuccessfulProcess`（**PASS**） |
| **`TLA-04`** | `OptimizingQueue.java:1731-1740`：先内存 `taskQueue.poll()` 再持久化 `task.schedule()`，DB 失败导致任务从内存消失却在 DB 永久残留 `PLANNED` | `ReadyProcessRing.pollTask()` 严格**先执行 `OptimizingProcessMapper.scheduleTaskIfPlanned`（CAS `status='PLANNED'`）**，仅当 `affectedRows==1` 且在 `afterCommit` 内出队 | 内存队列出队不可自动回滚，必须遵循“先持久状态推进、后内存移除”的崩溃安全顺序 | `testTla04_failedScheduleTransactionKeepsPlannedTaskDispatchable`（**PASS**） |
| **`TLA-05`** | `TableBlocker.java:58-77` 漏写 `setPrevBlockerId(prevBlockerId)` 导致第 2 把兼容锁必撞 `uq_prev`；空链/释放跨 AMS 竞态放行互斥锁；提交期未复核 `OPTIMIZE` 租约 | 修复 `setPrevBlockerId` 与 Mapper 读取；`block()`/`releaseBlocker()` 在单事务内先锁 `table_identifier` 行串行化空链与非空链；`ActionArbiter` + `FencedCommitCoordinator` 规划/提交双向栅栏 | 租约链依赖唯一约束防并发冲突，空链时无前驱行可锁，必须锁定稳定的 `table_identifier` 表键统一串行化，并在提交边界再做最后一次拦截 | `testTla05_nonConflictingBlockersChainAndLateOptimizeLeaseFencesCommit` + `TestTableBlockerChaining` 双连接 Derby 实测（**PASS**） |
| **`TLA-06`** | `OptimizingQueue.java:226-270, 1388-1420`：恢复期探测归属返回瞬时 `UNKNOWN` 时直接移出调度队列并清 `pendingRecovery`，表永久滞留 `PLANNING` | `TableLifecycleController` + `SingleFlightMailBoxScheduler` 遇到瞬时归属/DB 异常不卸载信封、保留持久化 `VersionPin`，按斐波那契退避重试并收敛 | 瞬时基础设施不可达不是分片迁移，只有权威 `shard_epoch` 明确落后才应终止本地调和 | `testTla06_unknownOwnershipRetriesDurablePlanningAndConverges`（**PASS**） |
| **`TLA-07`** | `OptimizingCommitGuard.java:56-94`：Tx1 写 `+pid` 后 Tx2 失败留下正值，`seal()` 要求 `<=0` 导致表永久死锁在 `COMMITTING` | 以 `CommitReceipt`（`IN_FLIGHT`）+ 只读 `CommitPublicationProbe` 取代正负整数守卫；崩溃重启后自动探测并收敛到 `COMMITTED` 或 `SEALED`，`INDETERMINATE` 则退避重试 | 任何依赖“两段独立事务必须同时成功”的守卫在崩溃模型下都不满足 Liveness，必须具备幂等探测与确定性收敛路径 | `testTla07_restartResolvesPersistedInFlightWithNoSecondNativeWrite`（**PASS**） |
| **`TLA-08`** | `DefaultTableService.java:490-495`：`if (assignedBucketIds.isEmpty()) return;` 在节点失去最后一个桶时跳过卸载，引发**双主并发提交脑裂** | 移除已有本地表时的空分片早退，强制卸载全部旧表；所有写库与提交校验 `table_runtime.shard_epoch`（通过 `EpochShardCoordinator` 原子递增） | 空分配列表恰恰意味着本节点对旧分片所有权已归零；配合持久化 `shard_epoch` 栅栏形成内存卸载 + 存储 Fencing 双保险 | `testTla08_emptyAssignmentUnloadsRuntimeAndRejectsStaleCommit`（**PASS**） |
| **`TLA-09`** | `DataBaseHighAvailabilityContainer.java:69, 244, 392`：`leadershipRevoked` 不可逆自杀门闩使降级节点停发 `upsertNodeHeartbeat()` | 解耦 `upsertNodeHeartbeat()`，只要容器未关闭则每轮独立上报节点存活心跳 | Leader 选举状态与 Worker 节点存活是两个正交概念，失租绝不应导致集群将健康节点误判为宕机 | `testTla09_demotedNodeStillRefreshesWorkerHeartbeat`（**PASS**） |
| **`TLA-10`** | `DefaultOptimizingService.java:748-808`：Follower `loadOptimizersFromDatabase()` 不刷新交集 token 的 `touchTime`，切主瞬间大规模误杀全部健康 Optimizer | Follower 同步时刷新交集 token 的 `max(local, db)` `touchTime`；`onBecomeLeader()` 先水合 DB 最新心跳再启动超时检查；`TwoPhaseResourceManager` 计入未过期 `PROVISIONING` 线程防超发 | 切主是高频运维事件，新主若拿陈旧内存时间戳判定心跳超时，会把整个执行集群瞬间清零并引发扩容雪崩 | `testTla10_promotionPreservesHealthyOptimizerAndCountsSlowProvisioning`（**PASS**） |
| **`TLA-11`** | `DataBaseHighAvailabilityContainer.java:69, 244-247, 392`：`leadershipRevoked` 置位后永不复位，节点在单次 GC/DB 抖动后永久丧失竞选资格 | 移除 `leadershipRevoked` 门闩，`onLeaderLost()` 复位 `isLeader` 与 `leaseVersion` 并允许后续健康周期重新竞选；使用 DB 时钟判定租约抗节点时钟漂移 | HA 容器应具备自愈能力，短暂网络分区恢复后自动回归候选集，避免集群退化为“无主僵尸态” | `testTla11_expiredLeaderCanAcquireLeaseAgain`（**PASS**） |
| **`TLA-12`** | `ProcessService.java:288-294, 550-555` + `DefaultTableProcessStore.java:81-92`：将 `retryNumber=0` 误传为 `maxRetryTime`，且校验前先置 `terminalRequested=true`，重试 100% 瘫痪 | 统一创建、恢复与清理器使用 `ActionCoordinatorScheduler.PROCESS_MAX_RETRY_NUMBER`（`3`）；校验合法且 DB 提交成功后才更新 `terminalRequested`；`TableProcessMapper.updateProcessIfVersion` 强 CAS | 已重试次数是运行态计数，最大重试预算是策略上限，二者混用会让所有作业首次失败即终结 | `testTla12_retryBudgetIsSeparateFromPersistedRetryCount`（**PASS**） |
| **`TLA-13`** | `TableProcessExecutor.java:124, 200` + `HttpRemoteSparkStandAloneSubmit`：遇瞬时 `UNKNOWN` 退出轮询、不写库却移除追踪，引发重复 Spark 作业且 `Thread.sleep` 占满线程 | `AsyncExternalActionTracker` 遇 `UNKNOWN`/RPC 异常保持追踪、0 重复提交、斐波那契退避轮询，全程 0 `Thread.sleep` | 远程引擎状态探测在分布式网络中天然存在暂时不可知态，保持追踪 + 指数退避是防止重复作业的唯一安全策略 | `testTla13_unknownRemoteStatusKeepsTrackedJobAndNeverSubmitsAgain`（**PASS**） |
| **`TLA-14`** | `ProcessService.java:737-748`：`handleTableRemoved` 不区分删表与分片迁移，良性扩缩容迁桶直接杀掉远端存活的 Spark/Flink 作业 | 引入 `TableRemovalCause`（`SHARD_MIGRATED` vs `TABLE_DROPPED`）：迁桶仅做本地 `DetachableProcessStore` 无损脱离（`tryCancel` 调用 0 次、DB 保持 `RUNNING`），由新归属节点无缝接管 | 计算作业跑在外部集群，AMS 分片迁移只是控制面所有权转移，绝不应中断昂贵的远端计算任务 | `testTla14_shardHandoffDetachesAndAdoptsTheSameExternalJob`（**PASS**） |
| **`TLA-15`** | `OptimizingStatus.java:28`（`PLANNING.isProcessing=false`）+ `DefaultTableMaintainerContext.java:96-107`（NPE）：规划期与不确定提交期无快照保护，过期任务直接删掉正在合并的基线快照 | 规划前持久化 **`VersionPin`**（支持 Iceberg 随机 64 位 UUID、Mixed `base/change` 双域、Paimon 固定快照上限、Lance Manifest），过期操作强制消费保留下界且对 Iceberg 分支级引用策略 fail-closed；修复 `DefaultTableMaintainerContext` 空指针 | 快照过期与数据重写共享同一张表的物理文件，只有把“规划前落盘的持久化 Pin”作为跨格式硬性保留底线，才能彻底避免文件被删导致的提交失败 | `testTla15_pinnedBaseSurvivesPlanningAndIndeterminateCommitUntilFinalization`（**PASS**） |
| **ABBA 死锁** | `DefaultTableRuntime.java:1109-1113`：`dispose()` 持有 `tableLock (L2)` 调用 `process.close(false)` 申请 `process.lock (L1)`，与正常路径 `L1→L2` 构成死锁环 | `dispose()` 在 `tableLock` 外读取 `volatile optimizingProcess` 并执行 `close(false)`，打破 `L2→L1` 反向边 | 严格维持全局无环锁序（`L1 → L2`）是消除并发死锁的充要条件 | `testAbbaDisposeLockOrdering`（**PASS**） |

---

## 三、性能与 I/O 降载实测证据

> **说明**：以下所有实测指标均来自 `feat/ams-scheduling-control-plane` 最终提交 `98b44ac43` 在本机（macOS aarch64, JDK `11.0.28`, Derby 嵌入式库）运行离线 Maven 测试的实际观测输出；对于无法在单机单元测试中直接实测的外部集群/MySQL 10 万行场景，下表明确标注“架构复杂度与实测范围边界”，绝不夸大。

### 3.1 核心实测基准数据表（`HEAD = 98b44ac43`）

| 性能维度 | 实测场景与负载 | 实测指标（直接输出） | 对比旧 `dev` 收益与原理说明 | 证据源码 / 测试方法 |
| :--- | :--- | :--- | :--- | :--- |
| **10 万表常驻堆内存** | 注册 **100,000** 张多格式表（Iceberg/Mixed/Paimon/动态 `LANCE`），共享 20 份配置模板，全部进入启动打散队列 | **27,164,976 B（27.16 MB）**，单表 **271.65 B/table**；配置池去重为 **20** 对象；启动槽位 **100,000**（≤1 槽/表） | 远优于 ≤ 64 MB / ≤ 512 B/表设计目标；标量信封 + 享元配置池 + 侵入式数组堆消除了每表 `HashMap` 与 `ScheduledFuture` 包装开销 | `TestControlPlaneHundredThousandTableScale`（`PR07 \| cohort_allocation = 27164976`、`271.649760 B/table`） |
| **冷表稳态巡检 DB 写入** | 100 张冷表连续巡检 100 轮（累计 **10,000 次**调和，版本未变化） | **0 次数据库写入**（MyBatis 写入拦截器实测 `idle_db_writes = 0`） | 10 万表集群中绝大多数冷表在稳态巡检时不再产生任何 DB 行更新，把数据库 IOPS 留给真正发生数据变化的活跃表 | `TestControlPlaneHundredThousandTableScale`（`PR07 \| idle_reconciles = 10000`, `idle_db_writes = 0`） |
| **`ReadyProcessRing` 高并发派发延迟（10 万表背景）** | 100,000 张表注册（99,000 空闲占 **0** ring 槽，1,000 就绪进程），**100 个并发 Optimizer 线程**执行 **6,000 次** `pollTask` | **6,000/6,000 全部成功**，**P99 = 4.12 ms**（多轮实测 **2.40–4.13 ms**），**0 次 CPU/GPU 错配** | 旧版 `OptimizingQueue.pollTask()` 线性扫描并存在 `tryLock(3s)` 阻塞窗口；新分区索引堆使派发只与 $K_{\text{ready}}$ 相关，99k 空闲表完全零干扰 | `TestControlPlaneHundredThousandTableScale`（`PR07 \| poll_p99 = 4.118916 ms` / 另一轮 `2.400000 ms`） |
| **`ReadyProcessRing` 纯内存微基准** | 1,000 个就绪进程单核/多线程派发测量 | **P99 = 27.0 µs（0.027 ms）**；16 线程并发抢领 100 个单能力任务 **0 次提前 `null`、0 次重复领取** | 对比旧版 3,000 ms 锁等待上限降低 5 个数量级，验证索引最小堆与细粒度分区锁无明显争用 | `TestActionArbiterAndReadyProcessRing.measuresPollP99WithOneThousandReadyProcesses` & `drainsOneHundredSingleCapabilityProcessesAcrossSixteenConcurrentPollers` |
| **500 并发外部异步作业（零 `Thread.sleep`）** | 500 个模拟 Spark/Flink 作业并发提交、状态轮询直至全部完成 | **500/500 全部成功，总耗时 332.5 ms**（早先轮次 `223.4 ms`），仅消耗 **4 轮询线程 + 1 定时线程，0 条 `Thread.sleep` 线程** | 旧版 `TableProcessExecutor` 为 500 个作业占用 500 条循环 `Thread.sleep(5s)` 的阻塞线程；新架构以固定 5 线程承载 500+ 作业（**100x 线程数缩减**） | `TestControlPlaneHundredThousandTableScale`（`external_poller_threads = 4`, `external_timer_threads = 1`, `external_sleeping_threads = 0`） |
| **Optimizer 心跳 `touch()` DB 写降载** | 连续发送 **100 次** Thrift `touch(token)` 心跳 RPC + 1 次周期/显式 flush（Derby 实库 + MyBatis SQL 拦截器计数） | RPC 期间 **0 次同步 JDBC 写**；flush 阶段仅执行 **1 条批量 `CASE` 更新 SQL**（且故障回滚可重试、时间戳单调不倒退） | 旧版 100 次心跳 = 100 次同步 DB `UPDATE`（阻塞 RPC 线程）；新合并批写实测将 DB 写语句数压降 **100x**（100 → 1），且 RPC 热路径零 JDBC 阻塞 | `TestTwoPhaseResourceAndOptimizerLifecycle.oneHundredTouchesFlushOnceAndNeverRegressTheDatabaseTime` & `failedTouchBatchIsRetriedWithoutLosingANewerTouch` |
| **控制面状态写穿缓存（零读会话）** | `VersionPinStore` 稳态读取与更新（Derby 实库 + SqlSession 打开计数） | 缓存命中时打开 **0 个数据库会话**；跨实例发生陈旧缓存拒绝时自动单次重读自愈 | 避免旧版每次乐观并发写前固定执行 `SELECT getState()`，稳态读 DB 交互降至 0，写入往返减半 | `TestControlPlanePersistenceStores.pinsAreExactPerDomainAndCacheHitsOpenNoDatabaseSession` & `receiptTransitionRefreshesAStaleEmptyCacheOnItsFirstAttempt` |
| **单飞邮箱唤醒风暴串行化** | 16 线程对同一张表并发发起 **16,000 次** `wakeUp` | 最大同表并发调和数 **= 1**，末次唤醒后必定补执行一轮调和（**0 丢唤醒**），且全系统队列至多 1 槽 | 消除多套调度器对同表的并发重入与锁争抢，同时确保高并发事件下永不漏调和 | `TestSingleFlightMailBoxScheduler`（7/7 PASS） |
| **批量任务取消与索引分页（复杂度优化）** | ① 取消含 $M$ 个未完成任务的过程；② 主从节点按分片加载表元数据 | ① `OptimizingProcessMapper.cancelUnfinishedTasks` **1 条 SQL** 批量取消 `PLANNED/SCHEDULED/ACKED`；② `idx_bucket_id` + 游标分页 `selectRuntimesByBucketIdsAfterId`（每批 1,024 行） | ① 将 $O(M)$ 逐任务 `UPDATE` 降为 $O(1)$；② 将 `table_runtime` 按桶加载从全表扫描 $O(N)$ 降为索引范围扫 $O(\log N + K_{\text{bucket}})$ 并避免一次性拉全表 OOM（Derby 已实测跨页读取；MySQL/PG 10 万行实库压测属后续集成环境范畴） | `TestControlPlanePersistenceStores` & `TestEpochShardCoordinatorAndMigration` |

### 3.2 形式化数学模型穷举验证证据（Official `tlc2.TLC` v2026.12）

| TLA+ 规范模块 | 穷举生成状态数 | 去重后不同状态数 | 状态图最大深度 | Safety 不变量 | Temporal Liveness 活性 | 错误数 |
| :--- | ---: | ---: | ---: | :---: | :---: | ---: |
| `NextGenReconcileKernel.tla` | 511 | 274 | 33 | 全部通过（零幽灵提交/单调版本/无撕裂态） | 全部通过（始终收敛至 `IDLE`） | **0** |
| `NextGenMultiFormatCoordinator.tla` | 27,987 | 5,664 | 19 | 全部通过（`VersionPin` 不被过期 + Lance 碎片/向量索引互斥） | 全部通过 | **0** |
| `NextGenShardedScaleScheduler.tla` | 46,557 | 7,351 | 18 | 全部通过（`shard_epoch` 单主提交 + 两阶段资源不超发） | 全部通过 | **0** |
| **合计** | **75,055** | **13,289** | — | **100% PASS** | **100% PASS** | **0** |

---

## 四、多湖格式统一适配与端到端模拟合并证据（严格遵守 `DR-001`）

| 湖仓格式 | 薄层适配组件（零改动既有 Compaction/Rewrite/DV 算法内核） | 关键格式难点解决 | 端到端模拟调度合并实测结果（Derby 控制面） |
| :--- | :--- | :--- | :--- |
| **Apache Iceberg** | `IcebergFormatLifecyclePlugin`、`IcebergCommitPublicationProbe`、`VersionPinRetentionGuard`、`IcebergTableMaintainer`（仅增量重载） | ① 随机 64 位 UUID 非单调 `snapshotId` 精确匹配；② 分支级引用策略（如 `main` `maxSnapshotAgeMs`）可能覆盖 `expireOlderThan` 时自动 fail-closed 延迟过期；③ 逐字校验 `amoro.commit-token`、回滚不确定态返回 `INDETERMINATE` | `icebergMergesExactRowsThenExpiresOnlyAfterPinRelease`：4 个小文件（500 行）→ 规划前落盘 `VersionPin` 拦截并发过期 → `ReadyProcessRing` 先 CAS 后出队派发 CPU 合并为 1 个紧凑文件（**500 行全量排序 + CRC32 完全一致**）→ 写入 `amoro.commit-token` 快照 S2 → 解钉后异步过期 S1（**PASS**） |
| **Mixed-Format (Iceberg/Hive)** | `MixedSnapshot`（实现 `DomainVersionedSnapshot`）、`MixedCommitPublicationProbe`、`MixedTableMaintainer`（仅增量重载） | ① 零反射直出 `{base, change}` 双域 `TableVersionStamp`；② 双域漂移（如 `change 120→121` 或缺失 `change` 域）严格 fail-closed 触发 `REPLAN_REQUIRED`；③ `base`/`change` 双存储各自按对应域实施 `VersionPin` 保护 | `TestIcebergAndMixedControlPlaneAdapters`（6/6 PASS）+ `TestMixedIcebergFormatCatalog`（6/6 PASS）+ `TestCommitReceiptAndVersionPin` 双域验证（**PASS**） |
| **Apache Paimon (1.4.2)** | `PaimonFormatLifecyclePlugin`、`PaimonCommitPublicationProbe`、`PaimonVersionPinGuard` + `META-INF/services` SPI 注册 | ① 无损长度前缀编码 `paimon:v1:<len>:<commitUser>:<commitIdentifier>`，直接从既有 `PaimonOptimizingPlanner`/`PaimonPrimaryKeyOptimizingPlanner` 任务输入提取精确 UUID `commitUser`；② 严格校验 `Snapshot.CommitKind.COMPACT`；③ 完整保留 `paimon-optimizer.enabled` 灰度开关与独立维护配置；④ 暴露固定快照上限 `maxExpirableSnapshotId` 防止并发写入导致 `retainMax` 计数漂移 | `paimonRecoversPublishedCompactSnapshotAfterRestartWithoutASecondCommit`：400 行分桶文件合并并发布 P2 `COMPACT` 快照后注入超时/崩溃（Derby 保留 `IN_FLIGHT`）→ 分片交接至新节点经真实 `PaimonCommitPublicationProbe` 确定性恢复为 `COMMITTED`/`SUCCESS`，**重复提交 0 次，400 行无损**（**PASS**） |
| **Lance（向量湖）** | 零修改 `TableFormat` 枚举，通过 `FormatCodeRegistry` 动态注册 `"LANCE"` + `ActionConflictPolicy.lanceVectorIndexSafe()` + `CapabilityTag.GPU_VECTOR` + `LanceLifecyclePluginContract` 契约参考套件 | ① Fragment Compaction（`REWRITE_DATA`）会改变物理 `fragment_id`/行地址，与向量索引构建（`BUILD_INDEX`，`IVF_PQ`/`HNSW`）自动串行互斥；② 算力亲和路由：`REWRITE_DATA → CPU_GENERAL`，`BUILD_INDEX → GPU_VECTOR`（经现有 Thrift `properties` 透传，零协议破坏）；③ 同版本兄弟动作不饿死（`REWRITE_DATA` 完成后自动唤醒 `BUILD_INDEX`） | `lanceSerializesCpuCompactionAndGpuIndexOnTheCompactedManifest` + `TestLanceFormatLifecycleContract`：同表同时触发 Fragment Compaction 与向量索引 → CPU 优先合并 4 个 Fragment 为 1 个（**100 条向量记录无损**，发布 V2）→ 自动唤醒邮箱仅向 `GPU_VECTOR` 优化器派发索引任务（CPU 优化器 0 误领）→ 基于 V2 发布 V3（**PASS**） |

---

## 五、全模块最终回归汇总与一键复现命令

最终提交 **`98b44ac43`** 上执行的严格 `set -euo pipefail` 全链路终验结果：

| 验证项 | 模块 / 套件 | 通过数 | 失败 / 错误 / 跳过 | 静态检查 |
| :--- | :--- | ---: | :---: | :--- |
| 格式与规范 | 全部 11 个 Reactor 模块 | — | — | Spotless PASS，**0 Checkstyle violations**（11/11） |
| 核心控制面 SPI & Lance 契约 | `amoro-common` 全量测试 | **193** | 0 / 0 / 0 | Java 8 字节码（major 52） |
| Iceberg / Mixed 薄适配 | `amoro-format-iceberg` 4 个套件 | **30** | 0 / 0 / 0 | `DR-001` 零核心算法改动 |
| Paimon 1.4.2 薄适配 | `amoro-format-paimon` 2 个套件 | **28** | 0 / 0 / 0 | `DR-001` 零核心算法改动 |
| AMS 控制面 + 压测 + 合并 + 混沌 + 旧队列 | `amoro-ams` 30 个测试类同 JVM 联合回归（含 `TestOptimizingQueue` 46/46） | **280** | 0 / 0 / 0 | 共享 Derby 零交叉污染 |
| **总计** | **4 个核心模块** | **531 / 531** | **0 / 0 / 0** | **100% GREEN** |

### 本地一键复现命令（在 `feat/ams-scheduling-control-plane` 分支根目录执行）

```bash
export JAVA_HOME=/Library/Java/JavaVirtualMachines/jdk-11.jdk/Contents/Home
export JAVA_TOOL_OPTIONS=-javaagent:/Users/SL/.m2/repository/net/bytebuddy/byte-buddy-agent/1.12.19/byte-buddy-agent-1.12.19.jar
MVN=/Users/SL/software/apache-maven-3.9.11/bin/mvn

# 1. Spotless + Checkstyle 全模块零违规门禁
$MVN -o -B -ntp -Pskip-dashboard-build \
  -pl amoro-common,amoro-format-iceberg,amoro-format-paimon,amoro-ams -am \
  spotless:check checkstyle:check

# 2. amoro-common 全量（含 PR-01 SPI 与 Lance 契约）
$MVN -o -B -ntp -Pskip-dashboard-build -pl amoro-common test

# 3. Iceberg / Mixed / Paimon 薄层适配器与回归
$MVN -o -B -ntp -Pskip-dashboard-build -pl amoro-format-iceberg,amoro-format-paimon -am \
  -Dtest=TestIcebergAndMixedControlPlaneAdapters,TestAutoCreateIcebergTagAction,TestIcebergAmoroCatalog,TestMixedIcebergFormatCatalog,TestPaimonControlPlaneAdapters,TestPaimonProcessFactory \
  -DfailIfNoTests=false test

# 4. amoro-ams 全量控制面、10w 压测、三格式端到端合并、16 项混沌与旧队列联合回归
$MVN -o -B -ntp -Pskip-dashboard-build -pl amoro-ams -am \
  -Dtest=TestNestedSqlSession,TestPersistentBase,TestStatedPersistentBase,TestDefaultTableRuntimeStore,TestTableRuntimeMapperStateQueries,TestControlPlanePersistenceStores,TestTableBlockerChaining,TestDefaultTableProcessStore,TestProcessDataExpiringExecutor,TestFullCompactionCompletion,TestTableControlEnvelopeAndConfigPool,TestSingleFlightMailBoxScheduler,TestAsyncExternalActionTracker,TestPeriodicTableSchedulerIdentity,TestActionArbiterAndReadyProcessRing,TestFencedCommitCoordinator,TestTableLifecycleController,TestLegacySafetyFixes,TestSelfHealingDatabaseHA,TestEpochShardCoordinatorAndMigration,TestTwoPhaseResourceAndOptimizerLifecycle,TestAmsAssignService,TestControlPlaneHundredThousandTableScale,TestControlPlaneEndToEndSimulatedMerge,TestControlPlaneChaosTlaRegression,TestOptimizingQueue,TestOptimizingQueueCanonicalProcess,TestOptimizingQueueMultiFormat,TestOptimizingQueueEmptyPlanResult,TestTaskRuntime \
  -DfailIfNoTests=false test

# 5. Next-Gen TLA+ 形式化模型 TLC 全状态复核
bash specs/008-ams-scheduling-control-plane/tla/verify-nextgen-tla.sh
```

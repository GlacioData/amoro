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

# TLC 模型检验器 `DEV_AS_BUILT` 15 项最短反例轨迹原始输出

以下输出由 `tlc2.TLC`（Version `2026.12.03.193208`, rev `5073dc5`）针对 `Mode = "DEV_AS_BUILT"` 自动搜索生成：

```text
==================================================================
CHECK: Inv_NoGhostCommitOrClosedResurrection (AmoroOptimizingStateMachine)
==================================================================
Error: Invariant Inv_NoGhostCommitOrClosedResurrection is violated.
Error: The behavior up to this point is:
State 1: <Initial predicate>
State 2: <EvaluateToPending line 111, col 5 to line 124, col 55 of module AmoroOptimizingStateMachine>
State 3: <StartAsyncPlanning line 129, col 5 to line 141, col 55 of module AmoroOptimizingStateMachine>
State 4: <PlanPersistAndOffer(FALSE) line 169, col 5 to line 191, col 65 of module AmoroOptimizingStateMachine>
State 5: <PollTaskSuccess(1) line 195, col 5 to line 207, col 55 of module AmoroOptimizingStateMachine>
State 6: <AckTask(1) line 231, col 5 to line 240, col 68 of module AmoroOptimizingStateMachine>
State 7: <CompleteTaskSuccess(1) line 244, col 5 to line 256, col 40 of module AmoroOptimizingStateMachine>
State 8: <CommitExecutorLatchProcess line 282, col 5 to line 290, col 68 of module AmoroOptimizingStateMachine>
State 9: <CancelActiveProcess(1) line 310, col 5 to line 329, col 55 of module AmoroOptimizingStateMachine>
State 10: <CommitNonGuardedSuccess line 335, col 5 to line 362, col 55 of module AmoroOptimizingStateMachine>
183 states generated, 94 distinct states found, 24 states left on queue.
EXIT_CODE=12
==================================================================
CHECK: Inv_MemDbStatusCoherence (AmoroOptimizingStateMachine)
==================================================================
Error: Invariant Inv_MemDbStatusCoherence is violated.
Error: The behavior up to this point is:
State 1: <Initial predicate>
State 2: <EvaluateToPending line 111, col 5 to line 124, col 55 of module AmoroOptimizingStateMachine>
State 3: <StartAsyncPlanning line 129, col 5 to line 141, col 55 of module AmoroOptimizingStateMachine>
State 4: <PlanPersistAndOffer(FALSE) line 169, col 5 to line 191, col 65 of module AmoroOptimizingStateMachine>
State 5: <PollTaskSuccess(1) line 195, col 5 to line 207, col 55 of module AmoroOptimizingStateMachine>
State 6: <AckTask(1) line 231, col 5 to line 240, col 68 of module AmoroOptimizingStateMachine>
State 7: <CompleteTaskOuterTxRollback(1) line 265, col 5 to line 277, col 55 of module AmoroOptimizingStateMachine>
49 states generated, 30 distinct states found, 8 states left on queue.
EXIT_CODE=12
==================================================================
CHECK: Inv_NoRunningProcessWithFinishTime (AmoroOptimizingStateMachine)
==================================================================
Error: Invariant Inv_NoRunningProcessWithFinishTime is violated.
Error: The behavior up to this point is:
State 1: <Initial predicate>
State 2: <EvaluateToPending line 111, col 5 to line 124, col 55 of module AmoroOptimizingStateMachine>
State 3: <StartAsyncPlanning line 129, col 5 to line 141, col 55 of module AmoroOptimizingStateMachine>
State 4: <PlanPersistAndOffer(FALSE) line 169, col 5 to line 191, col 65 of module AmoroOptimizingStateMachine>
State 5: <PollTaskSuccess(1) line 195, col 5 to line 207, col 55 of module AmoroOptimizingStateMachine>
State 6: <AckTask(1) line 231, col 5 to line 240, col 68 of module AmoroOptimizingStateMachine>
State 7: <CompleteTaskSuccess(1) line 244, col 5 to line 256, col 40 of module AmoroOptimizingStateMachine>
State 8: <CommitExecutorLatchProcess line 282, col 5 to line 290, col 68 of module AmoroOptimizingStateMachine>
State 9: <CommitNonGuardedBuildFail line 368, col 5 to line 382, col 55 of module AmoroOptimizingStateMachine>
State 10: <CommitExecutorLatchProcess line 282, col 5 to line 290, col 68 of module AmoroOptimizingStateMachine>
State 11: <CommitNonGuardedRepeatBranch line 389, col 5 to line 407, col 40 of module AmoroOptimizingStateMachine>
243 states generated, 128 distinct states found, 34 states left on queue.
EXIT_CODE=12
==================================================================
CHECK: Inv_NoOrphanPlannedTask (AmoroOptimizingStateMachine)
==================================================================
Error: Invariant Inv_NoOrphanPlannedTask is violated.
Error: The behavior up to this point is:
State 1: <Initial predicate>
State 2: <EvaluateToPending line 111, col 5 to line 124, col 55 of module AmoroOptimizingStateMachine>
State 3: <StartAsyncPlanning line 129, col 5 to line 141, col 55 of module AmoroOptimizingStateMachine>
State 4: <PlanPersistAndOffer(FALSE) line 169, col 5 to line 191, col 65 of module AmoroOptimizingStateMachine>
State 5: <PollTaskPersistFail(1) line 214, col 5 to line 227, col 55 of module AmoroOptimizingStateMachine>
21 states generated, 17 distinct states found, 5 states left on queue.
EXIT_CODE=12
==================================================================
CHECK: Inv_BlockerCommitMutualExclusion (AmoroOptimizingStateMachine)
==================================================================
Error: Invariant Inv_BlockerCommitMutualExclusion is violated.
Error: The behavior up to this point is:
State 1: <Initial predicate>
State 2: <EvaluateToPending line 111, col 5 to line 124, col 55 of module AmoroOptimizingStateMachine>
State 3: <StartAsyncPlanning line 129, col 5 to line 141, col 55 of module AmoroOptimizingStateMachine>
State 4: <PlanPersistAndOffer(FALSE) line 169, col 5 to line 191, col 65 of module AmoroOptimizingStateMachine>
State 5: <PollTaskSuccess(1) line 195, col 5 to line 207, col 55 of module AmoroOptimizingStateMachine>
State 6: <AcquireBlocker line 509, col 5 to line 516, col 65 of module AmoroOptimizingStateMachine>
State 7: <AckTask(1) line 231, col 5 to line 240, col 68 of module AmoroOptimizingStateMachine>
State 8: <CompleteTaskSuccess(1) line 244, col 5 to line 256, col 40 of module AmoroOptimizingStateMachine>
79 states generated, 46 distinct states found, 13 states left on queue.
EXIT_CODE=12
==================================================================
CHECK: Inv_NoStrandedActiveTable (AmoroOptimizingStateMachine)
==================================================================
Error: Invariant Inv_NoStrandedActiveTable is violated.
Error: The behavior up to this point is:
State 1: <Initial predicate>
State 2: <EvaluateToPending line 111, col 5 to line 124, col 55 of module AmoroOptimizingStateMachine>
State 3: <StartAsyncPlanning line 129, col 5 to line 141, col 55 of module AmoroOptimizingStateMachine>
State 4: <PlanFenceUnknownOwnership line 149, col 5 to line 164, col 80 of module AmoroOptimizingStateMachine>
9 states generated, 6 distinct states found, 0 states left on queue.
EXIT_CODE=12
==================================================================
CHECK: Prop_EventuallyIdle (AmoroOptimizingStateMachine)
==================================================================
Error: Temporal property Prop_EventuallyIdle was violated.
Error: The following behavior constitutes a counter-example:
State 1: <Initial predicate>
State 2: <EvaluateToPending line 111, col 5 to line 124, col 55 of module AmoroOptimizingStateMachine>
State 3: <StartAsyncPlanning line 129, col 5 to line 141, col 55 of module AmoroOptimizingStateMachine>
State 4: <PlanFenceUnknownOwnership line 149, col 5 to line 164, col 80 of module AmoroOptimizingStateMachine>
State 5: Stuttering
1696 states generated, 616 distinct states found, 0 states left on queue.
EXIT_CODE=13
==================================================================
CHECK: Inv_NoSplitBrainCommit (AmoroHAShardingFencing)
==================================================================
Error: Invariant Inv_NoSplitBrainCommit is violated.
Error: The behavior up to this point is:
State 1: <Initial predicate>
State 2: <AcquireLease("n1") line 85, col 5 to line 102, col 88 of module AmoroHAShardingFencing>
State 3: <LeaderAssignBucket("n1","n1","b1") line 165, col 5 to line 184, col 40 of module AmoroHAShardingFencing>
State 4: <SyncBucketTables("n1") line 190, col 5 to line 201, col 40 of module AmoroHAShardingFencing>
State 5: <LeaderAssignBucket("n1","n2","b1") line 165, col 5 to line 184, col 40 of module AmoroHAShardingFencing>
State 6: <SyncBucketTables("n2") line 190, col 5 to line 201, col 40 of module AmoroHAShardingFencing>
State 7: <BeginLakehouseCommit("n1","b1") line 207, col 5 to line 217, col 58 of module AmoroHAShardingFencing>
State 8: <BeginLakehouseCommit("n2","b1") line 207, col 5 to line 217, col 58 of module AmoroHAShardingFencing>
2985 states generated, 1036 distinct states found, 489 states left on queue.
EXIT_CODE=12
==================================================================
CHECK: Inv_ServingNodeHasActiveHeartbeat (AmoroHAShardingFencing)
==================================================================
Error: Invariant Inv_ServingNodeHasActiveHeartbeat is violated.
Error: The behavior up to this point is:
State 1: <Initial predicate>
State 2: <AcquireLease("n1") line 85, col 5 to line 102, col 88 of module AmoroHAShardingFencing>
State 3: <LeaderAssignBucket("n1","n1","b1") line 165, col 5 to line 184, col 40 of module AmoroHAShardingFencing>
State 4: <ExpireLease line 106, col 5 to line 112, col 58 of module AmoroHAShardingFencing>
State 5: <LoseLeadershipOnRenewFail("n1") line 120, col 5 to line 130, col 72 of module AmoroHAShardingFencing>
State 6: <SyncBucketTables("n1") line 190, col 5 to line 201, col 40 of module AmoroHAShardingFencing>
493 states generated, 230 distinct states found, 140 states left on queue.
EXIT_CODE=12
==================================================================
CHECK: Inv_NoHealthyOptimizerMassacre (AmoroHAShardingFencing)
==================================================================
Error: Invariant Inv_NoHealthyOptimizerMassacre is violated.
Error: The behavior up to this point is:
State 1: <Initial predicate>
State 2: <AcquireLease("n1") line 85, col 5 to line 102, col 88 of module AmoroHAShardingFencing>
State 3: <LeaderRunOptimizerKeeper("n1") line 152, col 5 to line 161, col 70 of module AmoroHAShardingFencing>
17 states generated, 11 distinct states found, 5 states left on queue.
EXIT_CODE=12
==================================================================
CHECK: Inv_NoPermanentLeadershipRevocation (AmoroHAShardingFencing)
==================================================================
Error: Invariant Inv_NoPermanentLeadershipRevocation is violated.
Error: The behavior up to this point is:
State 1: <Initial predicate>
State 2: <AcquireLease("n1") line 85, col 5 to line 102, col 88 of module AmoroHAShardingFencing>
State 3: <ExpireLease line 106, col 5 to line 112, col 58 of module AmoroHAShardingFencing>
State 4: <LoseLeadershipOnRenewFail("n1") line 120, col 5 to line 130, col 72 of module AmoroHAShardingFencing>
44 states generated, 27 distinct states found, 17 states left on queue.
EXIT_CODE=12
==================================================================
CHECK: Inv_RetryBudgetEffective (AmoroDualTrackProcess)
==================================================================
Error: Invariant Inv_RetryBudgetEffective is violated.
Error: The behavior up to this point is:
State 1: <Initial predicate>
State 2: <OptEnterPlanningSelectSnapshot line 175, col 5 to line 180, col 67 of module AmoroDualTrackProcess>
State 3: <RegisterAndSubmitProcess line 85, col 5 to line 95, col 94 of module AmoroDualTrackProcess>
State 4: <EngineJobFails line 99, col 5 to line 107, col 94 of module AmoroDualTrackProcess>
9 states generated, 8 distinct states found, 2 states left on queue.
EXIT_CODE=12
==================================================================
CHECK: Inv_AtMostOneLiveEngineJob (AmoroDualTrackProcess)
==================================================================
Error: Invariant Inv_AtMostOneLiveEngineJob is violated.
Error: The behavior up to this point is:
State 1: <Initial predicate>
State 2: <RegisterAndSubmitProcess line 85, col 5 to line 95, col 94 of module AmoroDualTrackProcess>
State 3: <TransientUnknownPollStatus line 131, col 5 to line 140, col 94 of module AmoroDualTrackProcess>
State 4: <RegisterAndSubmitProcess line 85, col 5 to line 95, col 94 of module AmoroDualTrackProcess>
42 states generated, 25 distinct states found, 10 states left on queue.
EXIT_CODE=12
==================================================================
CHECK: Inv_BucketMigrationPreservesJob (AmoroDualTrackProcess)
==================================================================
Error: Invariant Inv_BucketMigrationPreservesJob is violated.
Error: The behavior up to this point is:
State 1: <Initial predicate>
State 2: <RegisterAndSubmitProcess line 85, col 5 to line 95, col 94 of module AmoroDualTrackProcess>
State 3: <BucketMigrateOutTableRemoved line 146, col 5 to line 160, col 98 of module AmoroDualTrackProcess>
20 states generated, 14 distinct states found, 6 states left on queue.
EXIT_CODE=12
==================================================================
CHECK: Inv_DualTrackSnapshotSafety (AmoroDualTrackProcess)
==================================================================
Error: Invariant Inv_DualTrackSnapshotSafety is violated.
Error: The behavior up to this point is:
State 1: <Initial predicate>
State 2: <OptEnterPlanningSelectSnapshot line 175, col 5 to line 180, col 67 of module AmoroDualTrackProcess>
State 3: <RunSnapshotExpiration line 214, col 5 to line 228, col 53 of module AmoroDualTrackProcess>
25 states generated, 17 distinct states found, 9 states left on queue.
EXIT_CODE=12
```

--------------------------- MODULE OptimizingTaskLifecycleAndQuota ---------------------------
(*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 * Formal Specification for Spec 009 (Hardened Post-Review Revision):
 *   Unified Optimizing Process & Multi-Task Lifecycle, Exact Quota Accounting,
 *   Independent Execution/Timeout Retry Budgets, Attempt & Shard-Epoch SQL Fencing,
 *   Stale-Owner Concurrent Write Rejection, Async Desired-State Cancel across all
 *   phases, Partial Commit & Replan-on-Recovery, Non-Vacuous Persisted OptimizingStatus
 *   Projection, Per-PID Fenced Commit Receipt + In-Flight Lake RPC, True Rollback
 *   Coherence, and Failover Takeover.
 *)

EXTENDS Integers, FiniteSets

CONSTANTS
    Tasks,            \* e.g. {1, 2, 3}
    MaxRetry,         \* e.g. 1 (execution failure retry budget)
    MaxTimeoutRetry,  \* e.g. 1 (bounded timeout/eviction retry budget)
    MaxEpoch,         \* e.g. 2 (shard migration epoch)
    MaxPid            \* e.g. 2 (bounded process generations)

MaxAttempt == MaxRetry + MaxTimeoutRetry + 1

VARIABLES
    shardEpoch,       \* Authoritative DB bucket_shard_epoch
    nodeEpoch,        \* Active node believed epoch
    staleOwnerEpoch,  \* 0 = none; >0 = displaced old owner still alive with old epoch (persists across takeover!)
    dbPhase,          \* Authoritative DB ControlPhase
    pendingUrgency,   \* BOOLEAN: whether IDLE/EVALUATING table has pending optimizing demand (projects to PENDING)
    optType,          \* "NONE" | "MINOR" | "FULL" (FULL => replanOnRecovery = TRUE; set only upon FinishPlanning)
    allowPartial,     \* BOOLEAN: partial commit enabled on active process
    dbStatusCode,     \* Persisted table_runtime.status_code (tested against ProjectedOptimizingStatus!)
    dbPid,            \* Authoritative DB active process_id (0 = none)
    nextPid,          \* Next monotonically allocated process id (1..MaxPid+1)
    pidProcStatus,    \* [1..MaxPid -> ProcStatuses] per-process persisted terminal/active status
    pidReceipt,       \* [1..MaxPid -> Receipts] per-process persisted CommitReceipt
    memAttached,      \* Local ManagedOptimizingProcess attached in memory (afterCommit-guarded)
    taskStatus,       \* [Tasks -> TaskStatuses]
    taskAttempt,      \* [Tasks -> 0..MaxAttempt] monotonic attempt_id persisted in DB
    taskRetry,        \* [Tasks -> 0..MaxRetry] persisted execution retry counter
    taskTimeoutRetry, \* [Tasks -> 0..MaxTimeoutRetry] persisted timeout retry counter
    workerAttempt,    \* [Tasks -> 0..MaxAttempt] remote optimizer attempt (0 = idle)
    inFlightQuota,    \* Local QuotaLedger exact count of SCHEDULED + ACKED tasks
    lakeRpcInFlight,  \* SUBSET (1..MaxPid): in-flight remote lakehouse commit RPCs (outside DB lock!)
    lakeCommitted,    \* [1..MaxPid -> BOOLEAN]: whether pid actually published to lakehouse storage
    cancelRequested,  \* Persisted cancel intent in table_lifecycle (survives failover!)
    txRollbackLeft    \* Bounded transient SQL tx rollback budget (0..1)

vars == <<
    shardEpoch, nodeEpoch, staleOwnerEpoch, dbPhase, pendingUrgency, optType,
    allowPartial, dbStatusCode, dbPid, nextPid, pidProcStatus, pidReceipt,
    memAttached, taskStatus, taskAttempt, taskRetry, taskTimeoutRetry,
    workerAttempt, inFlightQuota, lakeRpcInFlight, lakeCommitted,
    cancelRequested, txRollbackLeft
>>

Phases == {"IDLE", "EVALUATING", "PLANNING", "EXECUTING", "COMMITTING", "RECONCILING_COMMIT", "DRAINING"}
OptTypes == {"NONE", "MINOR", "FULL"}
ProcStatuses == {"NONE", "RUNNING", "SUCCESS", "FAILED", "CLOSED"}
TaskStatuses == {"NONE", "PLANNED", "SCHEDULED", "ACKED", "SUCCESS", "FAILED", "CANCELED"}
Receipts == {"NONE", "IN_FLIGHT", "COMMITTED", "SEALED"}
OptStatuses == {"IDLE", "PENDING", "PLANNING", "MINOR_OPTIMIZING", "FULL_OPTIMIZING", "COMMITTING"}

InFlightTasks(ts) == {t \in Tasks : ts[t] \in {"SCHEDULED", "ACKED"}}
ActiveTasks(ts)   == {t \in Tasks : ts[t] \in {"PLANNED", "SCHEDULED", "ACKED"}}
HasSuccessTask(ts) == \E t \in Tasks : ts[t] = "SUCCESS"
AllSuccessTasks(ts) == \A t \in Tasks : ts[t] = "SUCCESS"
IsOwned == (nodeEpoch = shardEpoch)

\* Authoritative unidirectional projection matching data-model.md Section 2.2
ProjectStatus(ph, ot, pend) ==
    CASE ph = "IDLE"               -> IF pend THEN "PENDING" ELSE "IDLE"
      [] ph = "EVALUATING"         -> IF pend THEN "PENDING" ELSE "IDLE"
      [] ph = "PLANNING"           -> "PLANNING"
      [] ph = "EXECUTING"          -> IF ot = "FULL" THEN "FULL_OPTIMIZING" ELSE "MINOR_OPTIMIZING"
      [] ph = "COMMITTING"         -> "COMMITTING"
      [] ph = "RECONCILING_COMMIT" -> "COMMITTING"
      [] ph = "DRAINING"           -> IF ot = "FULL" THEN "FULL_OPTIMIZING" ELSE "MINOR_OPTIMIZING"

BatchCancelUnfinished(ts) ==
    [t \in Tasks |-> IF ts[t] \in {"PLANNED", "SCHEDULED", "ACKED"} THEN "CANCELED" ELSE ts[t]]

FinalCommittedProcStatus(ts, canceled) ==
    IF AllSuccessTasks(ts) THEN "SUCCESS"
    ELSE IF canceled THEN "CLOSED"
    ELSE "FAILED"

-----------------------------------------------------------------------------
Init ==
    /\ shardEpoch = 1
    /\ nodeEpoch = 1
    /\ staleOwnerEpoch = 0
    /\ dbPhase = "IDLE"
    /\ pendingUrgency = FALSE
    /\ optType = "NONE"
    /\ allowPartial = FALSE
    /\ dbStatusCode = "IDLE"
    /\ dbPid = 0
    /\ nextPid = 1
    /\ pidProcStatus = [p \in 1..MaxPid |-> "NONE"]
    /\ pidReceipt = [p \in 1..MaxPid |-> "NONE"]
    /\ memAttached = FALSE
    /\ taskStatus = [t \in Tasks |-> "NONE"]
    /\ taskAttempt = [t \in Tasks |-> 0]
    /\ taskRetry = [t \in Tasks |-> 0]
    /\ taskTimeoutRetry = [t \in Tasks |-> 0]
    /\ workerAttempt = [t \in Tasks |-> 0]
    /\ inFlightQuota = 0
    /\ lakeRpcInFlight = {}
    /\ lakeCommitted = [p \in 1..MaxPid |-> FALSE]
    /\ cancelRequested = FALSE
    /\ txRollbackLeft = 1

-----------------------------------------------------------------------------
\* 1a. Evaluate IDLE table and detect optimizing demand -> IDLE(PENDING)
BeginEvaluating ==
    /\ IsOwned
    /\ dbPhase = "IDLE"
    /\ ~pendingUrgency
    /\ nextPid <= MaxPid
    /\ dbPhase' = "EVALUATING"
    /\ dbStatusCode' = ProjectStatus("EVALUATING", "NONE", pendingUrgency)
    /\ UNCHANGED <<shardEpoch, nodeEpoch, staleOwnerEpoch, pendingUrgency, optType,
                   allowPartial, dbPid, nextPid, pidProcStatus, pidReceipt,
                   memAttached, taskStatus, taskAttempt, taskRetry, taskTimeoutRetry,
                   workerAttempt, inFlightQuota, lakeRpcInFlight, lakeCommitted,
                   cancelRequested, txRollbackLeft>>

FinishEvaluatingPending ==
    /\ IsOwned
    /\ dbPhase = "EVALUATING"
    /\ dbPhase' = "IDLE"
    /\ pendingUrgency' = TRUE
    /\ dbStatusCode' = ProjectStatus("IDLE", "NONE", TRUE)
    /\ UNCHANGED <<shardEpoch, nodeEpoch, staleOwnerEpoch, optType, allowPartial,
                   dbPid, nextPid, pidProcStatus, pidReceipt, memAttached,
                   taskStatus, taskAttempt, taskRetry, taskTimeoutRetry,
                   workerAttempt, inFlightQuota, lakeRpcInFlight, lakeCommitted,
                   cancelRequested, txRollbackLeft>>

\* 1b. Start planning on a PENDING owned table (optType remains NONE until planning finishes!)
StartPlanning ==
    /\ IsOwned
    /\ dbPhase = "IDLE"
    /\ pendingUrgency
    /\ nextPid <= MaxPid
    /\ dbPhase' = "PLANNING"
    /\ optType' = "NONE"
    /\ allowPartial' = FALSE
    /\ dbStatusCode' = ProjectStatus("PLANNING", "NONE", pendingUrgency)
    /\ cancelRequested' = FALSE
    /\ UNCHANGED <<shardEpoch, nodeEpoch, staleOwnerEpoch, pendingUrgency, dbPid,
                   nextPid, pidProcStatus, pidReceipt, memAttached, taskStatus,
                   taskAttempt, taskRetry, taskTimeoutRetry, workerAttempt,
                   inFlightQuota, lakeRpcInFlight, lakeCommitted, txRollbackLeft>>

\* 2a. Planning completes with non-empty tasks -> EXECUTING (atomic tx + afterCommit attach)
FinishPlanning(ot, partial) ==
    /\ IsOwned
    /\ dbPhase = "PLANNING"
    /\ ~cancelRequested
    /\ nextPid <= MaxPid
    /\ ot \in {"MINOR", "FULL"}
    /\ partial \in BOOLEAN
    /\ dbPhase' = "EXECUTING"
    /\ pendingUrgency' = FALSE
    /\ optType' = ot
    /\ allowPartial' = partial
    /\ dbStatusCode' = ProjectStatus("EXECUTING", ot, FALSE)
    /\ dbPid' = nextPid
    /\ nextPid' = nextPid + 1
    /\ pidProcStatus' = [pidProcStatus EXCEPT ![nextPid] = "RUNNING"]
    /\ pidReceipt' = [pidReceipt EXCEPT ![nextPid] = "NONE"]
    /\ memAttached' = TRUE
    /\ taskStatus' = [t \in Tasks |-> "PLANNED"]
    /\ taskAttempt' = [t \in Tasks |-> 0]
    /\ taskRetry' = [t \in Tasks |-> 0]
    /\ taskTimeoutRetry' = [t \in Tasks |-> 0]
    /\ workerAttempt' = [t \in Tasks |-> 0]
    /\ inFlightQuota' = 0
    /\ UNCHANGED <<shardEpoch, nodeEpoch, staleOwnerEpoch, lakeRpcInFlight,
                   lakeCommitted, cancelRequested, txRollbackLeft>>

\* 2b. Planning aborts (empty tasks, ineligible, or async cancelRequested) -> IDLE
AbortOrCancelPlanning ==
    /\ IsOwned
    /\ dbPhase = "PLANNING"
    /\ dbPhase' = "IDLE"
    /\ pendingUrgency' = FALSE
    /\ optType' = "NONE"
    /\ allowPartial' = FALSE
    /\ dbStatusCode' = ProjectStatus("IDLE", "NONE", FALSE)
    /\ cancelRequested' = FALSE
    /\ UNCHANGED <<shardEpoch, nodeEpoch, staleOwnerEpoch, dbPid, nextPid,
                   pidProcStatus, pidReceipt, memAttached, taskStatus,
                   taskAttempt, taskRetry, taskTimeoutRetry, workerAttempt,
                   inFlightQuota, lakeRpcInFlight, lakeCommitted, txRollbackLeft>>

\* 3. Poll task: fenced by table_runtime shard_epoch lock + PLANNED status; afterCommit updates inFlightQuota
PollTask(t) ==
    /\ IsOwned
    /\ memAttached
    /\ dbPhase = "EXECUTING"
    /\ ~cancelRequested
    /\ taskStatus[t] = "PLANNED"
    /\ taskAttempt[t] < MaxAttempt
    /\ taskStatus' = [taskStatus EXCEPT ![t] = "SCHEDULED"]
    /\ taskAttempt' = [taskAttempt EXCEPT ![t] = @ + 1]
    /\ workerAttempt' = [workerAttempt EXCEPT ![t] = taskAttempt[t] + 1]
    /\ inFlightQuota' = inFlightQuota + 1
    /\ UNCHANGED <<shardEpoch, nodeEpoch, staleOwnerEpoch, dbPhase, pendingUrgency,
                   optType, allowPartial, dbStatusCode, dbPid, nextPid,
                   pidProcStatus, pidReceipt, memAttached, taskRetry,
                   taskTimeoutRetry, lakeRpcInFlight, lakeCommitted,
                   cancelRequested, txRollbackLeft>>

\* 4. Ack task: fenced by shard_epoch + SCHEDULED + attempt_id (inFlightQuota unchanged)
AckTask(t) ==
    /\ IsOwned
    /\ memAttached
    /\ dbPhase = "EXECUTING"
    /\ taskStatus[t] = "SCHEDULED"
    /\ workerAttempt[t] = taskAttempt[t]
    /\ taskStatus' = [taskStatus EXCEPT ![t] = "ACKED"]
    /\ UNCHANGED <<shardEpoch, nodeEpoch, staleOwnerEpoch, dbPhase, pendingUrgency,
                   optType, allowPartial, dbStatusCode, dbPid, nextPid,
                   pidProcStatus, pidReceipt, memAttached, taskAttempt, taskRetry,
                   taskTimeoutRetry, workerAttempt, inFlightQuota, lakeRpcInFlight,
                   lakeCommitted, cancelRequested, txRollbackLeft>>

\* 5. Complete task SUCCESS: fenced by shard_epoch + attempt_id; if all SUCCESS -> COMMITTING (or DRAINING if canceled & FULL/!allowPartial)
CompleteTaskSuccess(t) ==
    /\ IsOwned
    /\ memAttached
    /\ dbPhase = "EXECUTING"
    /\ taskStatus[t] = "ACKED"
    /\ workerAttempt[t] = taskAttempt[t]
    /\ LET nextTs == [taskStatus EXCEPT ![t] = "SUCCESS"]
           nextPh == IF AllSuccessTasks(nextTs)
                     THEN IF ~cancelRequested THEN "COMMITTING"
                          ELSE IF allowPartial /\ optType /= "FULL" THEN "COMMITTING"
                          ELSE "DRAINING"
                     ELSE dbPhase
       IN /\ taskStatus' = nextTs
          /\ workerAttempt' = [workerAttempt EXCEPT ![t] = 0]
          /\ inFlightQuota' = inFlightQuota - 1
          /\ dbPhase' = nextPh
          /\ dbStatusCode' = ProjectStatus(nextPh, optType, pendingUrgency)
    /\ UNCHANGED <<shardEpoch, nodeEpoch, staleOwnerEpoch, pendingUrgency, optType,
                   allowPartial, dbPid, nextPid, pidProcStatus, pidReceipt,
                   memAttached, taskAttempt, taskRetry, taskTimeoutRetry,
                   lakeRpcInFlight, lakeCommitted, cancelRequested, txRollbackLeft>>

\* 6. Complete task FAILED: independent execution retry budget (taskRetry < MaxRetry);
\*    on exhaustion -> partial commit (batch-cancels sibling tasks!) or DRAINING
CompleteTaskFail(t) ==
    /\ IsOwned
    /\ memAttached
    /\ dbPhase = "EXECUTING"
    /\ taskStatus[t] = "ACKED"
    /\ workerAttempt[t] = taskAttempt[t]
    /\ workerAttempt' = [workerAttempt EXCEPT ![t] = 0]
    /\ IF taskRetry[t] < MaxRetry /\ ~cancelRequested
       THEN /\ taskStatus' = [taskStatus EXCEPT ![t] = "PLANNED"]
            /\ taskRetry' = [taskRetry EXCEPT ![t] = @ + 1]
            /\ inFlightQuota' = inFlightQuota - 1
            /\ dbPhase' = "EXECUTING"
            /\ dbStatusCode' = ProjectStatus("EXECUTING", optType, pendingUrgency)
       ELSE LET failedTs == [taskStatus EXCEPT ![t] = "FAILED"]
                canPartial == allowPartial /\ optType /= "FULL" /\ HasSuccessTask(failedTs)
            IN IF canPartial
               THEN /\ taskStatus' = BatchCancelUnfinished(failedTs)
                    /\ inFlightQuota' = 0
                    /\ dbPhase' = "COMMITTING"
                    /\ dbStatusCode' = ProjectStatus("COMMITTING", optType, pendingUrgency)
                    /\ UNCHANGED taskRetry
               ELSE /\ taskStatus' = failedTs
                    /\ inFlightQuota' = inFlightQuota - 1
                    /\ dbPhase' = "DRAINING"
                    /\ dbStatusCode' = ProjectStatus("DRAINING", optType, pendingUrgency)
                    /\ UNCHANGED taskRetry
    /\ UNCHANGED <<shardEpoch, nodeEpoch, staleOwnerEpoch, pendingUrgency, optType,
                   allowPartial, dbPid, nextPid, pidProcStatus, pidReceipt,
                   memAttached, taskAttempt, taskTimeoutRetry, lakeRpcInFlight,
                   lakeCommitted, cancelRequested, txRollbackLeft>>

\* 7. Timeout / Eviction / Stale-thread reset:
\*    - Independent bounded timeout retry budget (taskTimeoutRetry < MaxTimeoutRetry)
\*    - MUST decrement inFlightQuota atomically via afterCommit!
\*    - On budget exhaustion, calls failTimedOutTaskFenced -> FAILED -> partial commit or DRAINING
TimeoutResetOrFailTask(t) ==
    /\ IsOwned
    /\ memAttached
    /\ dbPhase = "EXECUTING"
    /\ taskStatus[t] \in {"SCHEDULED", "ACKED"}
    /\ IF taskTimeoutRetry[t] < MaxTimeoutRetry /\ ~cancelRequested
       THEN /\ taskStatus' = [taskStatus EXCEPT ![t] = "PLANNED"]
            /\ taskTimeoutRetry' = [taskTimeoutRetry EXCEPT ![t] = @ + 1]
            /\ inFlightQuota' = inFlightQuota - 1
            /\ dbPhase' = "EXECUTING"
            /\ dbStatusCode' = ProjectStatus("EXECUTING", optType, pendingUrgency)
       ELSE LET failedTs == [taskStatus EXCEPT ![t] = "FAILED"]
                canPartial == allowPartial /\ optType /= "FULL" /\ HasSuccessTask(failedTs)
            IN IF canPartial
               THEN /\ taskStatus' = BatchCancelUnfinished(failedTs)
                    /\ inFlightQuota' = 0
                    /\ dbPhase' = "COMMITTING"
                    /\ dbStatusCode' = ProjectStatus("COMMITTING", optType, pendingUrgency)
                    /\ UNCHANGED taskTimeoutRetry
               ELSE /\ taskStatus' = failedTs
                    /\ inFlightQuota' = inFlightQuota - 1
                    /\ dbPhase' = "DRAINING"
                    /\ dbStatusCode' = ProjectStatus("DRAINING", optType, pendingUrgency)
                    /\ UNCHANGED taskTimeoutRetry
    /\ UNCHANGED <<shardEpoch, nodeEpoch, staleOwnerEpoch, pendingUrgency, optType,
                   allowPartial, dbPid, nextPid, pidProcStatus, pidReceipt,
                   memAttached, taskAttempt, taskRetry, workerAttempt,
                   lakeRpcInFlight, lakeCommitted, cancelRequested, txRollbackLeft>>

\* 8. Stale worker late report (attempt mismatch or task/phase no longer active): silently absorbed
StaleWorkerLateReport(t) ==
    /\ workerAttempt[t] > 0
    /\ (workerAttempt[t] /= taskAttempt[t] \/ dbPhase /= "EXECUTING" \/ taskStatus[t] \notin {"SCHEDULED", "ACKED"})
    /\ workerAttempt' = [workerAttempt EXCEPT ![t] = 0]
    /\ UNCHANGED <<shardEpoch, nodeEpoch, staleOwnerEpoch, dbPhase, pendingUrgency,
                   optType, allowPartial, dbStatusCode, dbPid, nextPid,
                   pidProcStatus, pidReceipt, memAttached, taskStatus,
                   taskAttempt, taskRetry, taskTimeoutRetry, inFlightQuota,
                   lakeRpcInFlight, lakeCommitted, cancelRequested, txRollbackLeft>>

\* 9a. Asynchronous desired-state cancel (user cancel / config ineligible) across ALL active phases!
RequestUserCancel ==
    /\ dbPhase \in {"PLANNING", "EXECUTING", "COMMITTING", "RECONCILING_COMMIT"}
    /\ ~cancelRequested
    /\ cancelRequested' = TRUE
    /\ UNCHANGED <<shardEpoch, nodeEpoch, staleOwnerEpoch, dbPhase, pendingUrgency,
                   optType, allowPartial, dbStatusCode, dbPid, nextPid,
                   pidProcStatus, pidReceipt, memAttached, taskStatus,
                   taskAttempt, taskRetry, taskTimeoutRetry, workerAttempt,
                   inFlightQuota, lakeRpcInFlight, lakeCommitted, txRollbackLeft>>

\* 9b. Mailbox reconciles desired cancel during EXECUTING
ReconcileCancelExecuting ==
    /\ IsOwned
    /\ memAttached
    /\ dbPhase = "EXECUTING"
    /\ cancelRequested
    /\ IF allowPartial /\ optType /= "FULL" /\ HasSuccessTask(taskStatus)
       THEN /\ taskStatus' = BatchCancelUnfinished(taskStatus)
            /\ inFlightQuota' = 0
            /\ dbPhase' = "COMMITTING"
            /\ dbStatusCode' = ProjectStatus("COMMITTING", optType, pendingUrgency)
       ELSE /\ dbPhase' = "DRAINING"
            /\ dbStatusCode' = ProjectStatus("DRAINING", optType, pendingUrgency)
            /\ UNCHANGED <<taskStatus, inFlightQuota>>
    /\ UNCHANGED <<shardEpoch, nodeEpoch, staleOwnerEpoch, pendingUrgency, optType,
                   allowPartial, dbPid, nextPid, pidProcStatus, pidReceipt,
                   memAttached, taskAttempt, taskRetry, taskTimeoutRetry,
                   workerAttempt, lakeRpcInFlight, lakeCommitted,
                   cancelRequested, txRollbackLeft>>

\* 9c. Mailbox reconciles desired cancel during COMMITTING BEFORE CommitReceipt IN_FLIGHT is written:
\*     FULL (replanOnRecovery) or !allowPartial ALWAYS aborts into DRAINING (never launches lake commit!)
ReconcileCancelBeforeCommit ==
    /\ IsOwned
    /\ memAttached
    /\ dbPhase = "COMMITTING"
    /\ pidReceipt[dbPid] = "NONE"
    /\ cancelRequested
    /\ (optType = "FULL" \/ ~allowPartial)
    /\ dbPhase' = "DRAINING"
    /\ dbStatusCode' = ProjectStatus("DRAINING", optType, pendingUrgency)
    /\ UNCHANGED <<shardEpoch, nodeEpoch, staleOwnerEpoch, pendingUrgency, optType,
                   allowPartial, dbPid, nextPid, pidProcStatus, pidReceipt,
                   memAttached, taskStatus, taskAttempt, taskRetry, taskTimeoutRetry,
                   workerAttempt, inFlightQuota, lakeRpcInFlight, lakeCommitted,
                   cancelRequested, txRollbackLeft>>

\* 10. Drain and close process: single batch fenced SQL cancels unfinished tasks, seals FULL receipt, afterCommit detaches
DrainAndCloseProcess ==
    /\ IsOwned
    /\ dbPhase = "DRAINING"
    /\ taskStatus' = BatchCancelUnfinished(taskStatus)
    /\ pidReceipt' = IF optType = "FULL"
                     THEN [pidReceipt EXCEPT ![dbPid] = "SEALED"]
                     ELSE pidReceipt
    /\ pidProcStatus' = [pidProcStatus EXCEPT ![dbPid] = IF cancelRequested \/ optType = "FULL" THEN "CLOSED" ELSE "FAILED"]
    /\ dbPid' = 0
    /\ dbPhase' = "IDLE"
    /\ pendingUrgency' = FALSE
    /\ optType' = "NONE"
    /\ allowPartial' = FALSE
    /\ dbStatusCode' = ProjectStatus("IDLE", "NONE", FALSE)
    /\ memAttached' = FALSE
    /\ inFlightQuota' = 0
    /\ cancelRequested' = FALSE
    /\ UNCHANGED <<shardEpoch, nodeEpoch, staleOwnerEpoch, nextPid, taskAttempt,
                   taskRetry, taskTimeoutRetry, workerAttempt, lakeRpcInFlight,
                   lakeCommitted, txRollbackLeft>>

\* 11. Begin fenced commit: short DB tx writes IN_FLIGHT CommitReceipt & releases DB lock; launches async lake RPC
BeginFencedCommit ==
    /\ IsOwned
    /\ memAttached
    /\ dbPhase = "COMMITTING"
    /\ pidReceipt[dbPid] = "NONE"
    /\ ~(cancelRequested /\ (optType = "FULL" \/ ~allowPartial))
    /\ HasSuccessTask(taskStatus)
    /\ ActiveTasks(taskStatus) = {}
    /\ pidReceipt' = [pidReceipt EXCEPT ![dbPid] = "IN_FLIGHT"]
    /\ lakeRpcInFlight' = lakeRpcInFlight \union {dbPid}
    /\ UNCHANGED <<shardEpoch, nodeEpoch, staleOwnerEpoch, dbPhase, pendingUrgency,
                   optType, allowPartial, dbStatusCode, dbPid, nextPid,
                   pidProcStatus, memAttached, taskStatus, taskAttempt, taskRetry,
                   taskTimeoutRetry, workerAttempt, inFlightQuota, lakeCommitted,
                   cancelRequested, txRollbackLeft>>

\* 12a. In-flight remote lakehouse commit RPC lands (may even land AFTER shard migration!):
\*      Storage-level fence / commit-token allows publication ONLY while receipt is IN_FLIGHT;
\*      if already SEALED by failover reconciler, storage rejects the stale RPC!
DeliverLakeCommitRpc(p) ==
    /\ p \in lakeRpcInFlight
    /\ lakeRpcInFlight' = lakeRpcInFlight \ {p}
    /\ lakeCommitted' = IF pidReceipt[p] = "IN_FLIGHT"
                        THEN [lakeCommitted EXCEPT ![p] = TRUE]
                        ELSE lakeCommitted
    /\ UNCHANGED <<shardEpoch, nodeEpoch, staleOwnerEpoch, dbPhase, pendingUrgency,
                   optType, allowPartial, dbStatusCode, dbPid, nextPid,
                   pidProcStatus, pidReceipt, memAttached, taskStatus,
                   taskAttempt, taskRetry, taskTimeoutRetry, workerAttempt,
                   inFlightQuota, cancelRequested, txRollbackLeft>>

\* 12b. Remote lakehouse commit encounters timeout / crash / network error -> enters RECONCILING_COMMIT
EnterCommitReconciling ==
    /\ IsOwned
    /\ dbPhase = "COMMITTING"
    /\ pidReceipt[dbPid] = "IN_FLIGHT"
    /\ dbPhase' = "RECONCILING_COMMIT"
    /\ dbStatusCode' = ProjectStatus("RECONCILING_COMMIT", optType, pendingUrgency)
    /\ UNCHANGED <<shardEpoch, nodeEpoch, staleOwnerEpoch, pendingUrgency, optType,
                   allowPartial, dbPid, nextPid, pidProcStatus, pidReceipt,
                   memAttached, taskStatus, taskAttempt, taskRetry, taskTimeoutRetry,
                   workerAttempt, inFlightQuota, lakeRpcInFlight, lakeCommitted,
                   cancelRequested, txRollbackLeft>>

\* 13a. Commit completion SQL succeeds -> afterCommit atomically detaches memory & clears quota
FinishCommitSuccess ==
    /\ IsOwned
    /\ memAttached
    /\ dbPhase = "COMMITTING"
    /\ pidReceipt[dbPid] = "IN_FLIGHT"
    /\ lakeCommitted[dbPid]
    /\ pidReceipt' = [pidReceipt EXCEPT ![dbPid] = "COMMITTED"]
    /\ pidProcStatus' = [pidProcStatus EXCEPT ![dbPid] = FinalCommittedProcStatus(taskStatus, cancelRequested)]
    /\ dbPid' = 0
    /\ dbPhase' = "IDLE"
    /\ pendingUrgency' = FALSE
    /\ optType' = "NONE"
    /\ allowPartial' = FALSE
    /\ dbStatusCode' = ProjectStatus("IDLE", "NONE", FALSE)
    /\ memAttached' = FALSE
    /\ inFlightQuota' = 0
    /\ cancelRequested' = FALSE
    /\ UNCHANGED <<shardEpoch, nodeEpoch, staleOwnerEpoch, nextPid, taskStatus,
                   taskAttempt, taskRetry, taskTimeoutRetry, workerAttempt,
                   lakeRpcInFlight, lakeCommitted, txRollbackLeft>>

\* 13b. True SQL transaction rollback during commit completion:
\*      DB dbPhase STAYS "COMMITTING", memAttached STAYS TRUE (afterCommit does NOT fire!),
\*      allowing subsequent FinishCommitSuccess or EnterCommitReconciling to converge cleanly!
CommitPersistenceRollback ==
    /\ IsOwned
    /\ memAttached
    /\ dbPhase = "COMMITTING"
    /\ pidReceipt[dbPid] = "IN_FLIGHT"
    /\ lakeCommitted[dbPid]
    /\ txRollbackLeft > 0
    /\ txRollbackLeft' = txRollbackLeft - 1
    /\ UNCHANGED <<shardEpoch, nodeEpoch, staleOwnerEpoch, dbPhase, pendingUrgency,
                   optType, allowPartial, dbStatusCode, dbPid, nextPid,
                   pidProcStatus, pidReceipt, memAttached, taskStatus,
                   taskAttempt, taskRetry, taskTimeoutRetry, workerAttempt,
                   inFlightQuota, lakeRpcInFlight, lakeCommitted, cancelRequested>>

\* 14. Reconcile commit via idempotent CommitPublicationProbe:
\*     - If lakeCommitted[dbPid] = TRUE -> converge to COMMITTED + IDLE
\*     - If lakeCommitted[dbPid] = FALSE -> SEAL receipt (fencing any late RPC) + CLOSED + IDLE
ReconcileCommitProbe ==
    /\ IsOwned
    /\ dbPhase = "RECONCILING_COMMIT"
    /\ pidReceipt[dbPid] = "IN_FLIGHT"
    /\ IF lakeCommitted[dbPid]
       THEN /\ pidReceipt' = [pidReceipt EXCEPT ![dbPid] = "COMMITTED"]
            /\ pidProcStatus' = [pidProcStatus EXCEPT ![dbPid] = FinalCommittedProcStatus(taskStatus, cancelRequested)]
       ELSE /\ pidReceipt' = [pidReceipt EXCEPT ![dbPid] = "SEALED"]
            /\ pidProcStatus' = [pidProcStatus EXCEPT ![dbPid] = "CLOSED"]
    /\ dbPid' = 0
    /\ dbPhase' = "IDLE"
    /\ pendingUrgency' = FALSE
    /\ optType' = "NONE"
    /\ allowPartial' = FALSE
    /\ dbStatusCode' = ProjectStatus("IDLE", "NONE", FALSE)
    /\ memAttached' = FALSE
    /\ inFlightQuota' = 0
    /\ cancelRequested' = FALSE
    /\ UNCHANGED <<shardEpoch, nodeEpoch, staleOwnerEpoch, nextPid, taskStatus,
                   taskAttempt, taskRetry, taskTimeoutRetry, workerAttempt,
                   lakeRpcInFlight, lakeCommitted, txRollbackLeft>>

\* 15a. Shard migration bumps authoritative shardEpoch -> old owner becomes staleOwnerEpoch (alive across takeover!)
ShardMigrate ==
    /\ shardEpoch < MaxEpoch
    /\ shardEpoch' = shardEpoch + 1
    /\ staleOwnerEpoch' = nodeEpoch
    /\ UNCHANGED <<nodeEpoch, dbPhase, pendingUrgency, optType, allowPartial,
                   dbStatusCode, dbPid, nextPid, pidProcStatus, pidReceipt,
                   memAttached, taskStatus, taskAttempt, taskRetry, taskTimeoutRetry,
                   workerAttempt, inFlightQuota, lakeRpcInFlight, lakeCommitted,
                   cancelRequested, txRollbackLeft>>

\* 15b. Displaced stale owner attempts a fenced task/commit SQL write (BOTH before AND after NewOwnerTakeover!):
\*      Locks table_runtime with WHERE shard_epoch = staleOwnerEpoch -> 0 rows -> rejected & old owner detaches!
StaleOwnerAttemptWrite ==
    /\ staleOwnerEpoch > 0
    /\ staleOwnerEpoch < shardEpoch
    /\ staleOwnerEpoch' = 0
    /\ UNCHANGED <<shardEpoch, nodeEpoch, dbPhase, pendingUrgency, optType,
                   allowPartial, dbStatusCode, dbPid, nextPid, pidProcStatus,
                   pidReceipt, memAttached, taskStatus, taskAttempt, taskRetry,
                   taskTimeoutRetry, workerAttempt, inFlightQuota, lakeRpcInFlight,
                   lakeCommitted, cancelRequested, txRollbackLeft>>

\* 15c. New shard owner adopts table: aligns epoch, recomputes exact inFlightQuota from DB,
\*      resets interrupted EVALUATING/PLANNING to IDLE, enforces replanOnRecovery for FULL,
\*      and routes IN_FLIGHT commits directly to RECONCILING_COMMIT!
NewOwnerTakeover ==
    /\ nodeEpoch < shardEpoch
    /\ nodeEpoch' = shardEpoch
    /\ IF dbPhase \in {"EVALUATING", "PLANNING"}
       THEN /\ dbPhase' = "IDLE"
            /\ pendingUrgency' = FALSE
            /\ optType' = "NONE"
            /\ allowPartial' = FALSE
            /\ dbStatusCode' = ProjectStatus("IDLE", "NONE", FALSE)
            /\ memAttached' = FALSE
            /\ inFlightQuota' = 0
            /\ cancelRequested' = FALSE
       ELSE IF dbPhase = "COMMITTING" /\ pidReceipt[dbPid] = "IN_FLIGHT"
       THEN /\ dbPhase' = "RECONCILING_COMMIT"
            /\ dbStatusCode' = ProjectStatus("RECONCILING_COMMIT", optType, pendingUrgency)
            /\ memAttached' = (dbPid > 0)
            /\ inFlightQuota' = Cardinality(InFlightTasks(taskStatus))
            /\ UNCHANGED <<pendingUrgency, optType, allowPartial, cancelRequested>>
       ELSE IF optType = "FULL" /\ dbPhase \in {"EXECUTING", "COMMITTING"} /\ pidReceipt[dbPid] = "NONE"
       THEN /\ dbPhase' = "DRAINING"
            /\ dbStatusCode' = ProjectStatus("DRAINING", optType, pendingUrgency)
            /\ memAttached' = (dbPid > 0)
            /\ inFlightQuota' = Cardinality(InFlightTasks(taskStatus))
            /\ UNCHANGED <<pendingUrgency, optType, allowPartial, cancelRequested>>
       ELSE /\ memAttached' = (dbPid > 0)
            /\ inFlightQuota' = Cardinality(InFlightTasks(taskStatus))
            /\ UNCHANGED <<dbPhase, pendingUrgency, optType, allowPartial, dbStatusCode, cancelRequested>>
    /\ UNCHANGED <<shardEpoch, staleOwnerEpoch, dbPid, nextPid, pidProcStatus,
                   pidReceipt, taskStatus, taskAttempt, taskRetry, taskTimeoutRetry,
                   workerAttempt, lakeRpcInFlight, lakeCommitted, txRollbackLeft>>

\* 16. Terminal quiescence ONLY when bounded MaxPid cycles finished and table is completely IDLE
QuiescentDone ==
    /\ IsOwned
    /\ staleOwnerEpoch = 0
    /\ dbPhase = "IDLE"
    /\ ~pendingUrgency
    /\ nextPid > MaxPid
    /\ lakeRpcInFlight = {}
    /\ \A t \in Tasks : workerAttempt[t] = 0
    /\ UNCHANGED vars

-----------------------------------------------------------------------------
Next ==
    \/ BeginEvaluating
    \/ FinishEvaluatingPending
    \/ StartPlanning
    \/ \E ot \in {"MINOR", "FULL"}, partial \in BOOLEAN : FinishPlanning(ot, partial)
    \/ AbortOrCancelPlanning
    \/ \E t \in Tasks : PollTask(t)
    \/ \E t \in Tasks : AckTask(t)
    \/ \E t \in Tasks : CompleteTaskSuccess(t)
    \/ \E t \in Tasks : CompleteTaskFail(t)
    \/ \E t \in Tasks : TimeoutResetOrFailTask(t)
    \/ \E t \in Tasks : StaleWorkerLateReport(t)
    \/ RequestUserCancel
    \/ ReconcileCancelExecuting
    \/ ReconcileCancelBeforeCommit
    \/ DrainAndCloseProcess
    \/ BeginFencedCommit
    \/ \E p \in 1..MaxPid : DeliverLakeCommitRpc(p)
    \/ EnterCommitReconciling
    \/ FinishCommitSuccess
    \/ CommitPersistenceRollback
    \/ ReconcileCommitProbe
    \/ ShardMigrate
    \/ StaleOwnerAttemptWrite
    \/ NewOwnerTakeover
    \/ QuiescentDone

Fairness ==
    /\ WF_vars(FinishEvaluatingPending)
    /\ WF_vars((\E ot \in {"MINOR", "FULL"}, partial \in BOOLEAN : FinishPlanning(ot, partial)) \/ AbortOrCancelPlanning)
    /\ \A t \in Tasks : WF_vars(PollTask(t) \/ AckTask(t) \/ CompleteTaskSuccess(t) \/ CompleteTaskFail(t) \/ TimeoutResetOrFailTask(t))
    /\ WF_vars(ReconcileCancelExecuting)
    /\ WF_vars(ReconcileCancelBeforeCommit)
    /\ WF_vars(DrainAndCloseProcess)
    /\ WF_vars(BeginFencedCommit)
    /\ \A p \in 1..MaxPid : WF_vars(DeliverLakeCommitRpc(p))
    /\ WF_vars(FinishCommitSuccess \/ EnterCommitReconciling)
    /\ WF_vars(ReconcileCommitProbe)
    /\ WF_vars(NewOwnerTakeover)

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
\* ==================== SAFETY INVARIANTS ====================

Inv_TypeOK ==
    /\ shardEpoch \in 1..MaxEpoch
    /\ nodeEpoch \in 1..MaxEpoch
    /\ nodeEpoch <= shardEpoch
    /\ staleOwnerEpoch \in 0..MaxEpoch
    /\ staleOwnerEpoch < shardEpoch \/ staleOwnerEpoch = 0
    /\ dbPhase \in Phases
    /\ pendingUrgency \in BOOLEAN
    /\ optType \in OptTypes
    /\ allowPartial \in BOOLEAN
    /\ dbStatusCode \in OptStatuses
    /\ dbPid \in 0..MaxPid
    /\ nextPid \in 1..(MaxPid + 1)
    /\ pidProcStatus \in [1..MaxPid -> ProcStatuses]
    /\ pidReceipt \in [1..MaxPid -> Receipts]
    /\ memAttached \in BOOLEAN
    /\ taskStatus \in [Tasks -> TaskStatuses]
    /\ taskAttempt \in [Tasks -> 0..MaxAttempt]
    /\ taskRetry \in [Tasks -> 0..MaxRetry]
    /\ taskTimeoutRetry \in [Tasks -> 0..MaxTimeoutRetry]
    /\ workerAttempt \in [Tasks -> 0..MaxAttempt]
    /\ inFlightQuota \in 0..Cardinality(Tasks)
    /\ lakeRpcInFlight \subseteq (1..MaxPid)
    /\ lakeCommitted \in [1..MaxPid -> BOOLEAN]
    /\ cancelRequested \in BOOLEAN
    /\ txRollbackLeft \in 0..1

\* S1: Exact Quota Accounting (kills optimizingTasksMap leak across all transitions & takeovers)
Inv_ExactQuotaAccounting ==
    IsOwned =>
        (inFlightQuota = IF memAttached THEN Cardinality(InFlightTasks(taskStatus)) ELSE 0)

\* S2: Non-Vacuous Persisted OptimizingStatus Projection Consistency (tests persisted dbStatusCode!)
Inv_OptimizingStatusExactProjection ==
    dbStatusCode = ProjectStatus(dbPhase, optType, pendingUrgency)

\* S3: Non-Vacuous Per-PID Zero Ghost Commit (holds across all historical & active PIDs!)
Inv_ZeroGhostCommit ==
    \A p \in 1..MaxPid :
        /\ (pidReceipt[p] = "SEALED" => ~lakeCommitted[p])
        /\ (lakeCommitted[p] => pidReceipt[p] \in {"IN_FLIGHT", "COMMITTED"})
        /\ (dbPhase = "DRAINING" /\ dbPid = p => ~lakeCommitted[p])

\* S4: Zero Orphan Active/In-Flight Task outside EXECUTING/DRAINING
Inv_ZeroOrphanActiveTask ==
    /\ (dbPhase \in {"IDLE", "EVALUATING", "PLANNING", "COMMITTING", "RECONCILING_COMMIT"}) =>
        (InFlightTasks(taskStatus) = {})
    /\ (dbPhase \in {"COMMITTING", "RECONCILING_COMMIT"}) => (ActiveTasks(taskStatus) = {})

\* S5: Partial Commit & Replan-on-Recovery Soundness (allows cancel after IN_FLIGHT already started, resolved by probe)
Inv_PartialCommitSoundness ==
    /\ (dbPhase \in {"COMMITTING", "RECONCILING_COMMIT"}) => HasSuccessTask(taskStatus)
    /\ (dbPhase = "COMMITTING" /\ optType = "FULL" /\ pidReceipt[dbPid] = "IN_FLIGHT") =>
        AllSuccessTasks(taskStatus)

\* S6: Exact Memory-DB Coherence (afterCommit barrier; survives CommitPersistenceRollback!)
Inv_CommitMemoryDbCoherence ==
    IsOwned =>
        (/\ (memAttached <=> (dbPid > 0))
         /\ (dbPhase \in {"EXECUTING", "COMMITTING", "RECONCILING_COMMIT", "DRAINING"} => (dbPid > 0 /\ memAttached))
         /\ (dbPhase \in {"IDLE", "EVALUATING", "PLANNING"} => (dbPid = 0 /\ ~memAttached)))

\* S7: Monotonic Attempt Safety (worker can never hold an attempt newer than persisted taskAttempt)
Inv_AttemptMonotonicity ==
    \A t \in Tasks : workerAttempt[t] <= taskAttempt[t]

-----------------------------------------------------------------------------
\* ==================== TEMPORAL LIVENESS ====================

\* L1: Every active / evaluating / planning / committing / reconciling / draining table converges to IDLE
Prop_EventuallyConvergesToIdle ==
    [](dbPhase /= "IDLE" => <>(dbPhase = "IDLE" /\ inFlightQuota = 0 /\ ~memAttached))

=============================================================================

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

--------------------- MODULE AmoroOptimizingStateMachine ---------------------
(***************************************************************************)
(* Formal TLA+ Specification of Apache Amoro (amoro-ams, dev branch)       *)
(* Domain A: Self-Optimizing Core State Machine                            *)
(*   TableRuntime x OptimizingQueue x TableOptimizingProcess x TaskRuntime *)
(*   x NestedSqlSession x OptimizingCommitGuard x TableBlocker             *)
(*                                                                         *)
(* Mode = "DEV_AS_BUILT" : Faithfully models current dev branch semantics, *)
(*                         reproducing 6 critical Safety/Liveness bugs.    *)
(* Mode = "TARGET_FIXED" : Enforces single-writer fenced transitions,      *)
(*                         post-commit visibility, status==RUNNING commit  *)
(*                         guard, resolvable CommitGuard, and Blocker CAS. *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, TLC

CONSTANTS
    MaxPid,     \* Upper bound on processId for bounded model checking (e.g., 2)
    Mode        \* "DEV_AS_BUILT" or "TARGET_FIXED"

ASSUME Mode \in {"DEV_AS_BUILT", "TARGET_FIXED"}
ASSUME MaxPid \in Nat /\ MaxPid >= 1

Pids == 1..MaxPid
TableStatuses == {"IDLE", "PENDING", "PLANNING", "OPTIMIZING", "COMMITTING"}
ProcStatuses  == {"NONE", "RUNNING", "SUCCESS", "FAILED", "CLOSED"}
TaskStatuses  == {"NONE", "PLANNED", "SCHEDULED", "ACKED", "SUCCESS", "FAILED", "CANCELED"}

VARIABLES
    dbTableStatus,          \* table_runtime.status_code in DB
    memTableStatus,         \* DefaultTableRuntimeStore.meta.statusCode in JVM
    dbProcessOwner,         \* table_runtime_state["process_id"] (0 or pid)
    memProcessAttached,     \* DefaultTableRuntime.optimizingProcess (0 or pid)
    inScheduler,            \* Membership in SchedulingPolicy.tableRuntimeMap
    inPlanning,             \* Membership in OptimizingQueue.planningTables
    inTableQueue,           \* Process currently in OptimizingQueue.tableQueue (0 or pid)
    pendingRecovery,        \* Membership in OptimizingQueue.pendingRecoveries
    procStatus,             \* [Pids -> ProcStatuses] (table_process.status)
    procDetached,           \* [Pids -> BOOLEAN] (TableOptimizingProcess.detached)
    procHasCommitted,       \* [Pids -> BOOLEAN] (TableOptimizingProcess.hasCommitted)
    procHasFinishTime,      \* [Pids -> BOOLEAN] (table_process.finish_time > 0)
    everClosedPids,         \* History variable: Pids that reached CLOSED/CANCELED
    lakeCommittedPids,      \* Subset of Pids committed to Lakehouse storage
    commitLatchedPid,       \* OptimizingCommitExecutor local ref read before process.lock
    commitGuard,            \* OptimizingCommitGuard: 0, +pid (unresolved), -pid (sealed)
    taskStatus,             \* [Pids -> TaskStatuses]
    inTaskQueue,            \* [Pids -> BOOLEAN] (TableOptimizingProcess.taskQueue)
    blockerActive,          \* Active TableBlocker(OPTIMIZE) lease in DB
    replanMode,             \* [Pids -> BOOLEAN] (TRUE = Paimon PK FULL guarded path)
    nextPid                 \* Monotonic Snowflake processId allocator (1..MaxPid+1)

vars == <<
    dbTableStatus, memTableStatus, dbProcessOwner, memProcessAttached,
    inScheduler, inPlanning, inTableQueue, pendingRecovery,
    procStatus, procDetached, procHasCommitted, procHasFinishTime,
    everClosedPids, lakeCommittedPids, commitLatchedPid, commitGuard,
    taskStatus, inTaskQueue, blockerActive, replanMode, nextPid
>>

-----------------------------------------------------------------------------
(* Type Invariant *)
TypeOK ==
    /\ dbTableStatus \in TableStatuses
    /\ memTableStatus \in TableStatuses
    /\ dbProcessOwner \in {0} \cup Pids
    /\ memProcessAttached \in {0} \cup Pids
    /\ inScheduler \in BOOLEAN
    /\ inPlanning \in BOOLEAN
    /\ inTableQueue \in {0} \cup Pids
    /\ pendingRecovery \in BOOLEAN
    /\ procStatus \in [Pids -> ProcStatuses]
    /\ procDetached \in [Pids -> BOOLEAN]
    /\ procHasCommitted \in [Pids -> BOOLEAN]
    /\ procHasFinishTime \in [Pids -> BOOLEAN]
    /\ everClosedPids \subseteq Pids
    /\ lakeCommittedPids \subseteq Pids
    /\ commitLatchedPid \in {0} \cup Pids
    /\ commitGuard \in (-MaxPid)..MaxPid
    /\ taskStatus \in [Pids -> TaskStatuses]
    /\ inTaskQueue \in [Pids -> BOOLEAN]
    /\ blockerActive \in BOOLEAN
    /\ replanMode \in [Pids -> BOOLEAN]
    /\ nextPid \in 1..(MaxPid + 1)

Init ==
    /\ dbTableStatus = "IDLE"
    /\ memTableStatus = "IDLE"
    /\ dbProcessOwner = 0
    /\ memProcessAttached = 0
    /\ inScheduler = FALSE
    /\ inPlanning = FALSE
    /\ inTableQueue = 0
    /\ pendingRecovery = FALSE
    /\ procStatus = [p \in Pids |-> "NONE"]
    /\ procDetached = [p \in Pids |-> FALSE]
    /\ procHasCommitted = [p \in Pids |-> FALSE]
    /\ procHasFinishTime = [p \in Pids |-> FALSE]
    /\ everClosedPids = {}
    /\ lakeCommittedPids = {}
    /\ commitLatchedPid = 0
    /\ commitGuard = 0
    /\ taskStatus = [p \in Pids |-> "NONE"]
    /\ inTaskQueue = [p \in Pids |-> FALSE]
    /\ blockerActive = FALSE
    /\ replanMode = [p \in Pids |-> FALSE]
    /\ nextPid = 1

-----------------------------------------------------------------------------
(* 1. TableRuntimeRefreshExecutor: IDLE -> PENDING *)
(*    DefaultTableRuntime.java:659-660, 1179-1244 *)
EvaluateToPending ==
    /\ nextPid <= MaxPid
    /\ memTableStatus = "IDLE"
    /\ dbTableStatus = "IDLE"
    /\ dbProcessOwner = 0
    /\ ~inPlanning
    /\ (Mode = "TARGET_FIXED" => ~blockerActive)
    /\ dbTableStatus' = "PENDING"
    /\ memTableStatus' = "PENDING"
    /\ inScheduler' = TRUE
    /\ UNCHANGED <<dbProcessOwner, memProcessAttached, inPlanning, inTableQueue,
                   pendingRecovery, procStatus, procDetached, procHasCommitted,
                   procHasFinishTime, everClosedPids, lakeCommittedPids,
                   commitLatchedPid, commitGuard, taskStatus, inTaskQueue,
                   blockerActive, replanMode, nextPid>>

(* 2. OptimizingQueue.fillPlanningSlots: PENDING -> async planning slot *)
(*    OptimizingQueue.java:1050-1068 (only place checking skipBlockedTables!) *)
StartAsyncPlanning ==
    /\ inScheduler
    /\ memTableStatus = "PENDING"
    /\ ~inPlanning
    /\ ~blockerActive
    /\ nextPid <= MaxPid
    /\ inPlanning' = TRUE
    /\ dbTableStatus' = "PLANNING"
    /\ memTableStatus' = "PLANNING"
    /\ UNCHANGED <<dbProcessOwner, memProcessAttached, inScheduler, inTableQueue,
                   pendingRecovery, procStatus, procDetached, procHasCommitted,
                   procHasFinishTime, everClosedPids, lakeCommittedPids,
                   commitLatchedPid, commitGuard, taskStatus, inTaskQueue,
                   blockerActive, replanMode, nextPid>>

(* 3. Transient UNKNOWN ownership during planInternal *)
(*    DEV bug (OptimizingQueue.java:1388-1396, 1165-1167, 261, 227):         *)
(*    passPlanningFence removes table from scheduler; completePlanning calls  *)
(*    recoverOwnedTable -> ownership != OWNED returns normally -> outer       *)
(*    removePendingRecovery clears recovery! Table stranded in PLANNING!      *)
PlanFenceUnknownOwnership ==
    /\ inPlanning
    /\ memTableStatus = "PLANNING"
    /\ dbProcessOwner = 0
    /\ IF Mode = "DEV_AS_BUILT"
       THEN /\ inPlanning' = FALSE
            /\ inScheduler' = FALSE
            /\ pendingRecovery' = FALSE
            /\ UNCHANGED <<dbTableStatus, memTableStatus>>
       ELSE /\ inPlanning' = FALSE
            /\ inScheduler' = FALSE
            /\ pendingRecovery' = TRUE
            /\ UNCHANGED <<dbTableStatus, memTableStatus>>
    /\ UNCHANGED <<dbProcessOwner, memProcessAttached, inTableQueue, procStatus,
                   procDetached, procHasCommitted, procHasFinishTime,
                   everClosedPids, lakeCommittedPids, commitLatchedPid, commitGuard,
                   taskStatus, inTaskQueue, blockerActive, replanMode, nextPid>>

(* 4. Plan succeeds -> TableOptimizingProcess.beginAndPersistProcess + offer *)
(*    OptimizingQueue.java:1357-1410, 2697-2744                              *)
PlanPersistAndOffer(isReplan) ==
    /\ inPlanning
    /\ memTableStatus = "PLANNING"
    /\ dbProcessOwner = 0
    /\ nextPid <= MaxPid
    /\ (Mode = "TARGET_FIXED" => ~blockerActive)
    /\ LET pid == nextPid IN
       /\ nextPid' = pid + 1
       /\ inPlanning' = FALSE
       /\ inScheduler' = FALSE
       /\ dbProcessOwner' = pid
       /\ memProcessAttached' = pid
       /\ dbTableStatus' = "OPTIMIZING"
       /\ memTableStatus' = "OPTIMIZING"
       /\ inTableQueue' = pid
       /\ procStatus' = [procStatus EXCEPT ![pid] = "RUNNING"]
       /\ procDetached' = [procDetached EXCEPT ![pid] = FALSE]
       /\ procHasCommitted' = [procHasCommitted EXCEPT ![pid] = FALSE]
       /\ procHasFinishTime' = [procHasFinishTime EXCEPT ![pid] = FALSE]
       /\ taskStatus' = [taskStatus EXCEPT ![pid] = "PLANNED"]
       /\ inTaskQueue' = [inTaskQueue EXCEPT ![pid] = TRUE]
       /\ replanMode' = [replanMode EXCEPT ![pid] = isReplan]
    /\ UNCHANGED <<pendingRecovery, everClosedPids, lakeCommittedPids,
                   commitLatchedPid, commitGuard, blockerActive>>

(* 5a. PollTask normal success: PLANNED -> SCHEDULED *)
PollTaskSuccess(pid) ==
    /\ inTableQueue = pid
    /\ procStatus[pid] = "RUNNING"
    /\ ~procDetached[pid]
    /\ inTaskQueue[pid]
    /\ taskStatus[pid] = "PLANNED"
    /\ (Mode = "TARGET_FIXED" => memTableStatus = "OPTIMIZING")
    /\ inTaskQueue' = [inTaskQueue EXCEPT ![pid] = FALSE]
    /\ taskStatus' = [taskStatus EXCEPT ![pid] = "SCHEDULED"]
    /\ UNCHANGED <<dbTableStatus, memTableStatus, dbProcessOwner, memProcessAttached,
                   inScheduler, inPlanning, inTableQueue, pendingRecovery,
                   procStatus, procDetached, procHasCommitted, procHasFinishTime,
                   everClosedPids, lakeCommittedPids, commitLatchedPid, commitGuard,
                   blockerActive, replanMode, nextPid>>

(* 5b. PollTask DB PersistenceException *)
(*     DEV bug (OptimizingQueue.java:1731-1738): taskQueue.poll() happens     *)
(*     BEFORE task.schedule() DB write; on rollback, task stays PLANNED but   *)
(*     is permanently lost from taskQueue!                                    *)
PollTaskPersistFail(pid) ==
    /\ inTableQueue = pid
    /\ procStatus[pid] = "RUNNING"
    /\ ~procDetached[pid]
    /\ inTaskQueue[pid]
    /\ taskStatus[pid] = "PLANNED"
    /\ IF Mode = "DEV_AS_BUILT"
       THEN /\ inTaskQueue' = [inTaskQueue EXCEPT ![pid] = FALSE]
            /\ UNCHANGED taskStatus
       ELSE /\ UNCHANGED <<inTaskQueue, taskStatus>>
    /\ UNCHANGED <<dbTableStatus, memTableStatus, dbProcessOwner, memProcessAttached,
                   inScheduler, inPlanning, inTableQueue, pendingRecovery,
                   procStatus, procDetached, procHasCommitted, procHasFinishTime,
                   everClosedPids, lakeCommittedPids, commitLatchedPid, commitGuard,
                   blockerActive, replanMode, nextPid>>

(* 6. AckTask: SCHEDULED -> ACKED (TaskRuntime.java:188-207) *)
AckTask(pid) ==
    /\ memProcessAttached = pid
    /\ procStatus[pid] = "RUNNING"
    /\ ~procDetached[pid]
    /\ taskStatus[pid] = "SCHEDULED"
    /\ taskStatus' = [taskStatus EXCEPT ![pid] = "ACKED"]
    /\ UNCHANGED <<dbTableStatus, memTableStatus, dbProcessOwner, memProcessAttached,
                   inScheduler, inPlanning, inTableQueue, pendingRecovery,
                   procStatus, procDetached, procHasCommitted, procHasFinishTime,
                   everClosedPids, lakeCommittedPids, commitLatchedPid, commitGuard,
                   inTaskQueue, blockerActive, replanMode, nextPid>>

(* 7a. CompleteTask normal commit: ACKED -> SUCCESS & table -> COMMITTING *)
CompleteTaskSuccess(pid) ==
    /\ memProcessAttached = pid
    /\ procStatus[pid] = "RUNNING"
    /\ ~procDetached[pid]
    /\ taskStatus[pid] = "ACKED"
    /\ taskStatus' = [taskStatus EXCEPT ![pid] = "SUCCESS"]
    /\ dbTableStatus' = "COMMITTING"
    /\ memTableStatus' = "COMMITTING"
    /\ inTableQueue' = IF Mode = "TARGET_FIXED" THEN 0 ELSE inTableQueue
    /\ UNCHANGED <<dbProcessOwner, memProcessAttached, inScheduler, inPlanning,
                   pendingRecovery, procStatus, procDetached, procHasCommitted,
                   procHasFinishTime, everClosedPids, lakeCommittedPids,
                   commitLatchedPid, commitGuard, inTaskQueue, blockerActive,
                   replanMode, nextPid>>

(* 7b. CompleteTask outer JDBC commit failure after NestedSqlSession makeVisible() *)
(*     DEV bug (TaskRuntime.java:151 + DefaultTableRuntimeStore.java:398-399):     *)
(*     future.complete() -> beginCommitting() calls makeVisible() in inner         *)
(*     NestedSqlSession (where session.commit() is a no-op). When outer JDBC       *)
(*     commit fails, TaskRuntime @StateField & DB roll back to ACKED/OPTIMIZING,   *)
(*     while memTableStatus stays COMMITTING!                                      *)
CompleteTaskOuterTxRollback(pid) ==
    /\ memProcessAttached = pid
    /\ procStatus[pid] = "RUNNING"
    /\ ~procDetached[pid]
    /\ taskStatus[pid] = "ACKED"
    /\ IF Mode = "DEV_AS_BUILT"
       THEN /\ memTableStatus' = "COMMITTING"
            /\ UNCHANGED <<dbTableStatus, taskStatus>>
       ELSE /\ UNCHANGED <<memTableStatus, dbTableStatus, taskStatus>>
    /\ UNCHANGED <<dbProcessOwner, memProcessAttached, inScheduler, inPlanning,
                   inTableQueue, pendingRecovery, procStatus, procDetached,
                   procHasCommitted, procHasFinishTime, everClosedPids,
                   lakeCommittedPids, commitLatchedPid, commitGuard, inTaskQueue,
                   blockerActive, replanMode, nextPid>>

(* 8. OptimizingCommitExecutor.execute latches getOptimizingProcess() ref *)
(*    OptimizingCommitExecutor.java:58-61 (before acquiring process.lock) *)
CommitExecutorLatchProcess ==
    /\ memTableStatus = "COMMITTING"
    /\ memProcessAttached /= 0
    /\ commitLatchedPid = 0
    /\ commitLatchedPid' = memProcessAttached
    /\ UNCHANGED <<dbTableStatus, memTableStatus, dbProcessOwner, memProcessAttached,
                   inScheduler, inPlanning, inTableQueue, pendingRecovery,
                   procStatus, procDetached, procHasCommitted, procHasFinishTime,
                   everClosedPids, lakeCommittedPids, commitGuard, taskStatus,
                   inTaskQueue, blockerActive, replanMode, nextPid>>

(* 8b. OptimizingCommitExecutor exits early if latched process was detached/closed *)
CommitExecutorAbortStaleLatch ==
    /\ commitLatchedPid /= 0
    /\ LET pid == commitLatchedPid IN
       /\ (procDetached[pid] \/ (Mode = "TARGET_FIXED" /\ procStatus[pid] /= "RUNNING"))
       /\ commitLatchedPid' = 0
    /\ UNCHANGED <<dbTableStatus, memTableStatus, dbProcessOwner, memProcessAttached,
                   inScheduler, inPlanning, inTableQueue, pendingRecovery,
                   procStatus, procDetached, procHasCommitted, procHasFinishTime,
                   everClosedPids, lakeCommittedPids, commitGuard, taskStatus,
                   inTaskQueue, blockerActive, replanMode, nextPid>>

(* 9. User / Eligibility Cancel Process (close(false) / closeStrict) *)
(*    DEV bug (OptimizingQueue.java:1935-1938, 2750-2793):           *)
(*    persistAndSetCompleted(false) sets status = CLOSED, detaches   *)
(*    tableRuntime.optimizingProcess, resets table to IDLE,          *)
(*    but NEVER sets this.detached = true!                           *)
CancelActiveProcess(pid) ==
    /\ memProcessAttached = pid
    /\ procStatus[pid] = "RUNNING"
    /\ ~replanMode[pid]
    /\ procStatus' = [procStatus EXCEPT ![pid] = "CLOSED"]
    /\ procHasFinishTime' = [procHasFinishTime EXCEPT ![pid] = TRUE]
    /\ everClosedPids' = everClosedPids \cup {pid}
    /\ procDetached' = [procDetached EXCEPT ![pid] =
                        IF Mode = "TARGET_FIXED" THEN TRUE ELSE procDetached[pid]]
    /\ taskStatus' = [taskStatus EXCEPT ![pid] =
                      IF taskStatus[pid] \in {"PLANNED", "SCHEDULED", "ACKED"}
                      THEN "CANCELED" ELSE taskStatus[pid]]
    /\ inTaskQueue' = [inTaskQueue EXCEPT ![pid] = FALSE]
    /\ inTableQueue' = IF inTableQueue = pid THEN 0 ELSE inTableQueue
    /\ dbProcessOwner' = 0
    /\ memProcessAttached' = 0
    /\ dbTableStatus' = "IDLE"
    /\ memTableStatus' = "IDLE"
    /\ UNCHANGED <<inScheduler, inPlanning, pendingRecovery, procHasCommitted,
                   lakeCommittedPids, commitLatchedPid, commitGuard,
                   blockerActive, replanMode, nextPid>>

(* 10a. Non-guarded commit() acquires process.lock and succeeds *)
(*      DEV bug (OptimizingQueue.java:2354-2402): checks !detached & !hasCommitted *)
(*      WITHOUT checking procStatus[pid] == "RUNNING" or ~blockerActive!           *)
CommitNonGuardedSuccess ==
    /\ commitLatchedPid /= 0
    /\ LET pid == commitLatchedPid IN
       /\ ~replanMode[pid]
       /\ ~procDetached[pid]
       /\ ~procHasCommitted[pid]
       /\ (Mode = "TARGET_FIXED" =>
            /\ procStatus[pid] = "RUNNING"
            /\ dbProcessOwner = pid
            /\ dbTableStatus = "COMMITTING"
            /\ ~blockerActive)
       /\ taskStatus[pid] = "SUCCESS"
       /\ commitLatchedPid' = 0
       /\ procHasCommitted' = [procHasCommitted EXCEPT ![pid] = TRUE]
       /\ lakeCommittedPids' = lakeCommittedPids \cup {pid}
       /\ procStatus' = [procStatus EXCEPT ![pid] = "SUCCESS"]
       /\ procHasFinishTime' = [procHasFinishTime EXCEPT ![pid] = TRUE]
       /\ inTableQueue' = IF inTableQueue = pid THEN 0 ELSE inTableQueue
       /\ IF dbProcessOwner = pid
          THEN /\ dbProcessOwner' = 0
               /\ memProcessAttached' = 0
               /\ dbTableStatus' = "IDLE"
               /\ memTableStatus' = "IDLE"
          ELSE \* persistAndSetCompleted(..., strictOwner=false) updates table_process
               \* to SUCCESS even when tryReleaseProcessOwner returns false!
               UNCHANGED <<dbProcessOwner, memProcessAttached, dbTableStatus, memTableStatus>>
    /\ UNCHANGED <<inScheduler, inPlanning, pendingRecovery, procDetached,
                   everClosedPids, commitGuard, taskStatus, inTaskQueue,
                   blockerActive, replanMode, nextPid>>

(* 10b. Non-guarded commit() encounters PersistenceException in buildCommit() *)
(*      DEV bug (OptimizingQueue.java:2374, 2392, 2421): sets hasCommitted=true *)
(*      BEFORE buildCommit().commit()!                                         *)
CommitNonGuardedBuildFail ==
    /\ commitLatchedPid /= 0
    /\ LET pid == commitLatchedPid IN
       /\ ~replanMode[pid]
       /\ ~procDetached[pid]
       /\ ~procHasCommitted[pid]
       /\ procStatus[pid] = "RUNNING"
       /\ taskStatus[pid] = "SUCCESS"
       /\ commitLatchedPid' = 0
       /\ procHasCommitted' = [procHasCommitted EXCEPT ![pid] =
                               IF Mode = "DEV_AS_BUILT" THEN TRUE ELSE FALSE]
    /\ UNCHANGED <<dbTableStatus, memTableStatus, dbProcessOwner, memProcessAttached,
                   inScheduler, inPlanning, inTableQueue, pendingRecovery,
                   procStatus, procDetached, procHasFinishTime, everClosedPids,
                   lakeCommittedPids, commitGuard, taskStatus, inTaskQueue,
                   blockerActive, replanMode, nextPid>>

(* 10c. Next OptimizingCommitExecutor tick hits `if (hasCommitted)` *)
(*      DEV bug (OptimizingQueue.java:2365-2371): calls             *)
(*      persistAndSetCompleted(status == SUCCESS) while status is   *)
(*      still RUNNING -> writes RUNNING + finish_time != 0 to DB!   *)
CommitNonGuardedRepeatBranch ==
    /\ Mode = "DEV_AS_BUILT"
    /\ commitLatchedPid /= 0
    /\ LET pid == commitLatchedPid IN
       /\ ~replanMode[pid]
       /\ ~procDetached[pid]
       /\ procHasCommitted[pid]
       /\ commitLatchedPid' = 0
       /\ procHasFinishTime' = [procHasFinishTime EXCEPT ![pid] = TRUE]
       /\ inTableQueue' = IF inTableQueue = pid THEN 0 ELSE inTableQueue
       /\ IF dbProcessOwner = pid
          THEN /\ dbProcessOwner' = 0
               /\ memProcessAttached' = 0
               /\ dbTableStatus' = "IDLE"
               /\ memTableStatus' = "IDLE"
          ELSE UNCHANGED <<dbProcessOwner, memProcessAttached, dbTableStatus, memTableStatus>>
    /\ UNCHANGED <<inScheduler, inPlanning, pendingRecovery, procStatus,
                   procDetached, procHasCommitted, everClosedPids, lakeCommittedPids,
                   commitGuard, taskStatus, inTaskQueue, blockerActive,
                   replanMode, nextPid>>

(* 11a. Guarded commit (Paimon PK FULL) succeeds cleanly *)
CommitGuardedSuccess ==
    /\ commitLatchedPid /= 0
    /\ LET pid == commitLatchedPid IN
       /\ replanMode[pid]
       /\ ~procDetached[pid]
       /\ procStatus[pid] = "RUNNING"
       /\ dbProcessOwner = pid
       /\ commitGuard <= 0 /\ commitGuard /= -pid
       /\ (Mode = "TARGET_FIXED" => ~blockerActive)
       /\ taskStatus[pid] = "SUCCESS"
       /\ commitLatchedPid' = 0
       /\ commitGuard' = 0
       /\ lakeCommittedPids' = lakeCommittedPids \cup {pid}
       /\ procStatus' = [procStatus EXCEPT ![pid] = "SUCCESS"]
       /\ procHasFinishTime' = [procHasFinishTime EXCEPT ![pid] = TRUE]
       /\ procDetached' = [procDetached EXCEPT ![pid] = TRUE]
       /\ inTableQueue' = IF inTableQueue = pid THEN 0 ELSE inTableQueue
       /\ dbProcessOwner' = 0
       /\ memProcessAttached' = 0
       /\ dbTableStatus' = "IDLE"
       /\ memTableStatus' = "IDLE"
    /\ UNCHANGED <<inScheduler, inPlanning, pendingRecovery, procHasCommitted,
                   everClosedPids, taskStatus, inTaskQueue, blockerActive,
                   replanMode, nextPid>>

(* 11b. Guarded commit Tx2 fails with uncertain/IO error -> deferCommitRecovery *)
(*      DEV bug (OptimizingCommitGuard.java:57-80 + OptimizingQueue.java:2509): *)
(*      Tx1 persisted commitGuard = +pid; Tx2 rolls back leaving +pid in DB;    *)
(*      deferCommitRecovery detaches optimizingProcess and schedules recovery,  *)
(*      but seal() requires commitGuard <= 0 so recovery fails FOREVER!         *)
CommitGuardedUncertainFail ==
    /\ commitLatchedPid /= 0
    /\ LET pid == commitLatchedPid IN
       /\ replanMode[pid]
       /\ ~procDetached[pid]
       /\ procStatus[pid] = "RUNNING"
       /\ dbProcessOwner = pid
       /\ commitGuard <= 0 /\ commitGuard /= -pid
       /\ taskStatus[pid] = "SUCCESS"
       /\ commitLatchedPid' = 0
       /\ commitGuard' = pid
       /\ procDetached' = [procDetached EXCEPT ![pid] = TRUE]
       /\ inTableQueue' = IF inTableQueue = pid THEN 0 ELSE inTableQueue
       /\ memProcessAttached' = 0
       /\ pendingRecovery' = TRUE
    /\ UNCHANGED <<dbTableStatus, memTableStatus, dbProcessOwner, inScheduler,
                   inPlanning, procStatus, procHasCommitted, procHasFinishTime,
                   everClosedPids, lakeCommittedPids, taskStatus, inTaskQueue,
                   blockerActive, replanMode, nextPid>>

(* 12. OptimizingConfigWatcher -> retryPendingRecoveries *)
RecoverPendingTable ==
    /\ pendingRecovery
    /\ IF dbProcessOwner = 0
       THEN \* Recover stranded PLANNING / empty owner back to IDLE
            /\ pendingRecovery' = FALSE
            /\ dbTableStatus' = "IDLE"
            /\ memTableStatus' = "IDLE"
            /\ inScheduler' = FALSE
            /\ UNCHANGED <<dbProcessOwner, memProcessAttached, inTableQueue,
                           procStatus, procDetached, procHasFinishTime,
                           everClosedPids, commitGuard>>
       ELSE LET pid == dbProcessOwner IN
            IF Mode = "DEV_AS_BUILT"
            THEN \* OptimizingCommitGuard.seal() throws when commitGuard > 0!
                 /\ commitGuard <= 0
                 /\ commitGuard' = -pid
                 /\ pendingRecovery' = FALSE
                 /\ procStatus' = [procStatus EXCEPT ![pid] = "CLOSED"]
                 /\ procDetached' = [procDetached EXCEPT ![pid] = TRUE]
                 /\ procHasFinishTime' = [procHasFinishTime EXCEPT ![pid] = TRUE]
                 /\ everClosedPids' = everClosedPids \cup {pid}
                 /\ dbProcessOwner' = 0
                 /\ memProcessAttached' = 0
                 /\ inTableQueue' = 0
                 /\ dbTableStatus' = "IDLE"
                 /\ memTableStatus' = "IDLE"
                 /\ inScheduler' = FALSE
            ELSE \* TARGET_FIXED: inspect publication idempotently, resolve +pid -> -pid, close & reset
                 /\ commitGuard' = -pid
                 /\ pendingRecovery' = FALSE
                 /\ procStatus' = [procStatus EXCEPT ![pid] = "CLOSED"]
                 /\ procDetached' = [procDetached EXCEPT ![pid] = TRUE]
                 /\ procHasFinishTime' = [procHasFinishTime EXCEPT ![pid] = TRUE]
                 /\ everClosedPids' = everClosedPids \cup {pid}
                 /\ dbProcessOwner' = 0
                 /\ memProcessAttached' = 0
                 /\ inTableQueue' = 0
                 /\ dbTableStatus' = "IDLE"
                 /\ memTableStatus' = "IDLE"
                 /\ inScheduler' = FALSE
    /\ UNCHANGED <<inPlanning, procHasCommitted, lakeCommittedPids,
                   commitLatchedPid, taskStatus, inTaskQueue, blockerActive,
                   replanMode, nextPid>>

(* 13. TableBlocker(OPTIMIZE) acquire & release *)
(*     DEV bug (DefaultTableManager.java:145-189): block() never checks       *)
(*     table_runtime.status_code, and commit() never checks TableBlocker!     *)
AcquireBlocker ==
    /\ ~blockerActive
    /\ (Mode = "TARGET_FIXED" => dbTableStatus \in {"IDLE", "PENDING"})
    /\ blockerActive' = TRUE
    /\ UNCHANGED <<dbTableStatus, memTableStatus, dbProcessOwner, memProcessAttached,
                   inScheduler, inPlanning, inTableQueue, pendingRecovery,
                   procStatus, procDetached, procHasCommitted, procHasFinishTime,
                   everClosedPids, lakeCommittedPids, commitLatchedPid, commitGuard,
                   taskStatus, inTaskQueue, replanMode, nextPid>>

ReleaseBlocker ==
    /\ blockerActive
    /\ blockerActive' = FALSE
    /\ UNCHANGED <<dbTableStatus, memTableStatus, dbProcessOwner, memProcessAttached,
                   inScheduler, inPlanning, inTableQueue, pendingRecovery,
                   procStatus, procDetached, procHasCommitted, procHasFinishTime,
                   everClosedPids, lakeCommittedPids, commitLatchedPid, commitGuard,
                   taskStatus, inTaskQueue, replanMode, nextPid>>

(* Terminal stutter when MaxPid budget is exhausted and table is IDLE *)
IdleDone ==
    /\ nextPid > MaxPid
    /\ dbTableStatus = "IDLE"
    /\ memTableStatus = "IDLE"
    /\ UNCHANGED vars

-----------------------------------------------------------------------------
Next ==
    \/ EvaluateToPending
    \/ StartAsyncPlanning
    \/ PlanFenceUnknownOwnership
    \/ \E r \in BOOLEAN : PlanPersistAndOffer(r)
    \/ \E p \in Pids : PollTaskSuccess(p)
    \/ \E p \in Pids : PollTaskPersistFail(p)
    \/ \E p \in Pids : AckTask(p)
    \/ \E p \in Pids : CompleteTaskSuccess(p)
    \/ \E p \in Pids : CompleteTaskOuterTxRollback(p)
    \/ CommitExecutorLatchProcess
    \/ CommitExecutorAbortStaleLatch
    \/ \E p \in Pids : CancelActiveProcess(p)
    \/ CommitNonGuardedSuccess
    \/ CommitNonGuardedBuildFail
    \/ CommitNonGuardedRepeatBranch
    \/ CommitGuardedSuccess
    \/ CommitGuardedUncertainFail
    \/ RecoverPendingTable
    \/ AcquireBlocker
    \/ ReleaseBlocker
    \/ IdleDone

Fairness ==
    /\ SF_vars(StartAsyncPlanning)
    /\ SF_vars(PlanPersistAndOffer(FALSE))
    /\ SF_vars(PlanPersistAndOffer(TRUE))
    /\ \A p \in Pids : SF_vars(PollTaskSuccess(p))
    /\ \A p \in Pids : WF_vars(AckTask(p))
    /\ \A p \in Pids : SF_vars(CompleteTaskSuccess(p))
    /\ WF_vars(CommitExecutorLatchProcess)
    /\ WF_vars(CommitExecutorAbortStaleLatch)
    /\ SF_vars(CommitNonGuardedSuccess)
    /\ SF_vars(CommitGuardedSuccess)
    /\ SF_vars(RecoverPendingTable)
    /\ WF_vars(ReleaseBlocker)

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
(* ==================== SAFETY INVARIANTS ==================== *)

(* S1: A canceled/closed process must NEVER have its files committed, nor be *)
(*     overwritten back to SUCCESS after cancellation (Bug: Ghost Commit).   *)
Inv_NoGhostCommitOrClosedResurrection ==
    /\ (lakeCommittedPids \cap everClosedPids = {})
    /\ \A p \in everClosedPids : procStatus[p] = "CLOSED"

(* S2: In-memory DefaultTableRuntimeStore status must match committed DB row *)
(*     (Bug: NestedSqlSession inner makeVisible() before outer rollback).    *)
Inv_MemDbStatusCoherence ==
    memTableStatus = dbTableStatus

(* S3: DB table_process must never carry finish_time > 0 while status=RUNNING*)
(*     (Bug: hasCommitted=true set before buildCommit().commit()).           *)
Inv_NoRunningProcessWithFinishTime ==
    \A p \in Pids :
        procHasFinishTime[p] => procStatus[p] \in {"SUCCESS", "FAILED", "CLOSED"}

(* S4: A PLANNED task of a live queued process must remain in taskQueue      *)
(*     (Bug: taskQueue.poll() before task.schedule() DB persistence).        *)
Inv_NoOrphanPlannedTask ==
    \A p \in Pids :
        (procStatus[p] = "RUNNING" /\ inTableQueue = p /\ taskStatus[p] = "PLANNED")
            => inTaskQueue[p]

(* S5: Mutual exclusion between active OPTIMIZE TableBlocker and COMMITTING  *)
(*     (Bug: skipBlockedTables TOCTOU & block() ignoring status_code).       *)
Inv_BlockerCommitMutualExclusion ==
    ~(blockerActive /\ dbTableStatus = "COMMITTING")

(* S6: No non-IDLE table may be orphaned without an active driver/recovery,  *)
(*     and unresolved positive CommitGuard must not block recovery forever.  *)
Inv_NoStrandedActiveTable ==
    /\ (dbTableStatus = "PLANNING" => (inPlanning \/ pendingRecovery))
    /\ ((pendingRecovery /\ dbProcessOwner /= 0 /\ Mode = "DEV_AS_BUILT")
            => commitGuard <= 0)

AllSafetyInvariants ==
    /\ TypeOK
    /\ Inv_NoGhostCommitOrClosedResurrection
    /\ Inv_MemDbStatusCoherence
    /\ Inv_NoRunningProcessWithFinishTime
    /\ Inv_NoOrphanPlannedTask
    /\ Inv_BlockerCommitMutualExclusion
    /\ Inv_NoStrandedActiveTable

(* ==================== TEMPORAL LIVENESS ==================== *)
(* Every non-IDLE table eventually returns to IDLE (no permanent wedge).     *)
Prop_EventuallyIdle ==
    [](dbTableStatus /= "IDLE" => <>(dbTableStatus = "IDLE"))

=============================================================================

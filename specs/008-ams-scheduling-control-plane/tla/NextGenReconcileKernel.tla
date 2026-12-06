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

----------------------- MODULE NextGenReconcileKernel -----------------------
(***************************************************************************)
(* Next-Generation Apache Amoro Declarative Control Plane Specification    *)
(* Module 1: Single-Flight MailBox Reconciler, Spec/Status Dual-State,     *)
(*           (ShardEpoch, StateVersion) CAS Store, & Idempotent Commit     *)
(*                                                                         *)
(* Eliminates by construction:                                             *)
(*   - Ghost commits on canceled/closed processes                          *)
(*   - NestedSqlSession premature memory visibility / DB-memory split      *)
(*   - Unrecoverable +pid CommitGuard liveness halts                       *)
(*   - Lost wake-ups in PLANNING / COMMITTING                              *)
(*   - Orphan PLANNED tasks on dispatch persistence failure                *)
(*   - ABBA lock cycles (single-flight mailbox + versioned CAS, 0 nested   *)
(*     cross-component locks)                                              *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, TLC

CONSTANTS
    MaxPid,     \* Bounded process epoch for model checking (e.g., 2)
    MaxVer      \* Bounded stateVersion cap for finite state space (e.g., 14)

ASSUME MaxPid \in Nat /\ MaxPid >= 1
ASSUME MaxVer \in Nat /\ MaxVer >= 6

Pids == 1..MaxPid
Phases == {
    "IDLE",
    "EVALUATING",
    "PLANNING",
    "EXECUTING",
    "COMMITTING",
    "RECONCILING_COMMIT",
    "DRAINING"
}
TaskStates == {"NONE", "PLANNED", "SCHEDULED", "ACKED", "PREPARED", "CANCELED"}
ReceiptStates == {"EMPTY", "IN_FLIGHT", "COMMITTED", "SEALED"}
MailBoxStates == {"IDLE", "QUEUED", "RUNNING"}

VARIABLES
    \* --- Desired Spec (written ONLY by external API / metadata watcher) ---
    specEnabled,        \* BOOLEAN: whether self-management is desired
    specDirtyData,      \* BOOLEAN: new uncompacted snapshot/fragment exists
    specGen,            \* 0..2 bounded user spec mutation generation

    \* --- Authoritative Persisted Status (mutated ONLY via StateVersion CAS) ---
    dbVersion,          \* 0..MaxVer monotonic resourceVersion
    dbPhase,            \* Current persisted control-plane phase
    dbActivePid,        \* 0 or active process ID
    dbPinnedSnap,       \* BOOLEAN: whether source snapshot/version is pinned
    dbCommitReceipt,    \* [Pids -> ReceiptStates] durable commit intent/outcome
    dbProcTerminal,     \* [Pids -> {"NONE", "RUNNING", "SUCCESS", "CANCELED", "FAILED"}]

    \* --- Post-Commit Read Cache (updated strictly AFTER DB commit succeeds) ---
    memVersion,         \* Cached version in controller memory view
    memPhase,           \* Cached phase in controller memory view

    \* --- Single-Flight MailBox Scheduler (O(1) per-table serialization) ---
    mailBox,            \* "IDLE", "QUEUED", or "RUNNING" (at most 1 worker!)
    wakeUpPending,      \* Dirty bit set if an event arrives while RUNNING

    \* --- Task Dispatch & Lakehouse Storage ---
    taskState,          \* [Pids -> TaskStates]
    inReadyRing,        \* [Pids -> BOOLEAN] indexed in O(log K) dispatch ring
    lakePublishedPids,  \* Subset of Pids atomically published in Lakehouse
    nextPid             \* Monotonic process ID generator (1..MaxPid+1)

vars == <<
    specEnabled, specDirtyData, specGen,
    dbVersion, dbPhase, dbActivePid, dbPinnedSnap, dbCommitReceipt, dbProcTerminal,
    memVersion, memPhase,
    mailBox, wakeUpPending,
    taskState, inReadyRing, lakePublishedPids, nextPid
>>

-----------------------------------------------------------------------------
TypeOK ==
    /\ specEnabled \in BOOLEAN
    /\ specDirtyData \in BOOLEAN
    /\ specGen \in 0..2
    /\ dbVersion \in 0..MaxVer
    /\ dbPhase \in Phases
    /\ dbActivePid \in {0} \cup Pids
    /\ dbPinnedSnap \in BOOLEAN
    /\ dbCommitReceipt \in [Pids -> ReceiptStates]
    /\ dbProcTerminal \in [Pids -> {"NONE", "RUNNING", "SUCCESS", "CANCELED", "FAILED"}]
    /\ memVersion \in 0..MaxVer
    /\ memPhase \in Phases
    /\ mailBox \in MailBoxStates
    /\ wakeUpPending \in BOOLEAN
    /\ taskState \in [Pids -> TaskStates]
    /\ inReadyRing \in [Pids -> BOOLEAN]
    /\ lakePublishedPids \subseteq Pids
    /\ nextPid \in 1..(MaxPid + 1)

Init ==
    /\ specEnabled = TRUE
    /\ specDirtyData = TRUE
    /\ specGen = 0
    /\ dbVersion = 0
    /\ dbPhase = "IDLE"
    /\ dbActivePid = 0
    /\ dbPinnedSnap = FALSE
    /\ dbCommitReceipt = [p \in Pids |-> "EMPTY"]
    /\ dbProcTerminal = [p \in Pids |-> "NONE"]
    /\ memVersion = 0
    /\ memPhase = "IDLE"
    /\ mailBox = "QUEUED"
    /\ wakeUpPending = FALSE
    /\ taskState = [p \in Pids |-> "NONE"]
    /\ inReadyRing = [p \in Pids |-> FALSE]
    /\ lakePublishedPids = {}
    /\ nextPid = 1

\* Helper: Enqueue wake-up signal into Single-Flight MailBox without losing signals
EnqueueWakeUp ==
    IF mailBox = "IDLE"
    THEN /\ mailBox' = "QUEUED"
         /\ UNCHANGED wakeUpPending
    ELSE IF mailBox = "RUNNING"
         THEN /\ wakeUpPending' = TRUE
              /\ UNCHANGED mailBox
         ELSE UNCHANGED <<mailBox, wakeUpPending>>

\* Helper: Atomic DB CAS commit + synchronous post-commit memory projection
CanAdvanceVersion == dbVersion < MaxVer /\ nextPid <= MaxPid

-----------------------------------------------------------------------------
(* ==================== 1. MAILBOX WORKER LIFECYCLE ==================== *)

MailBoxAcquire ==
    /\ mailBox = "QUEUED"
    /\ mailBox' = "RUNNING"
    /\ wakeUpPending' = FALSE
    /\ UNCHANGED <<specEnabled, specDirtyData, specGen, dbVersion, dbPhase, dbActivePid,
                   dbPinnedSnap, dbCommitReceipt, dbProcTerminal, memVersion,
                   memPhase, taskState, inReadyRing, lakePublishedPids, nextPid>>

\* Worker finishes invoke() step: re-queues if phase is non-steady or wakeUpPending
MailBoxRelease(keepScheduled) ==
    IF wakeUpPending \/ keepScheduled
    THEN /\ mailBox' = "QUEUED"
         /\ wakeUpPending' = FALSE
    ELSE /\ mailBox' = "IDLE"
         /\ wakeUpPending' = FALSE

-----------------------------------------------------------------------------
(* ==================== 2. EXTERNAL SPEC MUTATIONS ==================== *)

\* User toggles table optimizing/maintenance enabled/disabled (writes Spec ONLY!)
UserToggleSpec(enable) ==
    /\ specEnabled /= enable
    /\ specGen < 2
    /\ dbVersion + 2 <= MaxVer
    /\ specEnabled' = enable
    /\ specGen' = specGen + 1
    /\ EnqueueWakeUp
    /\ UNCHANGED <<specDirtyData, dbVersion, dbPhase, dbActivePid, dbPinnedSnap,
                   dbCommitReceipt, dbProcTerminal, memVersion, memPhase,
                   taskState, inReadyRing, lakePublishedPids, nextPid>>

-----------------------------------------------------------------------------
(* ==================== 3. LEVEL-TRIGGERED RECONCILE STEPS ==================== *)

\* Step R1: IDLE -> EVALUATING when Spec desires optimization & budget available
ReconcileIdleToEvaluating ==
    /\ mailBox = "RUNNING"
    /\ memVersion = dbVersion
    /\ dbPhase = "IDLE"
    /\ IF specEnabled /\ specDirtyData /\ nextPid <= MaxPid /\ dbVersion + 5 <= MaxVer
       THEN /\ dbVersion' = dbVersion + 1
            /\ dbPhase' = "EVALUATING"
            /\ memVersion' = dbVersion + 1
            /\ memPhase' = "EVALUATING"
            /\ MailBoxRelease(TRUE)
       ELSE \* Terminal / steady IDLE: stop scheduling until next dirty event!
            /\ UNCHANGED <<dbVersion, dbPhase, memVersion, memPhase>>
            /\ MailBoxRelease(FALSE)
    /\ UNCHANGED <<specEnabled, specDirtyData, specGen, dbActivePid, dbPinnedSnap,
                   dbCommitReceipt, dbProcTerminal, taskState, inReadyRing,
                   lakePublishedPids, nextPid>>

\* Step R2: Drain to IDLE if specEnabled became FALSE during any pre-commit phase
ReconcileDrainWhenDisabled ==
    /\ mailBox = "RUNNING"
    /\ ~specEnabled
    /\ dbPhase \in {"EVALUATING", "PLANNING", "EXECUTING"}
    /\ dbVersion < MaxVer
    /\ LET pid == dbActivePid IN
       /\ dbVersion' = dbVersion + 1
       /\ dbPhase' = "IDLE"
       /\ dbActivePid' = 0
       /\ dbPinnedSnap' = FALSE
       /\ dbCommitReceipt' = IF pid /= 0
                             THEN [dbCommitReceipt EXCEPT ![pid] = "SEALED"]
                             ELSE dbCommitReceipt
       /\ dbProcTerminal' = IF pid /= 0
                            THEN [dbProcTerminal EXCEPT ![pid] = "CANCELED"]
                            ELSE dbProcTerminal
       /\ taskState' = IF pid /= 0
                       THEN [taskState EXCEPT ![pid] = "CANCELED"]
                       ELSE taskState
       /\ inReadyRing' = IF pid /= 0
                         THEN [inReadyRing EXCEPT ![pid] = FALSE]
                         ELSE inReadyRing
       /\ memVersion' = dbVersion + 1
       /\ memPhase' = "IDLE"
    /\ MailBoxRelease(FALSE)
    /\ UNCHANGED <<specEnabled, specDirtyData, specGen, lakePublishedPids, nextPid>>

\* Step R3: EVALUATING -> PLANNING (pins target snapshot BEFORE planning!)
ReconcileEvaluatingToPlanning ==
    /\ mailBox = "RUNNING"
    /\ specEnabled
    /\ dbPhase = "EVALUATING"
    /\ dbVersion + 4 <= MaxVer
    /\ dbVersion' = dbVersion + 1
    /\ dbPhase' = "PLANNING"
    /\ dbPinnedSnap' = TRUE
    /\ memVersion' = dbVersion + 1
    /\ memPhase' = "PLANNING"
    /\ MailBoxRelease(TRUE)
    /\ UNCHANGED <<specEnabled, specDirtyData, specGen, dbActivePid, dbCommitReceipt,
                   dbProcTerminal, taskState, inReadyRing, lakePublishedPids, nextPid>>

\* Step R4: Transient failure in EVALUATING or PLANNING -> MailBox backoff retry!
\*          Notice: MailBox NEVER drops the controller on transient error!
ReconcileTransientBackoff ==
    /\ mailBox = "RUNNING"
    /\ dbPhase \in {"EVALUATING", "PLANNING", "COMMITTING", "RECONCILING_COMMIT"}
    /\ MailBoxRelease(TRUE)
    /\ UNCHANGED <<specEnabled, specDirtyData, specGen, dbVersion, dbPhase, dbActivePid,
                   dbPinnedSnap, dbCommitReceipt, dbProcTerminal, memVersion,
                   memPhase, taskState, inReadyRing, lakePublishedPids, nextPid>>

\* Step R5: PLANNING -> EXECUTING (atomic CAS creation of process + ready task)
ReconcilePlanningToExecuting ==
    /\ mailBox = "RUNNING"
    /\ specEnabled
    /\ dbPhase = "PLANNING"
    /\ nextPid <= MaxPid
    /\ dbVersion + 3 <= MaxVer
    /\ LET pid == nextPid IN
       /\ nextPid' = pid + 1
       /\ dbVersion' = dbVersion + 1
       /\ dbPhase' = "EXECUTING"
       /\ dbActivePid' = pid
       /\ dbProcTerminal' = [dbProcTerminal EXCEPT ![pid] = "RUNNING"]
       /\ taskState' = [taskState EXCEPT ![pid] = "PLANNED"]
       /\ inReadyRing' = [inReadyRing EXCEPT ![pid] = TRUE]
       /\ memVersion' = dbVersion + 1
       /\ memPhase' = "EXECUTING"
    /\ MailBoxRelease(FALSE) \* Event-driven: sleeps until task finishes or timeout!
    /\ UNCHANGED <<specEnabled, specDirtyData, specGen, dbPinnedSnap, dbCommitReceipt,
                   lakePublishedPids>>

\* Step R6: EXECUTING -> COMMITTING once all tasks are PREPARED
ReconcileExecutingToCommitting ==
    /\ mailBox = "RUNNING"
    /\ dbPhase = "EXECUTING"
    /\ dbActivePid /= 0
    /\ LET pid == dbActivePid IN
       /\ IF taskState[pid] = "PREPARED" /\ specEnabled /\ dbVersion + 2 <= MaxVer
          THEN /\ dbVersion' = dbVersion + 1
               /\ dbPhase' = "COMMITTING"
               /\ memVersion' = dbVersion + 1
               /\ memPhase' = "COMMITTING"
               /\ MailBoxRelease(TRUE)
          ELSE /\ UNCHANGED <<dbVersion, dbPhase, memVersion, memPhase>>
               /\ MailBoxRelease(~specEnabled)
    /\ UNCHANGED <<specEnabled, specDirtyData, specGen, dbActivePid, dbPinnedSnap,
                   dbCommitReceipt, dbProcTerminal, taskState, inReadyRing,
                   lakePublishedPids, nextPid>>

\* Step R7a: COMMITTING -> Atomic Commit Receipt + Lakehouse Publish -> IDLE
ReconcileCommitSuccess ==
    /\ mailBox = "RUNNING"
    /\ dbPhase = "COMMITTING"
    /\ dbActivePid /= 0
    /\ dbVersion < MaxVer
    /\ LET pid == dbActivePid IN
       /\ dbProcTerminal[pid] = "RUNNING"
       /\ dbCommitReceipt[pid] = "EMPTY"
       /\ dbVersion' = dbVersion + 1
       /\ dbPhase' = "IDLE"
       /\ dbActivePid' = 0
       /\ dbPinnedSnap' = FALSE
       /\ specDirtyData' = FALSE
       /\ dbCommitReceipt' = [dbCommitReceipt EXCEPT ![pid] = "COMMITTED"]
       /\ dbProcTerminal' = [dbProcTerminal EXCEPT ![pid] = "SUCCESS"]
       /\ lakePublishedPids' = lakePublishedPids \cup {pid}
       /\ memVersion' = dbVersion + 1
       /\ memPhase' = "IDLE"
    /\ MailBoxRelease(FALSE)
    /\ UNCHANGED <<specEnabled, specGen, taskState, inReadyRing, nextPid>>

\* Step R7b: COMMITTING crash/IO uncertainty after writing durable IN_FLIGHT receipt
\*           (Models network drop either right BEFORE or right AFTER lake publish!)
ReconcileCommitUncertainCrash(didPublishToLake) ==
    /\ mailBox = "RUNNING"
    /\ dbPhase = "COMMITTING"
    /\ dbActivePid /= 0
    /\ dbVersion + 2 <= MaxVer
    /\ LET pid == dbActivePid IN
       /\ dbProcTerminal[pid] = "RUNNING"
       /\ dbCommitReceipt[pid] = "EMPTY"
       /\ dbVersion' = dbVersion + 1
       /\ dbPhase' = "RECONCILING_COMMIT"
       /\ dbCommitReceipt' = [dbCommitReceipt EXCEPT ![pid] = "IN_FLIGHT"]
       /\ lakePublishedPids' = IF didPublishToLake
                               THEN lakePublishedPids \cup {pid}
                               ELSE lakePublishedPids
       /\ memVersion' = dbVersion + 1
       /\ memPhase' = "RECONCILING_COMMIT"
    /\ MailBoxRelease(TRUE)
    /\ UNCHANGED <<specEnabled, specDirtyData, specGen, dbActivePid, dbPinnedSnap,
                   dbProcTerminal, taskState, inReadyRing, nextPid>>

\* Step R8: RECONCILING_COMMIT -> Format CommitPublicationProbe deterministically
\*          resolves IN_FLIGHT receipt (eliminates permanent +pid deadlock!)
ReconcileResolveUncertainCommit ==
    /\ mailBox = "RUNNING"
    /\ dbPhase = "RECONCILING_COMMIT"
    /\ dbActivePid /= 0
    /\ dbVersion < MaxVer
    /\ LET pid == dbActivePid IN
       /\ dbCommitReceipt[pid] = "IN_FLIGHT"
       /\ dbVersion' = dbVersion + 1
       /\ dbPhase' = "IDLE"
       /\ dbActivePid' = 0
       /\ dbPinnedSnap' = FALSE
       /\ memVersion' = dbVersion + 1
       /\ memPhase' = "IDLE"
       /\ IF pid \in lakePublishedPids
          THEN \* Probe detected snapshot/manifest committed on storage -> finalize SUCCESS!
               /\ dbCommitReceipt' = [dbCommitReceipt EXCEPT ![pid] = "COMMITTED"]
               /\ dbProcTerminal' = [dbProcTerminal EXCEPT ![pid] = "SUCCESS"]
               /\ specDirtyData' = FALSE
          ELSE \* Probe confirmed not published -> seal receipt & abort cleanly!
               /\ dbCommitReceipt' = [dbCommitReceipt EXCEPT ![pid] = "SEALED"]
               /\ dbProcTerminal' = [dbProcTerminal EXCEPT ![pid] = "FAILED"]
               /\ UNCHANGED specDirtyData
    /\ MailBoxRelease(specEnabled /\ specDirtyData /\ nextPid <= MaxPid /\ dbVersion + 6 <= MaxVer)
    /\ UNCHANGED <<specEnabled, specGen, taskState, inReadyRing, lakePublishedPids, nextPid>>

-----------------------------------------------------------------------------
(* ==================== 4. O(1) ATOMIC TASK DISPATCH ==================== *)

\* PollTask: DB transaction commits SCHEDULED *before* removing from inReadyRing!
\* If DB write fails, state & inReadyRing are BOTH unchanged (zero orphan tasks!).
OptimizerPollTask(pid) ==
    /\ dbPhase = "EXECUTING"
    /\ dbActivePid = pid
    /\ dbProcTerminal[pid] = "RUNNING"
    /\ inReadyRing[pid]
    /\ taskState[pid] = "PLANNED"
    /\ taskState' = [taskState EXCEPT ![pid] = "SCHEDULED"]
    /\ inReadyRing' = [inReadyRing EXCEPT ![pid] = FALSE]
    /\ UNCHANGED <<specEnabled, specDirtyData, specGen, dbVersion, dbPhase, dbActivePid,
                   dbPinnedSnap, dbCommitReceipt, dbProcTerminal, memVersion,
                   memPhase, mailBox, wakeUpPending, lakePublishedPids, nextPid>>

OptimizerAckTask(pid) ==
    /\ dbPhase = "EXECUTING"
    /\ dbActivePid = pid
    /\ dbProcTerminal[pid] = "RUNNING"
    /\ taskState[pid] = "SCHEDULED"
    /\ taskState' = [taskState EXCEPT ![pid] = "ACKED"]
    /\ UNCHANGED <<specEnabled, specDirtyData, specGen, dbVersion, dbPhase, dbActivePid,
                   dbPinnedSnap, dbCommitReceipt, dbProcTerminal, memVersion,
                   memPhase, mailBox, wakeUpPending, inReadyRing, lakePublishedPids, nextPid>>

\* CompleteTask: Persists PREPARED output first, then enqueues MailBox wake-up
\* (NO synchronous NestedSqlSession cross-entity mutation inside completeTask!)
OptimizerCompleteTask(pid) ==
    /\ dbPhase = "EXECUTING"
    /\ dbActivePid = pid
    /\ dbProcTerminal[pid] = "RUNNING"
    /\ taskState[pid] = "ACKED"
    /\ taskState' = [taskState EXCEPT ![pid] = "PREPARED"]
    /\ EnqueueWakeUp
    /\ UNCHANGED <<specEnabled, specDirtyData, specGen, dbVersion, dbPhase, dbActivePid,
                   dbPinnedSnap, dbCommitReceipt, dbProcTerminal, memVersion,
                   memPhase, inReadyRing, lakePublishedPids, nextPid>>

\* Bounded-model terminal stutter once IDLE and mailBox is quiescent
QuiescentStutter ==
    /\ mailBox = "IDLE"
    /\ dbPhase = "IDLE"
    /\ UNCHANGED vars

-----------------------------------------------------------------------------
Next ==
    \/ MailBoxAcquire
    \/ \E b \in BOOLEAN : UserToggleSpec(b)
    \/ ReconcileIdleToEvaluating
    \/ ReconcileDrainWhenDisabled
    \/ ReconcileEvaluatingToPlanning
    \/ ReconcileTransientBackoff
    \/ ReconcilePlanningToExecuting
    \/ ReconcileExecutingToCommitting
    \/ ReconcileCommitSuccess
    \/ \E pub \in BOOLEAN : ReconcileCommitUncertainCrash(pub)
    \/ ReconcileResolveUncertainCommit
    \/ \E p \in Pids : OptimizerPollTask(p)
    \/ \E p \in Pids : OptimizerAckTask(p)
    \/ \E p \in Pids : OptimizerCompleteTask(p)
    \/ QuiescentStutter

Fairness ==
    /\ WF_vars(MailBoxAcquire)
    /\ SF_vars(ReconcileIdleToEvaluating)
    /\ SF_vars(ReconcileDrainWhenDisabled)
    /\ SF_vars(ReconcileEvaluatingToPlanning)
    /\ SF_vars(ReconcilePlanningToExecuting)
    /\ SF_vars(ReconcileExecutingToCommitting)
    /\ SF_vars(ReconcileCommitSuccess)
    /\ SF_vars(ReconcileResolveUncertainCommit)
    /\ \A p \in Pids : WF_vars(OptimizerPollTask(p))
    /\ \A p \in Pids : WF_vars(OptimizerAckTask(p))
    /\ \A p \in Pids : WF_vars(OptimizerCompleteTask(p))

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
(* ==================== VERIFIED SAFETY INVARIANTS ==================== *)

\* K1: Zero memory-DB split-brain: post-commit cache is always exact
Inv_ExactMemDbCoherence ==
    /\ memVersion = dbVersion
    /\ memPhase = dbPhase

\* K2: Zero ghost commits: CANCELED or SEALED processes are NEVER in Lakehouse,
\*     and every published process either succeeded or is actively reconciling
Inv_ZeroGhostCommit ==
    \A p \in Pids :
        /\ (dbProcTerminal[p] = "CANCELED" => p \notin lakePublishedPids)
        /\ (dbCommitReceipt[p] = "SEALED" => p \notin lakePublishedPids)
        /\ (p \in lakePublishedPids =>
              (dbProcTerminal[p] = "SUCCESS" \/
               (dbPhase = "RECONCILING_COMMIT" /\ dbActivePid = p /\ dbCommitReceipt[p] = "IN_FLIGHT")))

\* K3: Zero orphan PLANNED tasks: PLANNED iff indexed in O(log K) ready ring
Inv_ZeroOrphanPlannedTask ==
    \A p \in Pids :
        (dbProcTerminal[p] = "RUNNING" /\ taskState[p] = "PLANNED") <=> inReadyRing[p]

\* K4: Snapshot pin strictly covers PLANNING, EXECUTING, COMMITTING, RECONCILING_COMMIT
Inv_SnapshotPinnedThroughoutActiveLifecycle ==
    (dbPhase \in {"PLANNING", "EXECUTING", "COMMITTING", "RECONCILING_COMMIT"})
        <=> dbPinnedSnap

\* K5: Zero stranded active phases: every non-IDLE phase has either an active
\*     MailBox ticket (QUEUED/RUNNING) or a live EXECUTING process awaiting tasks
Inv_ZeroStrandedTable ==
    (dbPhase /= "IDLE") =>
        (mailBox \in {"QUEUED", "RUNNING"} \/ (dbPhase = "EXECUTING" /\ dbActivePid /= 0))

AllKernelSafety ==
    /\ TypeOK
    /\ Inv_ExactMemDbCoherence
    /\ Inv_ZeroGhostCommit
    /\ Inv_ZeroOrphanPlannedTask
    /\ Inv_SnapshotPinnedThroughoutActiveLifecycle
    /\ Inv_ZeroStrandedTable

(* ==================== VERIFIED TEMPORAL LIVENESS ==================== *)
\* L1: Every active reconcile cycle (including uncertain IN_FLIGHT commits!)
\*     deterministically converges back to IDLE.
Prop_AlwaysConvergesToIdle ==
    [](dbPhase /= "IDLE" => <>(dbPhase = "IDLE"))

=============================================================================

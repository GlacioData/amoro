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

---------------------- MODULE AmoroDualTrackProcess ----------------------
(***************************************************************************)
(* Formal TLA+ Specification of Apache Amoro (amoro-ams, dev branch)       *)
(* Domain C: TableProcess / ActionCoordinator Framework & Dual-Track       *)
(*           Interference with Self-Optimizing                             *)
(*                                                                         *)
(* Captures:                                                               *)
(*   1. DefaultTableProcessStore 5-arg constructor bug passing             *)
(*      retryNumber (0) into maxRetryTime -> 100% dead retries             *)
(*   2. Spark HTTP transient error / Local restart returning UNKNOWN ->    *)
(*      TableProcessExecutor exits loop without DB update & untracks ->    *)
(*      DB stuck RUNNING + concurrent duplicate Spark job launched         *)
(*   3. ProcessService.handleTableRemoved unconditionally canceling live   *)
(*      external maintenance job during benign HA bucket migration         *)
(*   4. SnapshotsExpiringProcess running during OptimizingStatus.PLANNING  *)
(*      (isProcessing=false) or deferCommitRecovery (process=null) ->      *)
(*      expiring targetSnapshotId / throwing NullPointerException          *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    ConfigMaxRetries,   \* Intended max retry count (e.g., 1)
    Mode                \* "DEV_AS_BUILT" or "TARGET_FIXED"

ASSUME Mode \in {"DEV_AS_BUILT", "TARGET_FIXED"}
ASSUME ConfigMaxRetries \in Nat /\ ConfigMaxRetries >= 1

ProcStates == {"NONE", "PENDING", "SUBMITTED", "RUNNING", "SUCCESS", "FAILED", "CANCELED"}
OptStages  == {"IDLE", "PLANNING", "OPTIMIZING_ATTACHED", "DEFER_COMMIT_DETACHED"}

VARIABLES
    dbProcStatus,           \* table_process.status in DB
    memProcStatus,          \* DefaultTableProcessStore.meta.status
    storeMaxRetry,          \* DefaultTableProcessStore.maxRetryTime
    retryNumber,            \* Current retry counter
    terminalRequested,      \* DefaultTableProcessStore.terminalRequested flag
    trackedInMemory,        \* Present in ProcessService.activeTableProcess
    liveEngineJobs,         \* Count of concurrently running external Spark/Local jobs
    migrationKilledLiveJob, \* TRUE if benign bucket migration killed a live external job
    optStage,               \* Track 2 Optimizing stage on the same table
    targetSnapAlive,        \* Whether Optimizing's planned targetSnapshotId still exists
    maintainerNpeOrCorrupt  \* TRUE if snapshot expiration causes NPE or breaks commit

vars == <<
    dbProcStatus, memProcStatus, storeMaxRetry, retryNumber,
    terminalRequested, trackedInMemory, liveEngineJobs,
    migrationKilledLiveJob, optStage, targetSnapAlive, maintainerNpeOrCorrupt
>>

TypeOK ==
    /\ dbProcStatus \in ProcStates
    /\ memProcStatus \in ProcStates
    /\ storeMaxRetry \in 0..ConfigMaxRetries
    /\ retryNumber \in 0..ConfigMaxRetries
    /\ terminalRequested \in BOOLEAN
    /\ trackedInMemory \in BOOLEAN
    /\ liveEngineJobs \in 0..2
    /\ migrationKilledLiveJob \in BOOLEAN
    /\ optStage \in OptStages
    /\ targetSnapAlive \in BOOLEAN
    /\ maintainerNpeOrCorrupt \in BOOLEAN

Init ==
    /\ dbProcStatus = "NONE"
    /\ memProcStatus = "NONE"
    /\ storeMaxRetry = ConfigMaxRetries
    /\ retryNumber = 0
    /\ terminalRequested = FALSE
    /\ trackedInMemory = FALSE
    /\ liveEngineJobs = 0
    /\ migrationKilledLiveJob = FALSE
    /\ optStage = "IDLE"
    /\ targetSnapAlive = FALSE
    /\ maintainerNpeOrCorrupt = FALSE

IsStoreTerminal(s, r, maxR) ==
    \/ s \in {"SUCCESS", "CANCELED"}
    \/ (s = "FAILED" /\ r >= maxR)

-----------------------------------------------------------------------------
(* 1. ActionCoordinatorScheduler triggers new TableProcess *)
(*    DEV bug (ProcessService.java:550-555 + DefaultTableProcessStore.java:81): *)
(*    Passes processMeta.getRetryNumber() (0) as maxRetryTime!                  *)
RegisterAndSubmitProcess ==
    /\ ~trackedInMemory
    /\ (Mode = "TARGET_FIXED" => dbProcStatus \notin {"PENDING", "SUBMITTED", "RUNNING"})
    /\ liveEngineJobs < 2
    /\ dbProcStatus' = "RUNNING"
    /\ memProcStatus' = "RUNNING"
    /\ retryNumber' = 0
    /\ storeMaxRetry' = IF Mode = "DEV_AS_BUILT" THEN 0 ELSE ConfigMaxRetries
    /\ terminalRequested' = FALSE
    /\ trackedInMemory' = TRUE
    /\ liveEngineJobs' = liveEngineJobs + 1
    /\ UNCHANGED <<migrationKilledLiveJob, optStage, targetSnapAlive, maintainerNpeOrCorrupt>>

(* 2. External job fails -> TableProcessExecutor transitions to FAILED *)
EngineJobFails ==
    /\ trackedInMemory
    /\ memProcStatus = "RUNNING"
    /\ liveEngineJobs > 0
    /\ ~terminalRequested
    /\ dbProcStatus' = "FAILED"
    /\ memProcStatus' = "FAILED"
    /\ liveEngineJobs' = liveEngineJobs - 1
    /\ UNCHANGED <<storeMaxRetry, retryNumber, terminalRequested, trackedInMemory,
                   migrationKilledLiveJob, optStage, targetSnapAlive, maintainerNpeOrCorrupt>>

(* 3. ProcessService completion callback attempts RETRY_REQUESTED *)
(*    ProcessService.java:384-401 -> DefaultTableProcessStore.tryTransitState *)
AttemptRetryOrUntrack ==
    /\ trackedInMemory
    /\ memProcStatus = "FAILED"
    /\ IF retryNumber < ConfigMaxRetries /\ ~IsStoreTerminal("FAILED", retryNumber, storeMaxRetry) /\ ~terminalRequested
       THEN /\ retryNumber' = retryNumber + 1
            /\ dbProcStatus' = "RUNNING"
            /\ memProcStatus' = "RUNNING"
            /\ liveEngineJobs' = liveEngineJobs + 1
            /\ trackedInMemory' = TRUE
       ELSE /\ trackedInMemory' = FALSE
            /\ UNCHANGED <<retryNumber, dbProcStatus, memProcStatus, liveEngineJobs>>
    /\ UNCHANGED <<storeMaxRetry, terminalRequested, migrationKilledLiveJob,
                   optStage, targetSnapAlive, maintainerNpeOrCorrupt>>

(* 4. Transient Spark HTTP error returns ProcessStatus.UNKNOWN *)
(*    DEV bug (HttpRemoteSparkStandAloneSubmit.java:182-217 +              *)
(*    TableProcessExecutor.java:124, 200 + ProcessService.java:428):       *)
(*    Exits while-loop, logs WARN without updating DB, and untracks while  *)
(*    remote Spark job is STILL RUNNING!                                   *)
TransientUnknownPollStatus ==
    /\ trackedInMemory
    /\ memProcStatus = "RUNNING"
    /\ liveEngineJobs > 0
    /\ IF Mode = "DEV_AS_BUILT"
       THEN /\ trackedInMemory' = FALSE
            /\ UNCHANGED <<dbProcStatus, memProcStatus, liveEngineJobs>>
       ELSE \* TARGET_FIXED: treat transient poll failure as non-terminal retryable observation
            UNCHANGED <<trackedInMemory, dbProcStatus, memProcStatus, liveEngineJobs>>
    /\ UNCHANGED <<storeMaxRetry, retryNumber, terminalRequested,
                   migrationKilledLiveJob, optStage, targetSnapAlive, maintainerNpeOrCorrupt>>

(* 5. Benign HA Bucket Migration triggers fireTableRemoved on old node *)
(*    DEV bug (ProcessService.java:737-748): calls cancelProcess()     *)
(*    instead of detaching local handle, killing live Spark job!       *)
BucketMigrateOutTableRemoved ==
    /\ trackedInMemory
    /\ memProcStatus = "RUNNING"
    /\ liveEngineJobs > 0
    /\ IF Mode = "DEV_AS_BUILT"
       THEN /\ dbProcStatus' = "CANCELED"
            /\ memProcStatus' = "CANCELED"
            /\ terminalRequested' = TRUE
            /\ trackedInMemory' = FALSE
            /\ liveEngineJobs' = liveEngineJobs - 1
            /\ migrationKilledLiveJob' = TRUE
       ELSE \* TARGET_FIXED: detach local watcher without killing shared external job
            /\ trackedInMemory' = FALSE
            /\ UNCHANGED <<dbProcStatus, memProcStatus, terminalRequested,
                           liveEngineJobs, migrationKilledLiveJob>>
    /\ UNCHANGED <<storeMaxRetry, retryNumber, optStage, targetSnapAlive, maintainerNpeOrCorrupt>>

(* 5b. New owner node recovers detached running process on handleTableAdded *)
RecoverMigratedProcess ==
    /\ ~trackedInMemory
    /\ dbProcStatus = "RUNNING"
    /\ liveEngineJobs > 0
    /\ trackedInMemory' = TRUE
    /\ memProcStatus' = "RUNNING"
    /\ storeMaxRetry' = IF Mode = "DEV_AS_BUILT" THEN retryNumber ELSE ConfigMaxRetries
    /\ UNCHANGED <<dbProcStatus, retryNumber, terminalRequested, liveEngineJobs,
                   migrationKilledLiveJob, optStage, targetSnapAlive, maintainerNpeOrCorrupt>>

(* 6. Track 2 Optimizing lifecycle transitions *)
OptEnterPlanningSelectSnapshot ==
    /\ optStage = "IDLE"
    /\ optStage' = "PLANNING"
    /\ targetSnapAlive' = TRUE
    /\ UNCHANGED <<dbProcStatus, memProcStatus, storeMaxRetry, retryNumber,
                   terminalRequested, trackedInMemory, liveEngineJobs,
                   migrationKilledLiveJob, maintainerNpeOrCorrupt>>

OptBeginProcess ==
    /\ optStage = "PLANNING"
    /\ optStage' = "OPTIMIZING_ATTACHED"
    /\ UNCHANGED <<dbProcStatus, memProcStatus, storeMaxRetry, retryNumber,
                   terminalRequested, trackedInMemory, liveEngineJobs,
                   migrationKilledLiveJob, targetSnapAlive, maintainerNpeOrCorrupt>>

OptDeferCommitDetachProcess ==
    /\ optStage = "OPTIMIZING_ATTACHED"
    /\ optStage' = "DEFER_COMMIT_DETACHED"
    /\ UNCHANGED <<dbProcStatus, memProcStatus, storeMaxRetry, retryNumber,
                   terminalRequested, trackedInMemory, liveEngineJobs,
                   migrationKilledLiveJob, targetSnapAlive, maintainerNpeOrCorrupt>>

OptCommitAndFinish ==
    /\ optStage \in {"OPTIMIZING_ATTACHED", "DEFER_COMMIT_DETACHED"}
    /\ IF ~targetSnapAlive
       THEN /\ maintainerNpeOrCorrupt' = TRUE
            /\ UNCHANGED <<optStage, targetSnapAlive>>
       ELSE /\ optStage' = "IDLE"
            /\ targetSnapAlive' = FALSE
            /\ UNCHANGED maintainerNpeOrCorrupt
    /\ UNCHANGED <<dbProcStatus, memProcStatus, storeMaxRetry, retryNumber,
                   terminalRequested, trackedInMemory, liveEngineJobs,
                   migrationKilledLiveJob>>

(* 7. Track 1 SnapshotsExpiringProcess / PaimonExpireSnapshotProcess runs *)
(*    DEV bug 1 (OptimizingStatus.java:28): PLANNING.isProcessing == false *)
(*              so SnapshotsExpiringProcess expires targetSnapshotId!      *)
(*    DEV bug 2 (DefaultTableMaintainerContext.java:96-107):               *)
(*              isProcessing()==true && getOptimizingProcess()==null -> NPE!*)
RunSnapshotExpiration ==
    /\ IF Mode = "DEV_AS_BUILT"
       THEN \/ /\ optStage = "PLANNING"
               /\ targetSnapAlive' = FALSE
               /\ UNCHANGED maintainerNpeOrCorrupt
            \/ /\ optStage = "DEFER_COMMIT_DETACHED"
               /\ maintainerNpeOrCorrupt' = TRUE
               /\ UNCHANGED targetSnapAlive
            \/ /\ optStage = "IDLE"
               /\ UNCHANGED <<targetSnapAlive, maintainerNpeOrCorrupt>>
       ELSE \* TARGET_FIXED: persisted snapshot pin fences expiration across PLANNING..COMMITTING
            /\ optStage = "IDLE"
            /\ UNCHANGED <<targetSnapAlive, maintainerNpeOrCorrupt>>
    /\ UNCHANGED <<dbProcStatus, memProcStatus, storeMaxRetry, retryNumber,
                   terminalRequested, trackedInMemory, liveEngineJobs,
                   migrationKilledLiveJob, optStage>>

EngineJobSucceeds ==
    /\ trackedInMemory
    /\ memProcStatus = "RUNNING"
    /\ liveEngineJobs > 0
    /\ dbProcStatus' = "SUCCESS"
    /\ memProcStatus' = "SUCCESS"
    /\ trackedInMemory' = FALSE
    /\ liveEngineJobs' = liveEngineJobs - 1
    /\ UNCHANGED <<storeMaxRetry, retryNumber, terminalRequested,
                   migrationKilledLiveJob, optStage, targetSnapAlive, maintainerNpeOrCorrupt>>

-----------------------------------------------------------------------------
Next ==
    \/ RegisterAndSubmitProcess
    \/ EngineJobFails
    \/ AttemptRetryOrUntrack
    \/ TransientUnknownPollStatus
    \/ BucketMigrateOutTableRemoved
    \/ RecoverMigratedProcess
    \/ OptEnterPlanningSelectSnapshot
    \/ OptBeginProcess
    \/ OptDeferCommitDetachProcess
    \/ OptCommitAndFinish
    \/ RunSnapshotExpiration
    \/ EngineJobSucceeds

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* ==================== SAFETY INVARIANTS ==================== *)

(* P1: Newly failed process below ConfigMaxRetries must be eligible to retry *)
Inv_RetryBudgetEffective ==
    (memProcStatus = "FAILED" /\ retryNumber < ConfigMaxRetries /\ ~terminalRequested)
        => ~IsStoreTerminal("FAILED", retryNumber, storeMaxRetry)

(* P2: At most 1 external maintenance job per (table, action) at any time *)
Inv_AtMostOneLiveEngineJob ==
    liveEngineJobs <= 1

(* P3: Benign HA bucket rebalance must not kill live external maintenance jobs *)
Inv_BucketMigrationPreservesJob ==
    ~migrationKilledLiveJob

(* P4: Track 1 snapshot expiration must never NPE or expire Track 2's pinned snapshot *)
Inv_DualTrackSnapshotSafety ==
    /\ ~maintainerNpeOrCorrupt
    /\ (optStage /= "IDLE" => targetSnapAlive)

AllDualTrackInvariants ==
    /\ TypeOK
    /\ Inv_RetryBudgetEffective
    /\ Inv_AtMostOneLiveEngineJob
    /\ Inv_BucketMigrationPreservesJob
    /\ Inv_DualTrackSnapshotSafety

=============================================================================

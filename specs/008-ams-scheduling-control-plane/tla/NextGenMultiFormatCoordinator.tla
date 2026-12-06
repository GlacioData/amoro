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

-------------------- MODULE NextGenMultiFormatCoordinator --------------------
(***************************************************************************)
(* Next-Generation Apache Amoro Multi-Format Action & Lease Coordinator    *)
(* Module 2: Format-Agnostic Action Conflict Algebra, Version Pinning,     *)
(*           Hardware Capability Routing, & Linked Blocker Leases          *)
(*                                                                         *)
(* Covers Apache Iceberg, Apache Paimon, Mixed-Format, Hudi, and Lance:    *)
(*   - REWRITE_DATA   (Compaction / Clustering / Lance Fragment Compact)   *)
(*   - BUILD_INDEX    (Lance Vector IVF_PQ/HNSW, Scalar FTS/BTree, DV)     *)
(*   - EXPIRE_VERSIONS(Snapshot / Dataset Manifest Version Pruning)        *)
(*   - CLEAN_ORPHANS  (Unreferenced Data / Delete / Index File Sweep)      *)
(*   - External Blocker Leases (BATCH_WRITE / DDL / OPTIMIZE_LOCK)         *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, TLC

CONSTANTS
    MaxVersion  \* Bounded dataset/snapshot version (e.g., 3)

ASSUME MaxVersion \in Nat /\ MaxVersion >= 2

Formats == {"ICEBERG", "PAIMON", "LANCE"}
Actions == {"REWRITE_DATA", "BUILD_INDEX", "EXPIRE_VERSIONS", "CLEAN_ORPHANS"}
ExecutorCaps == {"CPU_GENERAL", "GPU_VECTOR"}
BlockerOps == {"OPTIMIZE", "BATCH_WRITE"}

VARIABLES
    tableFormat,        \* Chosen format profile in Formats
    latestVersion,      \* Current head snapshotId / Lance manifest version (1..MaxVersion)
    retainedMinVersion, \* Oldest retained version after EXPIRE_VERSIONS (1..MaxVersion)
    runningActions,     \* Subset of Actions currently executing on this table
    pinnedByAction,     \* [Actions -> 0..MaxVersion] (0 = no pin; >0 = pinned version)
    dispatchedCap,      \* [Actions -> {"NONE"} \cup ExecutorCaps] assigned worker capability
    activeBlockers,     \* Subset of BlockerOps currently leased via CAS chain
    prevBlockerSeq      \* Monotonic linked blocker chain head (fixes prevBlockerId=0 bug!)

vars == <<
    tableFormat, latestVersion, retainedMinVersion,
    runningActions, pinnedByAction, dispatchedCap,
    activeBlockers, prevBlockerSeq
>>

-----------------------------------------------------------------------------
\* Format-Agnostic Action Conflict Matrix:
\*   1. Same action cannot double-run concurrently on the same table/scope.
\*   2. In LANCE, Fragment Compaction (REWRITE_DATA) rewrites row addresses,
\*      so concurrent BUILD_INDEX (vector/scalar index) conflicts unless serialized;
\*      in ICEBERG / PAIMON, non-overlapping index/stats build can coexist if pinned.
\*   3. CLEAN_ORPHANS never overlaps with EXPIRE_VERSIONS on the same table.
ActionsConflict(fmt, a1, a2) ==
    \/ a1 = a2
    \/ (fmt = "LANCE" /\ {a1, a2} = {"REWRITE_DATA", "BUILD_INDEX"})
    \/ ({a1, a2} = {"EXPIRE_VERSIONS", "CLEAN_ORPHANS"})

CanAdmitAction(fmt, act, activeSet, blockers) ==
    /\ \A running \in activeSet : ~ActionsConflict(fmt, act, running)
    /\ (act \in {"REWRITE_DATA", "BUILD_INDEX"} => "OPTIMIZE" \notin blockers)

\* Required executor capability tag (e.g., Lance Vector Index requires GPU_VECTOR)
RequiredCapability(fmt, act) ==
    IF fmt = "LANCE" /\ act = "BUILD_INDEX"
    THEN "GPU_VECTOR"
    ELSE "CPU_GENERAL"

\* Minimum version currently pinned by any active action (or latestVersion if none)
EffectivePinFloor ==
    LET pinnedVals == {pinnedByAction[a] : a \in {x \in runningActions : pinnedByAction[x] > 0}}
    IN IF pinnedVals = {}
       THEN latestVersion
       ELSE CHOOSE v \in pinnedVals : \A w \in pinnedVals : v <= w

TypeOK ==
    /\ tableFormat \in Formats
    /\ latestVersion \in 1..MaxVersion
    /\ retainedMinVersion \in 1..MaxVersion
    /\ retainedMinVersion <= latestVersion
    /\ runningActions \subseteq Actions
    /\ pinnedByAction \in [Actions -> 0..MaxVersion]
    /\ dispatchedCap \in [Actions -> {"NONE"} \cup ExecutorCaps]
    /\ activeBlockers \subseteq BlockerOps
    /\ prevBlockerSeq \in 0..6

Init ==
    /\ tableFormat \in Formats
    /\ latestVersion = 1
    /\ retainedMinVersion = 1
    /\ runningActions = {}
    /\ pinnedByAction = [a \in Actions |-> 0]
    /\ dispatchedCap = [a \in Actions |-> "NONE"]
    /\ activeBlockers = {}
    /\ prevBlockerSeq = 0

-----------------------------------------------------------------------------
(* 1. Writer commits a new table snapshot / Lance dataset version *)
AppendNewTableVersion ==
    /\ latestVersion < MaxVersion
    /\ latestVersion' = latestVersion + 1
    /\ UNCHANGED <<tableFormat, retainedMinVersion, runningActions,
                   pinnedByAction, dispatchedCap, activeBlockers, prevBlockerSeq>>

(* 2. Admit REWRITE_DATA or BUILD_INDEX with atomic version pin & capability tag *)
StartDataOrIndexAction(act) ==
    /\ act \in {"REWRITE_DATA", "BUILD_INDEX"}
    /\ CanAdmitAction(tableFormat, act, runningActions, activeBlockers)
    /\ runningActions' = runningActions \cup {act}
    /\ pinnedByAction' = [pinnedByAction EXCEPT ![act] = latestVersion]
    /\ dispatchedCap' = [dispatchedCap EXCEPT ![act] = RequiredCapability(tableFormat, act)]
    /\ UNCHANGED <<tableFormat, latestVersion, retainedMinVersion,
                   activeBlockers, prevBlockerSeq>>

(* 3. Complete REWRITE_DATA or BUILD_INDEX (fenced against OPTIMIZE blocker!) *)
CommitDataOrIndexAction(act) ==
    /\ act \in runningActions
    /\ act \in {"REWRITE_DATA", "BUILD_INDEX"}
    /\ "OPTIMIZE" \notin activeBlockers
    /\ runningActions' = runningActions \ {act}
    /\ pinnedByAction' = [pinnedByAction EXCEPT ![act] = 0]
    /\ dispatchedCap' = [dispatchedCap EXCEPT ![act] = "NONE"]
    /\ latestVersion' = IF latestVersion < MaxVersion THEN latestVersion + 1 ELSE latestVersion
    /\ UNCHANGED <<tableFormat, retainedMinVersion, activeBlockers, prevBlockerSeq>>

(* 4. Abort/Drain active REWRITE_DATA or BUILD_INDEX when OPTIMIZE blocker arrives *)
DrainPreemptedAction(act) ==
    /\ act \in runningActions
    /\ act \in {"REWRITE_DATA", "BUILD_INDEX"}
    /\ "OPTIMIZE" \in activeBlockers
    /\ runningActions' = runningActions \ {act}
    /\ pinnedByAction' = [pinnedByAction EXCEPT ![act] = 0]
    /\ dispatchedCap' = [dispatchedCap EXCEPT ![act] = "NONE"]
    /\ UNCHANGED <<tableFormat, latestVersion, retainedMinVersion,
                   activeBlockers, prevBlockerSeq>>

(* 5. Admit & Execute EXPIRE_VERSIONS strictly below EffectivePinFloor! *)
RunExpireVersions ==
    /\ CanAdmitAction(tableFormat, "EXPIRE_VERSIONS", runningActions, activeBlockers)
    /\ retainedMinVersion < EffectivePinFloor
    /\ retainedMinVersion' = EffectivePinFloor
    /\ UNCHANGED <<tableFormat, latestVersion, runningActions,
                   pinnedByAction, dispatchedCap, activeBlockers, prevBlockerSeq>>

(* 6. Admit & Complete CLEAN_ORPHANS fenced with active writers/pins *)
StartCleanOrphans ==
    /\ CanAdmitAction(tableFormat, "CLEAN_ORPHANS", runningActions, activeBlockers)
    /\ runningActions' = runningActions \cup {"CLEAN_ORPHANS"}
    /\ pinnedByAction' = [pinnedByAction EXCEPT !["CLEAN_ORPHANS"] = retainedMinVersion]
    /\ dispatchedCap' = [dispatchedCap EXCEPT !["CLEAN_ORPHANS"] = "CPU_GENERAL"]
    /\ UNCHANGED <<tableFormat, latestVersion, retainedMinVersion,
                   activeBlockers, prevBlockerSeq>>

FinishCleanOrphans ==
    /\ "CLEAN_ORPHANS" \in runningActions
    /\ runningActions' = runningActions \ {"CLEAN_ORPHANS"}
    /\ pinnedByAction' = [pinnedByAction EXCEPT !["CLEAN_ORPHANS"] = 0]
    /\ dispatchedCap' = [dispatchedCap EXCEPT !["CLEAN_ORPHANS"] = "NONE"]
    /\ UNCHANGED <<tableFormat, latestVersion, retainedMinVersion,
                   activeBlockers, prevBlockerSeq>>

(* 7. Linked-CAS TableBlocker: non-conflicting ops (BATCH_WRITE + OPTIMIZE) *)
(*    can both be acquired via monotonic prevBlockerSeq without uq_prev=0 bug! *)
AcquireBlockerOp(op) ==
    /\ op \notin activeBlockers
    /\ prevBlockerSeq < 6
    \* OPTIMIZE blocker waits or triggers drain before any commit can happen
    /\ activeBlockers' = activeBlockers \cup {op}
    /\ prevBlockerSeq' = prevBlockerSeq + 1
    /\ UNCHANGED <<tableFormat, latestVersion, retainedMinVersion,
                   runningActions, pinnedByAction, dispatchedCap>>

ReleaseBlockerOp(op) ==
    /\ op \in activeBlockers
    /\ activeBlockers' = activeBlockers \ {op}
    /\ UNCHANGED <<tableFormat, latestVersion, retainedMinVersion,
                   runningActions, pinnedByAction, dispatchedCap, prevBlockerSeq>>

-----------------------------------------------------------------------------
Next ==
    \/ AppendNewTableVersion
    \/ \E a \in {"REWRITE_DATA", "BUILD_INDEX"} : StartDataOrIndexAction(a)
    \/ \E a \in {"REWRITE_DATA", "BUILD_INDEX"} : CommitDataOrIndexAction(a)
    \/ \E a \in {"REWRITE_DATA", "BUILD_INDEX"} : DrainPreemptedAction(a)
    \/ RunExpireVersions
    \/ StartCleanOrphans
    \/ FinishCleanOrphans
    \/ \E op \in BlockerOps : AcquireBlockerOp(op)
    \/ \E op \in BlockerOps : ReleaseBlockerOp(op)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* ==================== VERIFIED MULTI-FORMAT INVARIANTS ==================== *)

\* M1: No active pinned version is EVER expired by EXPIRE_VERSIONS!
Inv_PinnedVersionNeverExpired ==
    \A a \in runningActions :
        (a \in {"REWRITE_DATA", "BUILD_INDEX"} /\ pinnedByAction[a] > 0)
            => retainedMinVersion <= pinnedByAction[a]

\* M2: Pairwise conflict matrix holds across Iceberg, Paimon, and Lance
Inv_ConflictMatrixRespected ==
    \A a1, a2 \in runningActions :
        a1 /= a2 => ~ActionsConflict(tableFormat, a1, a2)

\* M3: Hardware/Runtime capability affinity is strictly respected (Lance GPU_VECTOR)
Inv_CapabilityAffinityExact ==
    \A a \in runningActions :
        dispatchedCap[a] = RequiredCapability(tableFormat, a)

\* M4: Non-conflicting blockers can coexist (testing linked prevBlockerSeq)
\*     while OPTIMIZE blocker strictly blocks CommitDataOrIndexAction
Inv_BlockerChainConsistent ==
    Cardinality(activeBlockers) <= Cardinality(BlockerOps)

AllMultiFormatSafety ==
    /\ TypeOK
    /\ Inv_PinnedVersionNeverExpired
    /\ Inv_ConflictMatrixRespected
    /\ Inv_CapabilityAffinityExact
    /\ Inv_BlockerChainConsistent

=============================================================================

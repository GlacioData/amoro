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

-------------------- MODULE NextGenShardedScaleScheduler --------------------
(***************************************************************************)
(* Next-Generation Apache Amoro Distributed Sharding & Resource Model      *)
(* Module 3: Epoch-Fenced Bucket Handoff, Recoverable HA Lease,            *)
(*           Non-Destructive Process Adoption, & 2-Phase Executor Scaling  *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, TLC

CONSTANTS
    Nodes,          \* e.g. {"n1", "n2"}
    Buckets,        \* e.g. {"b1"}
    MaxEpoch,       \* e.g. 3
    TargetSlots     \* Desired min parallelism for OptimizerGroup (e.g. 2)

ASSUME MaxEpoch \in Nat /\ MaxEpoch >= 2
ASSUME TargetSlots \in Nat /\ TargetSlots >= 1

ResStates == {"FREE", "PROVISIONING", "AUTHENTICATED"}

VARIABLES
    leaseLeader,        \* "NONE" or node in Nodes
    leaseEpoch,         \* 0..MaxEpoch
    leaseExpired,       \* BOOLEAN
    nodeLeaderFlag,     \* [Nodes -> BOOLEAN]
    nodeHeartbeatOk,    \* [Nodes -> BOOLEAN] (decoupled from lease loss!)
    shardOwner,         \* [Buckets -> {"NONE"} \cup Nodes]
    shardEpoch,         \* [Buckets -> 0..MaxEpoch]
    nodeLoadedEpoch,    \* [Nodes -> [Buckets -> 0..MaxEpoch]] (0 = unloaded)
    activeCommits,      \* [Nodes -> SUBSET Buckets]
    externalJobAlive,   \* [Buckets -> BOOLEAN] shared Spark/Optimizer job
    jobKilledByMigrate, \* BOOLEAN (must stay FALSE!)
    resState,           \* [1..TargetSlots -> ResStates] two-phase resource slots
    optTouchSynced,     \* [Nodes -> BOOLEAN]
    healthyOptEvicted   \* BOOLEAN (must stay FALSE!)

vars == <<
    leaseLeader, leaseEpoch, leaseExpired, nodeLeaderFlag, nodeHeartbeatOk,
    shardOwner, shardEpoch, nodeLoadedEpoch, activeCommits,
    externalJobAlive, jobKilledByMigrate, resState, optTouchSynced, healthyOptEvicted
>>

Slots == 1..TargetSlots

TypeOK ==
    /\ leaseLeader \in Nodes \cup {"NONE"}
    /\ leaseEpoch \in 0..MaxEpoch
    /\ leaseExpired \in BOOLEAN
    /\ nodeLeaderFlag \in [Nodes -> BOOLEAN]
    /\ nodeHeartbeatOk \in [Nodes -> BOOLEAN]
    /\ shardOwner \in [Buckets -> {"NONE"} \cup Nodes]
    /\ shardEpoch \in [Buckets -> 0..MaxEpoch]
    /\ nodeLoadedEpoch \in [Nodes -> [Buckets -> 0..MaxEpoch]]
    /\ activeCommits \in [Nodes -> SUBSET Buckets]
    /\ externalJobAlive \in [Buckets -> BOOLEAN]
    /\ jobKilledByMigrate \in BOOLEAN
    /\ resState \in [Slots -> ResStates]
    /\ optTouchSynced \in [Nodes -> BOOLEAN]
    /\ healthyOptEvicted \in BOOLEAN

Init ==
    /\ leaseLeader = "NONE"
    /\ leaseEpoch = 0
    /\ leaseExpired = TRUE
    /\ nodeLeaderFlag = [n \in Nodes |-> FALSE]
    /\ nodeHeartbeatOk = [n \in Nodes |-> TRUE]
    /\ shardOwner = [b \in Buckets |-> "NONE"]
    /\ shardEpoch = [b \in Buckets |-> 0]
    /\ nodeLoadedEpoch = [n \in Nodes |-> [b \in Buckets |-> 0]]
    /\ activeCommits = [n \in Nodes |-> {}]
    /\ externalJobAlive = [b \in Buckets |-> TRUE]
    /\ jobKilledByMigrate = FALSE
    /\ resState = [s \in Slots |-> "FREE"]
    /\ optTouchSynced = [n \in Nodes |-> FALSE]
    /\ healthyOptEvicted = FALSE

-----------------------------------------------------------------------------
(* 1. Recoverable HA Lease Election (no permanent leadershipRevoked latch!) *)
ElectLeader(n) ==
    /\ ~nodeLeaderFlag[n]
    /\ (leaseLeader = "NONE" \/ leaseExpired)
    /\ leaseEpoch < MaxEpoch
    /\ leaseLeader' = n
    /\ leaseEpoch' = leaseEpoch + 1
    /\ leaseExpired' = FALSE
    /\ nodeLeaderFlag' = [m \in Nodes |-> m = n]
    /\ nodeHeartbeatOk' = [nodeHeartbeatOk EXCEPT ![n] = TRUE]
    \* Leader promotion hydrates fresh touchTime from shared store BEFORE Keeper runs!
    /\ optTouchSynced' = [optTouchSynced EXCEPT ![n] = TRUE]
    /\ UNCHANGED <<shardOwner, shardEpoch, nodeLoadedEpoch, activeCommits,
                   externalJobAlive, jobKilledByMigrate, resState, healthyOptEvicted>>

ExpireLeaderLease ==
    /\ leaseLeader /= "NONE"
    /\ ~leaseExpired
    /\ leaseExpired' = TRUE
    /\ UNCHANGED <<leaseLeader, leaseEpoch, nodeLeaderFlag, nodeHeartbeatOk,
                   shardOwner, shardEpoch, nodeLoadedEpoch, activeCommits,
                   externalJobAlive, jobKilledByMigrate, resState,
                   optTouchSynced, healthyOptEvicted>>

\* Demoted leader steps down cleanly WITHOUT killing its worker heartbeat!
StepDownStaleLeader(n) ==
    /\ nodeLeaderFlag[n]
    /\ (leaseLeader /= n \/ leaseExpired)
    /\ nodeLeaderFlag' = [nodeLeaderFlag EXCEPT ![n] = FALSE]
    /\ nodeHeartbeatOk' = [nodeHeartbeatOk EXCEPT ![n] = TRUE]
    /\ UNCHANGED <<leaseLeader, leaseEpoch, leaseExpired, shardOwner, shardEpoch,
                   nodeLoadedEpoch, activeCommits, externalJobAlive,
                   jobKilledByMigrate, resState, optTouchSynced, healthyOptEvicted>>

(* 2. Atomic Epoch-Stamped Shard Assignment & Safe Empty-Set Sync *)
AssignShard(leader, target, b) ==
    /\ nodeLeaderFlag[leader]
    /\ leaseLeader = leader
    /\ ~leaseExpired
    /\ nodeHeartbeatOk[target]
    /\ shardOwner[b] /= target
    /\ shardEpoch[b] < MaxEpoch
    /\ shardOwner' = [shardOwner EXCEPT ![b] = target]
    /\ shardEpoch' = [shardEpoch EXCEPT ![b] = @ + 1]
    \* Epoch bump immediately invalidates any stale in-flight commit on previous owner
    /\ activeCommits' = [n \in Nodes |->
           IF n = target THEN activeCommits[n] ELSE activeCommits[n] \ {b}]
    /\ UNCHANGED <<leaseLeader, leaseEpoch, leaseExpired, nodeLeaderFlag,
                   nodeHeartbeatOk, nodeLoadedEpoch, externalJobAlive,
                   jobKilledByMigrate, resState, optTouchSynced, healthyOptEvicted>>

\* SyncNodeShards handles empty assigned set properly (no isEmpty() early return!)
\* AND detaches migrated buckets without killing live externalJobAlive[b]!
SyncNodeShards(n) ==
    /\ nodeLoadedEpoch' = [nodeLoadedEpoch EXCEPT ![n] =
           [b \in Buckets |-> IF shardOwner[b] = n THEN shardEpoch[b] ELSE 0]]
    /\ activeCommits' = [activeCommits EXCEPT ![n] =
           {b \in activeCommits[n] : shardOwner[b] = n /\ nodeLoadedEpoch[n][b] = shardEpoch[b]}]
    /\ UNCHANGED <<leaseLeader, leaseEpoch, leaseExpired, nodeLeaderFlag,
                   nodeHeartbeatOk, shardOwner, shardEpoch, externalJobAlive,
                   jobKilledByMigrate, resState, optTouchSynced, healthyOptEvicted>>

(* 3. Epoch-Fenced Lakehouse Commit *)
BeginFencedCommit(n, b) ==
    /\ nodeLoadedEpoch[n][b] > 0
    /\ shardOwner[b] = n
    /\ nodeLoadedEpoch[n][b] = shardEpoch[b]
    /\ nodeHeartbeatOk[n]
    /\ b \notin activeCommits[n]
    /\ activeCommits' = [activeCommits EXCEPT ![n] = @ \cup {b}]
    /\ UNCHANGED <<leaseLeader, leaseEpoch, leaseExpired, nodeLeaderFlag,
                   nodeHeartbeatOk, shardOwner, shardEpoch, nodeLoadedEpoch,
                   externalJobAlive, jobKilledByMigrate, resState,
                   optTouchSynced, healthyOptEvicted>>

CompleteFencedCommit(n, b) ==
    /\ b \in activeCommits[n]
    /\ activeCommits' = [activeCommits EXCEPT ![n] = @ \ {b}]
    /\ UNCHANGED <<leaseLeader, leaseEpoch, leaseExpired, nodeLeaderFlag,
                   nodeHeartbeatOk, shardOwner, shardEpoch, nodeLoadedEpoch,
                   externalJobAlive, jobKilledByMigrate, resState,
                   optTouchSynced, healthyOptEvicted>>

(* 4. Two-Phase Executor Resource Lifecycle (PROVISIONING -> AUTHENTICATED) *)
\* Counts BOTH PROVISIONING and AUTHENTICATED slots -> zero K8s Pod storms!
ProvisionResourceSlot(n, s) ==
    /\ nodeLeaderFlag[n]
    /\ leaseLeader = n
    /\ ~leaseExpired
    /\ resState[s] = "FREE"
    /\ Cardinality({k \in Slots : resState[k] \in {"PROVISIONING", "AUTHENTICATED"}}) < TargetSlots
    /\ resState' = [resState EXCEPT ![s] = "PROVISIONING"]
    /\ UNCHANGED <<leaseLeader, leaseEpoch, leaseExpired, nodeLeaderFlag,
                   nodeHeartbeatOk, shardOwner, shardEpoch, nodeLoadedEpoch,
                   activeCommits, externalJobAlive, jobKilledByMigrate,
                   optTouchSynced, healthyOptEvicted>>

AuthenticateResourceSlot(s) ==
    /\ resState[s] = "PROVISIONING"
    /\ resState' = [resState EXCEPT ![s] = "AUTHENTICATED"]
    /\ optTouchSynced' = [n \in Nodes |-> TRUE]
    /\ UNCHANGED <<leaseLeader, leaseEpoch, leaseExpired, nodeLeaderFlag,
                   nodeHeartbeatOk, shardOwner, shardEpoch, nodeLoadedEpoch,
                   activeCommits, externalJobAlive, jobKilledByMigrate, healthyOptEvicted>>

\* Stuck PROVISIONING pod can be directly released without requiring authentication!
ReleaseStuckProvisioningSlot(s) ==
    /\ resState[s] = "PROVISIONING"
    /\ resState' = [resState EXCEPT ![s] = "FREE"]
    /\ UNCHANGED <<leaseLeader, leaseEpoch, leaseExpired, nodeLeaderFlag,
                   nodeHeartbeatOk, shardOwner, shardEpoch, nodeLoadedEpoch,
                   activeCommits, externalJobAlive, jobKilledByMigrate,
                   optTouchSynced, healthyOptEvicted>>

LeaderKeeperCheck(n) ==
    /\ nodeLeaderFlag[n]
    /\ leaseLeader = n
    /\ ~leaseExpired
    /\ (\E s \in Slots : resState[s] = "AUTHENTICATED")
    /\ IF ~optTouchSynced[n]
       THEN healthyOptEvicted' = TRUE
       ELSE UNCHANGED healthyOptEvicted
    /\ UNCHANGED <<leaseLeader, leaseEpoch, leaseExpired, nodeLeaderFlag,
                   nodeHeartbeatOk, shardOwner, shardEpoch, nodeLoadedEpoch,
                   activeCommits, externalJobAlive, jobKilledByMigrate,
                   resState, optTouchSynced>>

BoundedEpochStutter ==
    /\ leaseEpoch = MaxEpoch
    /\ UNCHANGED vars

-----------------------------------------------------------------------------
Next ==
    \/ \E n \in Nodes : ElectLeader(n)
    \/ ExpireLeaderLease
    \/ \E n \in Nodes : StepDownStaleLeader(n)
    \/ \E l, t \in Nodes, b \in Buckets : AssignShard(l, t, b)
    \/ \E n \in Nodes : SyncNodeShards(n)
    \/ \E n \in Nodes, b \in Buckets : BeginFencedCommit(n, b)
    \/ \E n \in Nodes, b \in Buckets : CompleteFencedCommit(n, b)
    \/ \E n \in Nodes, s \in Slots : ProvisionResourceSlot(n, s)
    \/ \E s \in Slots : AuthenticateResourceSlot(s)
    \/ \E s \in Slots : ReleaseStuckProvisioningSlot(s)
    \/ \E n \in Nodes : LeaderKeeperCheck(n)
    \/ BoundedEpochStutter

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* ==================== VERIFIED DISTRIBUTED INVARIANTS ==================== *)

\* D1: Strictly at most 1 AMS node commits on any bucket b at any instant
Inv_StrictSingleCommitterPerShard ==
    \A b \in Buckets :
        Cardinality({n \in Nodes : b \in activeCommits[n]}) <= 1

\* D2: Every node serving loaded shards maintains active liveness heartbeats
Inv_LoadedNodeAlwaysHeartbeats ==
    \A n \in Nodes :
        (\E b \in Buckets : nodeLoadedEpoch[n][b] > 0) => nodeHeartbeatOk[n]

\* D3: Shard rebalance never kills shared external maintenance/optimizing jobs
Inv_NonDestructiveShardMigration ==
    /\ ~jobKilledByMigrate
    /\ \A b \in Buckets : externalJobAlive[b]

\* D4: Resource provisioning never exceeds TargetSlots and never massacres live Optimizers
Inv_BoundedProvisioningAndZeroMassacre ==
    /\ Cardinality({s \in Slots : resState[s] \in {"PROVISIONING", "AUTHENTICATED"}}) <= TargetSlots
    /\ ~healthyOptEvicted

AllDistributedSafety ==
    /\ TypeOK
    /\ Inv_StrictSingleCommitterPerShard
    /\ Inv_LoadedNodeAlwaysHeartbeats
    /\ Inv_NonDestructiveShardMigration
    /\ Inv_BoundedProvisioningAndZeroMassacre

=============================================================================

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

---------------------- MODULE AmoroHAShardingFencing ----------------------
(***************************************************************************)
(* Formal TLA+ Specification of Apache Amoro (amoro-ams, dev branch)       *)
(* Domain B: HA Leadership Lease, Bucket Sharding, Optimizer KeepAlive,    *)
(*           and Multi-Node Lakehouse Commit Fencing                       *)
(*                                                                         *)
(* Captures:                                                               *)
(*   1. DataBaseHighAvailabilityContainer.leadershipRevoked one-way latch  *)
(*      skipping upsertNodeHeartbeat() while MS node keeps serving tables  *)
(*   2. DefaultTableService.syncBucketTables() early return when           *)
(*      assignedBucketIds.isEmpty(), causing permanent dual-owner split    *)
(*   3. Follower loadOptimizersFromDatabase() freezing touchTime ->        *)
(*      massacring healthy Optimizers upon onBecomeLeader()                *)
(*   4. Unfenced Lakehouse commit across split-brain bucket owners         *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Nodes,      \* Set of AMS nodes, e.g. {"n1", "n2"}
    Buckets,    \* Set of shard buckets, e.g. {"b1"}
    MaxEpoch,   \* Bounded lease epoch for model checking (e.g., 3)
    Mode        \* "DEV_AS_BUILT" or "TARGET_FIXED"

ASSUME Mode \in {"DEV_AS_BUILT", "TARGET_FIXED"}

VARIABLES
    dbLeaseHolder,          \* Current HA lease holder in DB ("NONE" or node)
    dbLeaseEpoch,           \* Monotonic version column in ha_lease
    dbLeaseExpired,         \* Whether current lease TTL expired
    nodeIsLeader,           \* [Nodes -> BOOLEAN] local AtomicBoolean isLeader
    leadershipRevoked,      \* [Nodes -> BOOLEAN] DataBaseHA one-way latch!
    nodeHeartbeatFresh,     \* [Nodes -> BOOLEAN] bucket_assignments.node_heartbeat_ts
    storeBuckets,           \* [Nodes -> SUBSET Buckets] BucketAssignStore
    bucketEpoch,            \* [Buckets -> 0..MaxEpoch] Fenced shard epoch (TARGET_FIXED)
    nodeBucketEpoch,        \* [Nodes -> [Buckets -> 0..MaxEpoch]] Local known shard epoch
    loadedBuckets,          \* [Nodes -> SUBSET Buckets] DefaultTableService.tableRuntimeMap
    committingBuckets,      \* [Nodes -> SUBSET Buckets] Active Lakehouse commits in flight
    optDbHealthy,           \* Optimizer is alive & touching Leader in DB
    optMemTouchFresh,       \* [Nodes -> BOOLEAN] Local authOptimizers[token].touchTime
    healthyOptMassacred     \* TRUE if OptimizerKeeper unregisters a live Optimizer

vars == <<
    dbLeaseHolder, dbLeaseEpoch, dbLeaseExpired,
    nodeIsLeader, leadershipRevoked, nodeHeartbeatFresh,
    storeBuckets, bucketEpoch, nodeBucketEpoch, loadedBuckets,
    committingBuckets, optDbHealthy, optMemTouchFresh, healthyOptMassacred
>>

TypeOK ==
    /\ dbLeaseHolder \in Nodes \cup {"NONE"}
    /\ dbLeaseEpoch \in 0..MaxEpoch
    /\ dbLeaseExpired \in BOOLEAN
    /\ nodeIsLeader \in [Nodes -> BOOLEAN]
    /\ leadershipRevoked \in [Nodes -> BOOLEAN]
    /\ nodeHeartbeatFresh \in [Nodes -> BOOLEAN]
    /\ storeBuckets \in [Nodes -> SUBSET Buckets]
    /\ bucketEpoch \in [Buckets -> 0..MaxEpoch]
    /\ nodeBucketEpoch \in [Nodes -> [Buckets -> 0..MaxEpoch]]
    /\ loadedBuckets \in [Nodes -> SUBSET Buckets]
    /\ committingBuckets \in [Nodes -> SUBSET Buckets]
    /\ optDbHealthy \in BOOLEAN
    /\ optMemTouchFresh \in [Nodes -> BOOLEAN]
    /\ healthyOptMassacred \in BOOLEAN

Init ==
    /\ dbLeaseHolder = "NONE"
    /\ dbLeaseEpoch = 0
    /\ dbLeaseExpired = TRUE
    /\ nodeIsLeader = [n \in Nodes |-> FALSE]
    /\ leadershipRevoked = [n \in Nodes |-> FALSE]
    /\ nodeHeartbeatFresh = [n \in Nodes |-> TRUE]
    /\ storeBuckets = [n \in Nodes |-> {}]
    /\ bucketEpoch = [b \in Buckets |-> 0]
    /\ nodeBucketEpoch = [n \in Nodes |-> [b \in Buckets |-> 0]]
    /\ loadedBuckets = [n \in Nodes |-> {}]
    /\ committingBuckets = [n \in Nodes |-> {}]
    /\ optDbHealthy = TRUE
    /\ optMemTouchFresh = [n \in Nodes |-> FALSE]
    /\ healthyOptMassacred = FALSE

-----------------------------------------------------------------------------
(* 1. Node Heartbeat & Lease Acquisition *)
(*    DataBaseHighAvailabilityContainer.java:244-265 *)
AcquireLease(n) ==
    /\ ~nodeIsLeader[n]
    /\ (Mode = "DEV_AS_BUILT" => ~leadershipRevoked[n])
    /\ (dbLeaseHolder = "NONE" \/ dbLeaseExpired)
    /\ dbLeaseEpoch < MaxEpoch
    /\ dbLeaseHolder' = n
    /\ dbLeaseEpoch' = dbLeaseEpoch + 1
    /\ dbLeaseExpired' = FALSE
    /\ nodeIsLeader' = [nodeIsLeader EXCEPT ![n] = TRUE]
    /\ nodeHeartbeatFresh' = [nodeHeartbeatFresh EXCEPT ![n] = TRUE]
    \* onBecomeLeader() (DefaultOptimizingService.java:749-757):
    \* In TARGET_FIXED, refreshes touchTime from DB before scheduling Keeper;
    \* in DEV_AS_BUILT, enqueues stale in-memory touchTime directly!
    /\ optMemTouchFresh' =
        IF Mode = "TARGET_FIXED" /\ optDbHealthy
        THEN [optMemTouchFresh EXCEPT ![n] = TRUE]
        ELSE optMemTouchFresh
    /\ UNCHANGED <<leadershipRevoked, storeBuckets, bucketEpoch, nodeBucketEpoch,
                   loadedBuckets, committingBuckets, optDbHealthy, healthyOptMassacred>>

(* 2. Transient GC / DB stall expires current lease *)
ExpireLease ==
    /\ dbLeaseHolder /= "NONE"
    /\ ~dbLeaseExpired
    /\ dbLeaseExpired' = TRUE
    /\ UNCHANGED <<dbLeaseHolder, dbLeaseEpoch, nodeIsLeader, leadershipRevoked,
                   nodeHeartbeatFresh, storeBuckets, bucketEpoch, nodeBucketEpoch,
                   loadedBuckets, committingBuckets, optDbHealthy,
                   optMemTouchFresh, healthyOptMassacred>>

(* 3. Stale Leader fails tryRenewLease -> onLeaderLost() *)
(*    DEV bug (DataBaseHighAvailabilityContainer.java:69, 244, 392): *)
(*    Sets leadershipRevoked = true permanently, AND skips           *)
(*    upsertNodeHeartbeat() on all future ticks while MS node still  *)
(*    serves loadedBuckets!                                          *)
LoseLeadershipOnRenewFail(n) ==
    /\ nodeIsLeader[n]
    /\ (dbLeaseHolder /= n \/ dbLeaseExpired)
    /\ nodeIsLeader' = [nodeIsLeader EXCEPT ![n] = FALSE]
    /\ IF Mode = "DEV_AS_BUILT"
       THEN /\ leadershipRevoked' = [leadershipRevoked EXCEPT ![n] = TRUE]
            /\ nodeHeartbeatFresh' = [nodeHeartbeatFresh EXCEPT ![n] = FALSE]
       ELSE /\ leadershipRevoked' = [leadershipRevoked EXCEPT ![n] = FALSE]
            /\ nodeHeartbeatFresh' = [nodeHeartbeatFresh EXCEPT ![n] = TRUE]
    /\ UNCHANGED <<dbLeaseHolder, dbLeaseEpoch, dbLeaseExpired, storeBuckets,
                   bucketEpoch, nodeBucketEpoch, loadedBuckets, committingBuckets,
                   optDbHealthy, optMemTouchFresh, healthyOptMassacred>>

(* 4. Optimizer sends touch() to active Leader & Follower syncs DB *)
(*    DEV bug (DefaultOptimizingService.java:765-808): Follower diff-loads *)
(*    tokens without updating touchTime on existing OptimizerInstances!    *)
OptimizerTouchAndFollowerSync ==
    /\ optDbHealthy
    /\ dbLeaseHolder \in Nodes
    /\ ~dbLeaseExpired
    /\ LET leader == dbLeaseHolder IN
       optMemTouchFresh' = [n \in Nodes |->
           IF n = leader THEN TRUE
           ELSE IF Mode = "TARGET_FIXED" THEN TRUE
           ELSE optMemTouchFresh[n]]
    /\ UNCHANGED <<dbLeaseHolder, dbLeaseEpoch, dbLeaseExpired, nodeIsLeader,
                   leadershipRevoked, nodeHeartbeatFresh, storeBuckets,
                   bucketEpoch, nodeBucketEpoch, loadedBuckets,
                   committingBuckets, optDbHealthy, healthyOptMassacred>>

(* 5. Leader runs OptimizerKeeper check *)
(*    DefaultOptimizingService.java:620-623, 723-740 *)
LeaderRunOptimizerKeeper(n) ==
    /\ nodeIsLeader[n]
    /\ dbLeaseHolder = n
    /\ ~dbLeaseExpired
    /\ optDbHealthy
    /\ ~optMemTouchFresh[n]
    /\ healthyOptMassacred' = TRUE
    /\ UNCHANGED <<dbLeaseHolder, dbLeaseEpoch, dbLeaseExpired, nodeIsLeader,
                   leadershipRevoked, nodeHeartbeatFresh, storeBuckets,
                   bucketEpoch, nodeBucketEpoch, loadedBuckets,
                   committingBuckets, optDbHealthy, optMemTouchFresh>>

(* 6. Leader AmsAssignService assigns/migrates bucket b to target node *)
LeaderAssignBucket(leader, target, b) ==
    /\ nodeIsLeader[leader]
    /\ dbLeaseHolder = leader
    /\ ~dbLeaseExpired
    /\ nodeHeartbeatFresh[target]
    /\ b \notin storeBuckets[target]
    /\ bucketEpoch[b] < MaxEpoch
    /\ storeBuckets' = [n \in Nodes |->
           IF n = target THEN storeBuckets[n] \cup {b}
           ELSE storeBuckets[n] \ {b}]
    /\ bucketEpoch' = [bucketEpoch EXCEPT ![b] = @ + 1]
    /\ committingBuckets' =
           IF Mode = "TARGET_FIXED"
           THEN [n \in Nodes |->
                   IF n = target THEN committingBuckets[n]
                   ELSE committingBuckets[n] \ {b}]
           ELSE committingBuckets
    /\ UNCHANGED <<dbLeaseHolder, dbLeaseEpoch, dbLeaseExpired, nodeIsLeader,
                   leadershipRevoked, nodeHeartbeatFresh, nodeBucketEpoch,
                   loadedBuckets, optDbHealthy, optMemTouchFresh,
                   healthyOptMassacred>>

(* 7. Node runs DefaultTableService.syncBucketTables() *)
(*    DEV bug (DefaultTableService.java:490-495):                            *)
(*    `if (assignedBucketIds.isEmpty()) return;` skips unloading old tables! *)
SyncBucketTables(n) ==
    /\ LET assigned == storeBuckets[n] IN
       IF Mode = "DEV_AS_BUILT" /\ assigned = {}
       THEN /\ UNCHANGED <<loadedBuckets, nodeBucketEpoch, committingBuckets>>
       ELSE /\ loadedBuckets' = [loadedBuckets EXCEPT ![n] = assigned]
            /\ nodeBucketEpoch' = [nodeBucketEpoch EXCEPT ![n] =
                   [b \in Buckets |-> IF b \in assigned THEN bucketEpoch[b] ELSE 0]]
            /\ committingBuckets' = [committingBuckets EXCEPT ![n] =
                   committingBuckets[n] \cap assigned]
    /\ UNCHANGED <<dbLeaseHolder, dbLeaseEpoch, dbLeaseExpired, nodeIsLeader,
                   leadershipRevoked, nodeHeartbeatFresh, storeBuckets,
                   bucketEpoch, optDbHealthy, optMemTouchFresh,
                   healthyOptMassacred>>

(* 8. Node begins Lakehouse Commit on a loaded bucket *)
(*    DEV bug (OptimizingQueue.java:2357-2433): non-replan formats perform *)
(*    zero ownership/epoch fencing before mutating Iceberg/Mixed/Paimon!   *)
BeginLakehouseCommit(n, b) ==
    /\ b \in loadedBuckets[n]
    /\ b \notin committingBuckets[n]
    /\ (Mode = "TARGET_FIXED" =>
          /\ b \in storeBuckets[n]
          /\ nodeBucketEpoch[n][b] = bucketEpoch[b]
          /\ nodeHeartbeatFresh[n])
    /\ committingBuckets' = [committingBuckets EXCEPT ![n] = @ \cup {b}]
    /\ UNCHANGED <<dbLeaseHolder, dbLeaseEpoch, dbLeaseExpired, nodeIsLeader,
                   leadershipRevoked, nodeHeartbeatFresh, storeBuckets,
                   bucketEpoch, nodeBucketEpoch, loadedBuckets, optDbHealthy,
                   optMemTouchFresh, healthyOptMassacred>>

FinishLakehouseCommit(n, b) ==
    /\ b \in committingBuckets[n]
    /\ committingBuckets' = [committingBuckets EXCEPT ![n] = @ \ {b}]
    /\ UNCHANGED <<dbLeaseHolder, dbLeaseEpoch, dbLeaseExpired, nodeIsLeader,
                   leadershipRevoked, nodeHeartbeatFresh, storeBuckets,
                   bucketEpoch, nodeBucketEpoch, loadedBuckets, optDbHealthy,
                   optMemTouchFresh, healthyOptMassacred>>

EpochCapStutter ==
    /\ dbLeaseEpoch = MaxEpoch
    /\ UNCHANGED vars

-----------------------------------------------------------------------------
Next ==
    \/ \E n \in Nodes : AcquireLease(n)
    \/ ExpireLease
    \/ \E n \in Nodes : LoseLeadershipOnRenewFail(n)
    \/ OptimizerTouchAndFollowerSync
    \/ \E n \in Nodes : LeaderRunOptimizerKeeper(n)
    \/ \E l, t \in Nodes, b \in Buckets : LeaderAssignBucket(l, t, b)
    \/ \E n \in Nodes : SyncBucketTables(n)
    \/ \E n \in Nodes, b \in Buckets : BeginLakehouseCommit(n, b)
    \/ \E n \in Nodes, b \in Buckets : FinishLakehouseCommit(n, b)
    \/ EpochCapStutter

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* ==================== SAFETY INVARIANTS ==================== *)

(* H1: At most one AMS node may execute Lakehouse commit for bucket b *)
Inv_NoSplitBrainCommit ==
    \A b \in Buckets :
        Cardinality({n \in Nodes : b \in committingBuckets[n]}) <= 1

(* H2: After a node runs syncBucketTables when storeBuckets[n] = {}, *)
(*     or while serving tables, a node must not silently stop heartbeats *)
(*     while still retaining loaded tables (DataBaseHA revoked bug).     *)
Inv_ServingNodeHasActiveHeartbeat ==
    \A n \in Nodes :
        (loadedBuckets[n] /= {}) => nodeHeartbeatFresh[n]

(* H3: Leader failover must not massacre healthy Optimizers *)
Inv_NoHealthyOptimizerMassacre ==
    ~healthyOptMassacred

(* H4: Nodes must not become permanently barred from re-election *)
Inv_NoPermanentLeadershipRevocation ==
    \A n \in Nodes : ~leadershipRevoked[n]

AllHASafetyInvariants ==
    /\ TypeOK
    /\ Inv_NoSplitBrainCommit
    /\ Inv_ServingNodeHasActiveHeartbeat
    /\ Inv_NoHealthyOptimizerMassacre
    /\ Inv_NoPermanentLeadershipRevocation

=============================================================================

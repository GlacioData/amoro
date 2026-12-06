--------------------------- MODULE PlanningAdmissionAndPayloadBudget ---------------------------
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
 *   Bounded Planning Concurrency Slots, Node-Global Single-Flight Planning Owner
 *   (planningTables) across Detach + Re-Attach / Group Change, Bounded Analysis &
 *   Payload Memory Budget, Mid-Plan Fencing with Overlapping Old/New Epoch Planners,
 *   and Strict Two-Phase Check-Before-Park Poller Wakeup (Zero Missed Wakeup).
 *)

EXTENDS Integers, FiniteSets

CONSTANTS
    Tables,         \* e.g. {1, 2, 3}
    MaxSlots,       \* e.g. 2 (bounds concurrent async planning permits)
    MaxMemBudget,   \* e.g. 2 (bounds total analysis + task payload units)
    MaxEpoch        \* e.g. 2 (config / group / ownership generation per table)

VARIABLES
    tableState,             \* [Tables -> {"IDLE","PENDING","PLANNING","EXECUTING","DETACHED"}]
    specGeneration,         \* [Tables -> 1..MaxEpoch] monotonic config/group/ownership generation
    analysisMem,            \* [Tables -> 0..1] resident FormatTableAnalysis memory units
    payloadMem,             \* [Tables -> 0..1] resident in-flight task payload memory units
    usedSlots,              \* 0..MaxSlots currently held planning semaphore permits
    usedMem,                \* 0..MaxMemBudget currently reserved node-global memory budget units
    planningOwnerGen,       \* [Tables -> 0..MaxEpoch] node-global planningTables owner generation (0 = unlocked)
    inFlightPlans,          \* [Tables -> SUBSET (1..MaxEpoch)] active planner worker threads (supports stale+live overlap!)
    waiterState,            \* "ACTIVE" | "OBSERVED" | "PARKED" (models two-phase check-before-park window!)
    genAdvancedSinceObs,    \* BOOLEAN: dispatchGen advanced after PollerObserve before lock acquisition
    waiterSignaled          \* BOOLEAN: signalAll() delivered while waiterState = "PARKED"

vars == <<
    tableState, specGeneration, analysisMem, payloadMem, usedSlots, usedMem,
    planningOwnerGen, inFlightPlans, waiterState, genAdvancedSinceObs, waiterSignaled
>>

TableStates == {"IDLE", "PENDING", "PLANNING", "EXECUTING", "DETACHED"}
WaiterStates == {"ACTIVE", "OBSERVED", "PARKED"}

RECURSIVE SumMem(_)
SumMem(S) ==
    IF S = {} THEN 0
    ELSE LET x == CHOOSE y \in S : TRUE
         IN analysisMem[x] + payloadMem[x] + SumMem(S \ {x})

RECURSIVE SumPlans(_)
SumPlans(S) ==
    IF S = {} THEN 0
    ELSE LET x == CHOOSE y \in S : TRUE
         IN Cardinality(inFlightPlans[x]) + SumPlans(S \ {x})

HasReadyExecution == \E t \in Tables : tableState[t] = "EXECUTING"

\* Producer notification primitive (models dispatchGen.incrementAndGet() + lock/signalAll())
NotifyWaiter ==
    /\ genAdvancedSinceObs' = IF waiterState = "OBSERVED" THEN TRUE ELSE genAdvancedSinceObs
    /\ waiterSignaled' = IF waiterState = "PARKED" THEN TRUE ELSE waiterSignaled

-----------------------------------------------------------------------------
Init ==
    /\ tableState = [t \in Tables |-> "IDLE"]
    /\ specGeneration = [t \in Tables |-> 1]
    /\ analysisMem = [t \in Tables |-> 0]
    /\ payloadMem = [t \in Tables |-> 0]
    /\ usedSlots = 0
    /\ usedMem = 0
    /\ planningOwnerGen = [t \in Tables |-> 0]
    /\ inFlightPlans = [t \in Tables |-> {}]
    /\ waiterState = "ACTIVE"
    /\ genAdvancedSinceObs = FALSE
    /\ waiterSignaled = FALSE

-----------------------------------------------------------------------------
\* 1a. Table refresh marks IDLE -> PENDING and reserves analysis memory if within global budget
MarkPendingWithBudget(t) ==
    /\ tableState[t] = "IDLE"
    /\ planningOwnerGen[t] = 0
    /\ usedMem + 1 <= MaxMemBudget
    /\ tableState' = [tableState EXCEPT ![t] = "PENDING"]
    /\ analysisMem' = [analysisMem EXCEPT ![t] = 1]
    /\ usedMem' = usedMem + 1
    /\ UNCHANGED <<specGeneration, payloadMem, usedSlots, planningOwnerGen,
                   inFlightPlans, waiterState, genAdvancedSinceObs, waiterSignaled>>

\* 1b. Table refresh marks IDLE -> PENDING with degraded 0-byte summary when global budget is full
MarkPendingDegraded(t) ==
    /\ tableState[t] = "IDLE"
    /\ planningOwnerGen[t] = 0
    /\ usedMem = MaxMemBudget
    /\ tableState' = [tableState EXCEPT ![t] = "PENDING"]
    /\ UNCHANGED <<specGeneration, analysisMem, payloadMem, usedSlots, usedMem,
                   planningOwnerGen, inFlightPlans, waiterState,
                   genAdvancedSinceObs, waiterSignaled>>

\* 2. Admit async planning: acquires node-global single-flight owner (planningOwnerGen) + group semaphore slot
AdmitPlanning(t) ==
    /\ tableState[t] = "PENDING"
    /\ planningOwnerGen[t] = 0
    /\ specGeneration[t] \notin inFlightPlans[t]
    /\ usedSlots < MaxSlots
    /\ tableState' = [tableState EXCEPT ![t] = "PLANNING"]
    /\ planningOwnerGen' = [planningOwnerGen EXCEPT ![t] = specGeneration[t]]
    /\ inFlightPlans' = [inFlightPlans EXCEPT ![t] = @ \union {specGeneration[t]}]
    /\ usedSlots' = usedSlots + 1
    /\ UNCHANGED <<specGeneration, analysisMem, payloadMem, usedMem,
                   waiterState, genAdvancedSinceObs, waiterSignaled>>

\* 3a. Concurrent config-disable / group-change / detach / dropTable (even mid-planning!):
\*     Bumps specGeneration, releases table's analysisMem & payloadMem, releases current planningOwnerGen
\*     (note: old-generation planner thread remains inside inFlightPlans[t] until its finally block runs!).
DetachOrDisableTable(t) ==
    /\ tableState[t] \in {"PENDING", "PLANNING", "EXECUTING"}
    /\ specGeneration[t] < MaxEpoch
    /\ LET freed == analysisMem[t] + payloadMem[t]
       IN /\ tableState' = [tableState EXCEPT ![t] = "DETACHED"]
          /\ specGeneration' = [specGeneration EXCEPT ![t] = @ + 1]
          /\ analysisMem' = [analysisMem EXCEPT ![t] = 0]
          /\ payloadMem' = [payloadMem EXCEPT ![t] = 0]
          /\ usedMem' = usedMem - freed
          /\ planningOwnerGen' = [planningOwnerGen EXCEPT ![t] = 0]
          /\ NotifyWaiter
    /\ UNCHANGED <<usedSlots, inFlightPlans, waiterState>>

\* 3b. Table re-attaches (shard migrates back, group changed to new group, or config re-enabled)
\*     EVEN WHILE an old-generation planner thread (e < specGeneration[t]) is STILL running in inFlightPlans[t]!
ReattachOrReenableTable(t) ==
    /\ tableState[t] = "DETACHED"
    /\ tableState' = [tableState EXCEPT ![t] = "IDLE"]
    /\ UNCHANGED <<specGeneration, analysisMem, payloadMem, usedSlots, usedMem,
                   planningOwnerGen, inFlightPlans, waiterState,
                   genAdvancedSinceObs, waiterSignaled>>

\* 4a. Async planner (t, g) finishes and passes generation/owner/budget fence ->
\*     publishes EXECUTING, swaps analysisMem -> payloadMem, conditionally removes planningOwnerGen, releases slot & notifies
CompletePlanPublish(t, g) ==
    /\ g \in inFlightPlans[t]
    /\ g = specGeneration[t]
    /\ planningOwnerGen[t] = g
    /\ tableState[t] = "PLANNING"
    /\ (usedMem - analysisMem[t] + 1) <= MaxMemBudget
    /\ tableState' = [tableState EXCEPT ![t] = "EXECUTING"]
    /\ usedMem' = usedMem - analysisMem[t] + 1
    /\ analysisMem' = [analysisMem EXCEPT ![t] = 0]
    /\ payloadMem' = [payloadMem EXCEPT ![t] = 1]
    /\ planningOwnerGen' = [planningOwnerGen EXCEPT ![t] = 0]
    /\ inFlightPlans' = [inFlightPlans EXCEPT ![t] = @ \ {g}]
    /\ usedSlots' = usedSlots - 1
    /\ NotifyWaiter
    /\ UNCHANGED <<specGeneration, waiterState>>

\* 4b. Async planner (t, g) finishes as stale (g < specGeneration[t] -> old thread after detach/re-attach!),
\*     empty tasks, exception, or payload budget exceeded:
\*     - Conditional CAS removal: ONLY clears planningOwnerGen[t] if planningOwnerGen[t] = g!
\*     - ONLY frees analysisMem[t] if g = specGeneration[t] (NEVER corrupts a new re-attached epoch's memory!)
\*     - Always releases its semaphore slot & notifies waiters.
CompletePlanAbortOrDiscard(t, g) ==
    /\ g \in inFlightPlans[t]
    /\ LET isCurrent == (g = specGeneration[t] /\ planningOwnerGen[t] = g /\ tableState[t] = "PLANNING")
           freed == IF isCurrent THEN analysisMem[t] ELSE 0
       IN /\ tableState' = IF isCurrent THEN [tableState EXCEPT ![t] = "IDLE"] ELSE tableState
          /\ analysisMem' = IF isCurrent THEN [analysisMem EXCEPT ![t] = 0] ELSE analysisMem
          /\ usedMem' = usedMem - freed
          /\ planningOwnerGen' = IF planningOwnerGen[t] = g
                                 THEN [planningOwnerGen EXCEPT ![t] = 0]
                                 ELSE planningOwnerGen
          /\ inFlightPlans' = [inFlightPlans EXCEPT ![t] = @ \ {g}]
          /\ usedSlots' = usedSlots - 1
          /\ NotifyWaiter
    /\ UNCHANGED <<specGeneration, payloadMem, waiterState>>

\* 5. Execution completes (commit or drain): releases payloadMem back to global budget and returns table to IDLE
FinishExecutionReleasePayload(t) ==
    /\ tableState[t] = "EXECUTING"
    /\ tableState' = [tableState EXCEPT ![t] = "IDLE"]
    /\ usedMem' = usedMem - payloadMem[t]
    /\ payloadMem' = [payloadMem EXCEPT ![t] = 0]
    /\ UNCHANGED <<specGeneration, analysisMem, usedSlots, planningOwnerGen,
                   inFlightPlans, waiterState, genAdvancedSinceObs, waiterSignaled>>

\* 6a. Two-Phase Check-Before-Park Step 1: Poller reads dispatchGen outside Condition lock
PollerObserve ==
    /\ waiterState = "ACTIVE"
    /\ ~HasReadyExecution
    /\ usedSlots > 0
    /\ waiterState' = "OBSERVED"
    /\ genAdvancedSinceObs' = FALSE
    /\ UNCHANGED <<tableState, specGeneration, analysisMem, payloadMem, usedSlots,
                   usedMem, planningOwnerGen, inFlightPlans, waiterSignaled>>

\* 6b. Two-Phase Check-Before-Park Step 2: Under Condition lock, re-checks dispatchGen & predicates!
\*     If dispatchGen advanced (or ready/drained) during the window -> abort park and retry immediately;
\*     otherwise enter PARKED waiting STRICTLY for waiterSignaled (signalAll()).
PollerParkOrRetry ==
    /\ waiterState = "OBSERVED"
    /\ IF genAdvancedSinceObs \/ HasReadyExecution \/ usedSlots = 0
       THEN /\ waiterState' = "ACTIVE"
            /\ genAdvancedSinceObs' = FALSE
            /\ UNCHANGED waiterSignaled
       ELSE /\ waiterState' = "PARKED"
            /\ waiterSignaled' = FALSE
            /\ UNCHANGED genAdvancedSinceObs
    /\ UNCHANGED <<tableState, specGeneration, analysisMem, payloadMem, usedSlots,
                   usedMem, planningOwnerGen, inFlightPlans>>

\* 7. STRICT Wakeup: a parked JVM thread ONLY wakes when waiterSignaled = TRUE (explicit signalAll()!)
WakePollerWaiter ==
    /\ waiterState = "PARKED"
    /\ waiterSignaled
    /\ waiterState' = "ACTIVE"
    /\ waiterSignaled' = FALSE
    /\ genAdvancedSinceObs' = FALSE
    /\ UNCHANGED <<tableState, specGeneration, analysisMem, payloadMem, usedSlots,
                   usedMem, planningOwnerGen, inFlightPlans>>

\* 8. Quiescent termination ONLY when all tables are settled (IDLE or DETACHED), 0 slots, waiter ACTIVE
QuiescentDone ==
    /\ \A t \in Tables : tableState[t] \in {"IDLE", "DETACHED"}
    /\ usedSlots = 0
    /\ waiterState = "ACTIVE"
    /\ UNCHANGED vars

-----------------------------------------------------------------------------
Next ==
    \/ \E t \in Tables : MarkPendingWithBudget(t)
    \/ \E t \in Tables : MarkPendingDegraded(t)
    \/ \E t \in Tables : AdmitPlanning(t)
    \/ \E t \in Tables : DetachOrDisableTable(t)
    \/ \E t \in Tables : ReattachOrReenableTable(t)
    \/ \E t \in Tables, g \in 1..MaxEpoch : CompletePlanPublish(t, g)
    \/ \E t \in Tables, g \in 1..MaxEpoch : CompletePlanAbortOrDiscard(t, g)
    \/ \E t \in Tables : FinishExecutionReleasePayload(t)
    \/ PollerObserve
    \/ PollerParkOrRetry
    \/ WakePollerWaiter
    \/ QuiescentDone

Fairness ==
    /\ \A t \in Tables : WF_vars(AdmitPlanning(t))
    /\ \A t \in Tables, g \in 1..MaxEpoch : WF_vars(CompletePlanPublish(t, g) \/ CompletePlanAbortOrDiscard(t, g))
    /\ \A t \in Tables : WF_vars(FinishExecutionReleasePayload(t))
    /\ WF_vars(PollerParkOrRetry)
    /\ WF_vars(WakePollerWaiter)

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
\* ==================== SAFETY INVARIANTS ====================

Inv_TypeOK ==
    /\ tableState \in [Tables -> TableStates]
    /\ specGeneration \in [Tables -> 1..MaxEpoch]
    /\ analysisMem \in [Tables -> 0..1]
    /\ payloadMem \in [Tables -> 0..1]
    /\ usedSlots \in 0..MaxSlots
    /\ usedMem \in 0..MaxMemBudget
    /\ planningOwnerGen \in [Tables -> 0..MaxEpoch]
    /\ inFlightPlans \in [Tables -> SUBSET (1..MaxEpoch)]
    /\ waiterState \in WaiterStates
    /\ genAdvancedSinceObs \in BOOLEAN
    /\ waiterSignaled \in BOOLEAN

\* S1: Planning semaphore slots NEVER leak and NEVER exceed MaxSlots (even with overlapping stale+live planners!)
Inv_SlotConservation ==
    usedSlots = SumPlans(Tables)

\* S2: Node-global Analysis + Payload memory budget NEVER leaks and NEVER overflows MaxMemBudget
Inv_MemoryBudgetConservation ==
    usedMem = SumMem(Tables)

\* S3: Detached tables hold ZERO memory and ZERO current-generation planning ownership
Inv_ZeroStalePlanPublish ==
    \A t \in Tables :
        /\ (tableState[t] = "DETACHED" => (analysisMem[t] = 0 /\ payloadMem[t] = 0 /\ planningOwnerGen[t] = 0))
        /\ (planningOwnerGen[t] > 0 => (planningOwnerGen[t] = specGeneration[t] /\ planningOwnerGen[t] \in inFlightPlans[t]))

\* S4: IDLE tables retain ZERO analysis or payload memory
Inv_IdleZeroRetention ==
    \A t \in Tables :
        tableState[t] = "IDLE" => (analysisMem[t] = 0 /\ payloadMem[t] = 0)

\* S5: Strict Memory-Kind Binding (analysis vs payload disjoint and bound to exact tableState)
Inv_AnalysisPayloadStateBinding ==
    \A t \in Tables :
        /\ ~(analysisMem[t] > 0 /\ payloadMem[t] > 0)
        /\ (tableState[t] \in {"PENDING", "PLANNING"} => payloadMem[t] = 0)
        /\ (tableState[t] = "EXECUTING" => (analysisMem[t] = 0 /\ payloadMem[t] = 1))

-----------------------------------------------------------------------------
\* ==================== TEMPORAL LIVENESS ====================

\* L1: Every parked poller is strictly guaranteed to wake via explicit signalAll() (ZERO missed wakeup!)
Prop_WaiterAlwaysWakes ==
    [](waiterState /= "ACTIVE" => <>(waiterState = "ACTIVE"))

\* L2: Every admitted planning thread (including stale-generation ones after detach+reattach) terminates & returns its slot
Prop_InFlightPlanAlwaysTerminates ==
    \A t \in Tables, g \in 1..MaxEpoch : [](g \in inFlightPlans[t] => <>(g \notin inFlightPlans[t]))

\* L3: Every executing table eventually completes and releases its payload memory budget
Prop_ExecutingAlwaysReleasesPayload ==
    \A t \in Tables : [](tableState[t] = "EXECUTING" => <>(payloadMem[t] = 0))

=============================================================================

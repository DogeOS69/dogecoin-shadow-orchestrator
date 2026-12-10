---------------------------- MODULE Admission ----------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS Users, Names, Ports, Warm, MaxInstances
ASSUME /\ Users # {} /\ Warm \notin Users /\ 0 \notin Users
       /\ 0 \notin Ports /\ 0 \notin Names /\ MaxInstances > 0

VARIABLE slots
vars == <<slots>>
Ids == Users \cup {Warm}
Blank == [status |-> "Unused", name |-> 0, port |-> 0, child |-> 0,
          owner |-> "None", stage |-> "None", donor |-> 0, previous |-> "None", deletingCounted |-> FALSE]
Present(i) == slots[i].status \notin {"Unused", "Deleted"}
Counted(i) == IF i = Warm
             THEN Present(i) /\ slots[i].donor = 0
             ELSE slots[i].status \in {"Starting", "Running"}
                  \/ (slots[i].status = "Deleting" /\ slots[i].deletingCounted)
Count == Cardinality({i \in Ids : Counted(i)})
Free(p) == \A i \in Ids : slots[i].port # p
NameFree(n) == \A i \in Users : ~Present(i) \/ slots[i].name # n

Init == slots = [i \in Ids |-> Blank]

\* state::admit / reserve_capacity: name, budget and insert share a lock.
Create(i, n) ==
    /\ slots[i].status = "Unused" /\ NameFree(n)
    /\ Count < MaxInstances \/ slots[Warm].status = "Ready"
    /\ slots' = [slots EXCEPT
          ![i] = [Blank EXCEPT !.status = "Starting", !.name = n,
                  !.owner = "Create", !.stage = "Reserved"],
          ![Warm] = IF Count < MaxInstances THEN @
                    ELSE [@ EXCEPT !.status = "Evicting", !.donor = i]]

FillWarm ==
    /\ slots[Warm].status = "Unused" /\ Count < MaxInstances
    /\ slots' = [slots EXCEPT ![Warm] = [Blank EXCEPT
          !.status = "Starting", !.owner = "Warm", !.stage = "Reserved"]]

\* Assigned donors retain their process and lease until teardown succeeds.
Lease(i, p) ==
    /\ slots[i].stage = "Reserved" /\ slots[i].owner # "Start" /\ Free(p)
    /\ ~\E w \in {Warm} : slots[w].donor = i
    /\ slots' = [slots EXCEPT ![i].port = p, ![i].stage = "Setup"]
Spawn(i) ==
    /\ slots[i].stage = "Setup"
    /\ slots[i].owner # "Start" \/ slots[i].status = "Starting"
    /\ slots' = [slots EXCEPT ![i].child = @ + 1, ![i].stage = "Spawned"]
Ready(i) ==
    /\ slots[i].stage = "Spawned" /\ slots[i].status = "Starting"
    /\ slots' = [slots EXCEPT ![i].status = IF i = Warm THEN "Ready" ELSE "Running",
          ![i].owner = "None", ![i].stage = "None"]

Evict ==
    /\ slots[Warm].status = "Ready"
    /\ slots' = [slots EXCEPT ![Warm].status = "Evicting"]
Evicted ==
    /\ slots[Warm].status = "Evicting"
    /\ slots' = [slots EXCEPT ![Warm] = [Blank EXCEPT !.status = "Deleted"]]

\* A failed teardown leaves capacity assigned until the caller abandons its
\* reservation and restores the donor in one instances+warm locked transaction.
EvictionFailed ==
    /\ slots[Warm].status = "Evicting" /\ slots[Warm].donor # 0
    /\ slots' = [slots EXCEPT ![slots[Warm].donor].stage = "Abandon"]
Abandon(i) ==
    /\ slots[i].stage = "Abandon"
    /\ slots' = [slots EXCEPT
          ![Warm].donor = IF @ = i THEN 0 ELSE @,
          ![i] = IF slots[i].owner # "Start" THEN [Blank EXCEPT !.status = "Deleted"]
          ELSE IF slots[i].status = "Deleting"
               THEN [@ EXCEPT !.stage = "None", !.deletingCounted = FALSE]
          ELSE [@ EXCEPT !.status = slots[i].previous, !.owner = "None",
                         !.stage = "None", !.previous = "None"]]

\* claim_ready_slot: durable metadata success transfers the SAME lease/child.
Claim(i, n) ==
    /\ slots[i].status = "Unused" /\ slots[Warm].status = "Ready" /\ NameFree(n)
    /\ slots' = [slots EXCEPT
          ![i] = [slots[Warm] EXCEPT !.status = "Running", !.name = n],
          ![Warm] = [Blank EXCEPT !.status = "Deleted"]]
ClaimPersistFailed ==
    /\ slots[Warm].status = "Ready"
    /\ slots' = [slots EXCEPT ![Warm].status = "Evicting"]

\* A health failure/panic can retain a live child; these entries do NOT count.
Fail(i) ==
    /\ slots[i].status \in {"Starting", "Running"}
    /\ slots[i].stage # "Abandon"
    /\ ~\E w \in {Warm} : slots[w].donor = i
    /\ slots' = [slots EXCEPT ![i].status = "Failed", ![i].owner = "None",
          ![i].stage = "None"]
Stop(i) ==
    /\ slots[i].status = "Running"
    /\ slots' = [slots EXCEPT ![i].status = "Stopped", ![i].child = 0]
Start(i) ==
    /\ slots[i].status \in {"Stopped", "Failed"} /\ slots[i].owner = "None"
    /\ slots[i].child = 0 /\ slots[i].port # 0
    /\ Count < MaxInstances \/ slots[Warm].status = "Ready"
    /\ slots' = [slots EXCEPT ![i].status = "Starting", ![i].owner = "Start",
          ![i].stage = "Reserved", ![i].previous = slots[i].status,
          ![Warm] = IF Count < MaxInstances THEN @
                    ELSE [@ EXCEPT !.status = "Evicting", !.donor = i]]
\* Start already owns its recovered/retained lease.
StartLease(i) ==
    /\ slots[i].stage = "Reserved" /\ slots[i].owner = "Start"
    /\ ~\E w \in {Warm} : slots[w].donor = i
    /\ slots' = [slots EXCEPT ![i].stage = "Setup"]

\* DELETE and GC use the same primitive. No admission check here in Rust.
Delete(i) ==
    /\ Present(i) /\ slots[i].status # "Deleting" /\ slots[i].stage # "Abandon"
    /\ slots' = [slots EXCEPT ![i].deletingCounted = Counted(i),
          ![i].status = "Deleting", ![i].owner = IF @ = "None" THEN "Delete" ELSE @]
Clean(i) ==
    /\ slots[i].status = "Deleting"
    /\ ~\E w \in {Warm} : slots[w].donor = i
    /\ slots' = [slots EXCEPT ![i] = [Blank EXCEPT !.status = "Deleted"]]
CleanupFailed(i) ==
    /\ slots[i].status = "Deleting"
    /\ ~\E w \in {Warm} : slots[w].donor = i
    /\ slots' = [slots EXCEPT ![i].status = "Failed", ![i].owner = "None",
          ![i].stage = "None"]

Next == \/ \E i \in Users, n \in Names : Create(i, n) \/ Claim(i, n)
        \/ FillWarm \/ Evict \/ Evicted \/ EvictionFailed \/ ClaimPersistFailed
        \/ \E i \in Ids : (\E p \in Ports : Lease(i, p)) \/ Spawn(i) \/ Ready(i)
        \/ \E i \in Users : Fail(i) \/ Stop(i) \/ Start(i) \/ StartLease(i)
                              \/ Delete(i) \/ Clean(i) \/ CleanupFailed(i) \/ Abandon(i)
Spec == Init /\ [][Next]_vars

TypeOK == slots \in [Ids -> [status : {"Unused", "Starting", "Ready", "Running",
                     "Stopped", "Failed", "Deleting", "Deleted", "Evicting"},
                     name : Names \cup {0}, port : Ports \cup {0}, child : 0..2,
                     owner : {"None", "Create", "Start", "Delete", "Warm"},
                     stage : {"None", "Reserved", "Setup", "Spawned", "Abandon"},
                     donor : Users \cup {0}, previous : {"None", "Stopped", "Failed"},
                     deletingCounted : BOOLEAN]]
UniqueNames == \A i, j \in Users :
    (i # j /\ Present(i) /\ Present(j)) => slots[i].name # slots[j].name
UniquePorts == \A i, j \in Ids :
    (i # j /\ slots[i].port # 0) => slots[i].port # slots[j].port
OneProcess == \A i \in Ids : slots[i].child <= 1
ProcessHasLease == \A i \in Ids : slots[i].child > 0 => slots[i].port # 0
DeletedStaysGone == \A i \in Ids :
    slots[i].status = "Deleted" => slots[i] = [Blank EXCEPT !.status = "Deleted"]
Capacity == Count <= MaxInstances
=============================================================================

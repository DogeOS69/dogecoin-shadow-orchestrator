----------------------------- MODULE Recovery -----------------------------
EXTENDS Naturals, FiniteSets
CONSTANTS Backend, AllowStart
ASSUME /\ Backend \in {"Local", "Prepared"} /\ AllowStart \in BOOLEAN
VARIABLES disk, table, leases, blocked, observed, recoveryBad
vars == <<disk, table, leases, blocked, observed, recoveryBad>>
Ids == {1, 2}
Ports == {1, 2, 3, 4}
Pairs == {{1, 2}, {2, 3}, {3, 4}}
Statuses == {"Starting", "Running", "Stopped", "Failed", "Deleting"}
Live(i) == table[i] \in {"Starting", "Running", "Deleting"}
Present(i) == table[i] \notin {"Unseen", "Deleted"}
Held(i) == {p \in Ports : leases[p] = i}

Init == /\ disk \in [Ids -> [status : Statuses, name : {1, 2}, ports : Pairs, directory : {"Plain", "Claimed", "Warm"}]]
        /\ table = [i \in Ids |-> "Unseen"]
        /\ leases = [p \in Ports |-> 0]
        /\ blocked = [i \in Ids |-> FALSE]
        /\ observed = [i \in Ids |-> "None"]
        /\ recoveryBad = FALSE

\* recover_from_metadata, followed by recover_dir's collision checks.
Recover(i, runtime) ==
    /\ table[i] = "Unseen"
    /\ LET forbidden == disk[i].status \in {"Failed", "Deleting"}
           proposed == IF forbidden THEN "Failed"
                       ELSE IF Backend = "Local" THEN "Stopped"
                       ELSE CASE runtime = "Good" -> "Running"
                              [] runtime = "Forward" -> "Starting"
                              [] runtime = "Missing" -> "Failed"
                              [] OTHER -> disk[i].status
           nameConflict == \E j \in Ids : Present(j) /\ disk[j].name = disk[i].name
           portConflict == \E p \in disk[i].ports : leases[p] # 0
           final == IF disk[i].directory = "Warm" THEN "Deleted"
                    ELSE IF nameConflict \/ (Backend = "Local" /\ portConflict)
                    THEN "Failed" ELSE proposed
       IN /\ table' = [table EXCEPT ![i] = final]
          /\ leases' = [p \in Ports |-> IF final # "Deleted" /\ p \in disk[i].ports /\ leases[p] = 0
                                        THEN i ELSE leases[p]]
          /\ blocked' = [blocked EXCEPT ![i] = (Backend = "Prepared" /\ runtime = "Unavailable" /\ ~forbidden)]
          /\ observed' = [observed EXCEPT ![i] = runtime]
          /\ recoveryBad' = recoveryBad \/ (forbidden /\ final = "Running")
    /\ UNCHANGED disk

\* reserve_ports can return a PARTIAL lease. Dropping it releases only the
\* ports it actually owns, even if its metadata names another entry's ports.
Delete(i) ==
    /\ \A j \in Ids : table[j] # "Unseen"
    /\ Present(i)
    /\ table' = [table EXCEPT ![i] = "Deleted"]
    /\ leases' = [p \in Ports |-> IF leases[p] = i THEN 0 ELSE leases[p]]
    /\ UNCHANGED <<disk, blocked, observed, recoveryBad>>

\* API and auto-start require complete leases and recheck active names while
\* holding the table lock, before publishing the Starting reservation.
Start(i) ==
    /\ AllowStart /\ Backend = "Local"
    /\ \A j \in Ids : table[j] # "Unseen"
    /\ table[i] \in {"Stopped", "Failed"}
    /\ \A j \in Ids : j = i \/ ~Live(j) \/ disk[j].name # disk[i].name
    /\ \A p \in disk[i].ports : leases[p] \in {0, i}
    /\ table' = [table EXCEPT ![i] = "Running"]
    /\ leases' = [p \in Ports |-> IF p \in disk[i].ports THEN i ELSE leases[p]]
    /\ UNCHANGED <<disk, blocked, observed, recoveryBad>>

Next == (\E i \in Ids, r \in {"Good", "Forward", "Missing", "Unavailable"} : Recover(i, r))
        \/ (\E i \in Ids : Delete(i) \/ Start(i))
Spec == Init /\ [][Next]_vars
TypeOK == /\ disk \in [Ids -> [status : Statuses, name : {1, 2}, ports : Pairs, directory : {"Plain", "Claimed", "Warm"}]]
          /\ table \in [Ids -> Statuses \cup {"Unseen", "Deleted"}]
          /\ leases \in [Ports -> Ids \cup {0}] /\ recoveryBad \in BOOLEAN
          /\ blocked \in [Ids -> BOOLEAN]
          /\ observed \in [Ids -> {"None", "Good", "Forward", "Missing", "Unavailable"}]
UnverifiedBlocksWrites == \A i \in Ids :
    (Backend = "Prepared" /\ observed[i] = "Unavailable" /\ table[i] = "Running") => blocked[i]
StaleWarmRemoved == \A i \in Ids :
    (disk[i].directory = "Warm" /\ table[i] # "Unseen") => table[i] = "Deleted"
NoRecoveryPromotion == ~recoveryBad
LocalLiveOwnsPorts == \A i \in Ids :
    (Backend = "Local" /\ Live(i)) => Held(i) = disk[i].ports
NoLivePortCollision == Backend = "Local" =>
    \A i, j \in Ids : (i # j /\ Live(i) /\ Live(j)) => disk[i].ports \cap disk[j].ports = {}
UniqueLiveNames == \A i, j \in Ids :
    (i # j /\ Live(i) /\ Live(j)) => disk[i].name # disk[j].name
LeaseHasRecord == \A p \in Ports : leases[p] # 0 => Present(leases[p])
=============================================================================

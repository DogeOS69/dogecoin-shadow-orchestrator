---------------------------- MODULE Lifecycle ----------------------------
EXTENDS Naturals, FiniteSets
CONSTANT Backend
ASSUME Backend \in {"Local", "Prepared"}
VARIABLE x
vars == <<x>>

\* One UUID, two competing chain callers. Freshness bits represent equality
\* with a captured generation, not a wrapping counter. A transition invalidates
\* both snapshots. There is only one health probe and one resume in flight.
Init == x = [status |-> "Starting", owner |-> "Create", stage |-> "Preflight",
    child |-> 0, lease |-> TRUE, chain |-> 0, cleaners |-> {},
    intent |-> FALSE, keep |-> FALSE, pending |-> FALSE,
    outcome |-> "None", tombstone |-> FALSE,
    probe |-> FALSE, healthFresh |-> FALSE, failures |-> 0, degraded |-> FALSE,
    resume |-> "None", resumeFresh |-> FALSE, cancelled |-> FALSE,
    unsafeUpdate |-> FALSE]
Invalidate(y) == [y EXCEPT !.healthFresh = FALSE, !.resumeFresh = FALSE]
Terminal(y, result) == Invalidate([y EXCEPT !.status = "Failed", !.owner = "None",
    !.stage = "Idle", !.cleaners = {}, !.pending = FALSE, !.outcome = result,
    !.chain = IF @ = 3 THEN 0 ELSE @])
BeginCleanup(y) == Invalidate([y EXCEPT !.status = "Deleting", !.stage = "Cancel",
                                          !.cleaners = @ \cup {y.owner}])

PreflightOK ==
    /\ x.stage = "Preflight"
    /\ x' = [x EXCEPT !.intent = (Backend = "Prepared"), !.stage = "Setup"]
PreflightReject ==
    /\ x.stage = "Preflight"
    /\ x' = BeginCleanup(x)
Spawn ==
    /\ Backend = "Local" /\ x.stage = "Setup"
    /\ x.owner = "Create" \/ x.status = "Starting"
    /\ x' = [x EXCEPT !.child = @ + 1, !.stage = "Result"]
StartAborted ==
    /\ x.owner = "Start" /\ x.stage = "Setup" /\ x.status = "Deleting"
    /\ x' = BeginCleanup(x)
PreparedResult ==
    /\ Backend = "Prepared" /\ x.stage = "Setup"
    /\ x' = [x EXCEPT !.stage = "Result"]
Publish ==
    /\ x.stage = "Result"
    /\ x' = IF x.status = "Starting"
             THEN Invalidate([x EXCEPT !.status = "Running", !.owner = "None",
                             !.stage = "Idle"])
             ELSE BeginCleanup(x)
SetupFailed ==
    /\ x.owner = "Create" /\ x.stage \in {"Setup", "Result"}
    /\ x' = BeginCleanup(x)
StartFailed(stopped) ==
    /\ x.owner = "Start" /\ x.stage \in {"Setup", "Result"}
    /\ x' = IF x.status = "Deleting" THEN BeginCleanup(x)
             ELSE Terminal([x EXCEPT !.child = IF stopped THEN 0 ELSE @], "OPERATION_FAILED")
UncertainCreate ==
    /\ Backend = "Prepared" /\ x.owner = "Create" /\ x.stage = "Setup"
    /\ x' = BeginCleanup([x EXCEPT !.keep = TRUE])
Panic ==
    /\ x.owner # "None"
    /\ x' = Terminal(x, IF x.pending THEN "CLEANUP_FAILED" ELSE "OPERATION_FAILED")

\* API and auto-start share the CAS; only the API may start Failed.
Start ==
    /\ Backend = "Local" /\ x.owner = "None"
    /\ x.status \in {"Stopped", "Failed"} /\ x.child = 0 /\ x.lease
    /\ x' = Invalidate([x EXCEPT !.status = "Starting", !.owner = "Start",
                                     !.stage = "Setup"])
\* Admission and port completion for this start are checked in Admission.

\* Two chain callers must take the same mutex and recheck Running+health.
ChainEnter(c) ==
    /\ x.status = "Running" /\ ~x.degraded /\ x.chain = 0
    /\ x' = [x EXCEPT !.chain = c]
ChainExit ==
    /\ x.chain \in {1, 2}
    /\ x' = [x EXCEPT !.chain = 0]
Delete ==
    /\ x.status \notin {"Deleted", "Deleting"} /\ x.chain = 0
    /\ x' = IF x.owner = "None"
             THEN BeginCleanup([x EXCEPT !.owner = "Delete", !.pending = TRUE,
                                              !.outcome = "None", !.keep = FALSE, !.chain = 3])
             ELSE Invalidate([x EXCEPT !.status = "Deleting", !.pending = TRUE,
                                              !.outcome = "None"])

\* stop_forward_resume sets cancellation BEFORE awaiting acknowledgment.
CancelResume ==
    /\ x.stage = "Cancel"
    /\ x' = [x EXCEPT !.cancelled = TRUE,
             !.stage = IF x.resume = "Active" THEN "Ack" ELSE "Backend"]
ResumeAck ==
    /\ x.stage = "Ack"
    /\ x' = [x EXCEPT !.resume = "None", !.stage = "Backend"]
ResumeAckTimeout ==
    /\ x.stage = "Ack"
    /\ x' = Terminal(x, "CLEANUP_FAILED")
BackendCleanup ==
    /\ x.stage = "Backend"
    /\ x' = IF x.keep
             THEN Terminal([x EXCEPT !.keep = FALSE], "CLEANUP_RETRY_REQUIRED")
             ELSE [x EXCEPT !.child = 0, !.stage = "Remove"]
CleanupFailed ==
    /\ x.stage \in {"Backend", "Remove"}
    /\ x' = Terminal(x, "CLEANUP_FAILED")
\* A child that ignores a kill leaves the cleanup owner/lease in place;
\* stuttering at Backend abstracts the reaper's retries.
Remove ==
    /\ x.stage = "Remove"
    /\ x' = Invalidate([x EXCEPT !.status = "Deleted", !.owner = "None",
              !.stage = "Idle", !.lease = FALSE, !.cleaners = {},
              !.pending = FALSE, !.outcome = "Deleted", !.tombstone = TRUE,
              !.chain = 0])

TakeProbe ==
    /\ ~x.probe /\ x.owner = "None" /\ x.status \in {"Starting", "Running"}
    /\ x' = [x EXCEPT !.probe = TRUE, !.healthFresh = TRUE]
ApplyProbe(result) ==
    /\ x.probe
    /\ x' = IF ~x.healthFresh \/ x.owner # "None"
             THEN [x EXCEPT !.probe = FALSE]
             ELSE IF Backend = "Local"
             THEN IF result = "Missing"
                  THEN Invalidate([x EXCEPT !.probe = FALSE, !.child = 0,
                        !.status = "Failed", !.unsafeUpdate = x.status \in {"Failed", "Deleting"}])
                  ELSE [x EXCEPT !.probe = FALSE]
             ELSE CASE result = "Missing" ->
                        Invalidate([x EXCEPT !.probe = FALSE, !.status = "Failed"])
                    [] result = "Bad" ->
                        Invalidate([x EXCEPT !.probe = FALSE,
                           !.failures = IF @ < 3 THEN @ + 1 ELSE @,
                           !.degraded = (x.status = "Running" /\ x.failures >= 2)])
                    [] result = "Forward" ->
                        Invalidate([x EXCEPT !.probe = FALSE, !.status = "Starting",
                                             !.failures = 0, !.degraded = FALSE])
                    [] OTHER ->
                        Invalidate([x EXCEPT !.probe = FALSE, !.status = "Running",
                           !.failures = 0, !.degraded = FALSE,
                           !.unsafeUpdate = x.status \in {"Failed", "Deleting"}])
RegisterResume ==
    /\ Backend = "Prepared" /\ x.status = "Starting" /\ x.owner = "None"
    /\ x.resume = "None" /\ x.intent
    /\ x' = [x EXCEPT !.resume = "Active", !.resumeFresh = TRUE, !.cancelled = FALSE]
ResumeResult ==
    /\ x.resume = "Active"
    /\ x' = IF ~x.cancelled /\ x.owner = "None"
                /\ ((x.resumeFresh /\ x.status = "Starting") \/ x.status = "Failed")
             THEN Invalidate([x EXCEPT !.resume = "None", !.status = "Running",
                                      !.failures = 0, !.degraded = FALSE])
             ELSE [x EXCEPT !.resume = "None"]
\* ResumeResult means a VERIFIED height+hash result. Failed promotion here
\* is intentional; it is forbidden for recovery and stale health probes.

OwnerProgress == PreflightOK \/ PreflightReject \/ Spawn \/ StartAborted
    \/ PreparedResult \/ Publish \/ SetupFailed \/ (\E b \in BOOLEAN : StartFailed(b))
    \/ UncertainCreate \/ Panic
    \/ CancelResume \/ ResumeAck \/ ResumeAckTimeout \/ BackendCleanup
    \/ CleanupFailed \/ Remove
Next == OwnerProgress \/ Start \/ Delete \/ (\E c \in {1, 2} : ChainEnter(c))
    \/ ChainExit \/ TakeProbe \/ (\E r \in {"Good", "Bad", "Missing", "Forward"} : ApplyProbe(r))
    \/ RegisterResume \/ ResumeResult
Spec == Init /\ [][Next]_vars /\ WF_vars(OwnerProgress) /\ WF_vars(ChainExit)

TypeOK == /\ x.status \in {"Starting", "Running", "Stopped", "Failed", "Deleting", "Deleted"}
          /\ x.owner \in {"None", "Create", "Start", "Delete"}
          /\ x.stage \in {"Preflight", "Setup", "Result", "Idle", "Cancel", "Ack", "Backend", "Remove"}
          /\ x.child \in 0..2 /\ x.chain \in 0..3 /\ x.failures \in 0..3
          /\ x.cleaners \subseteq {"Create", "Start", "Delete"}
          /\ x.resume \in {"None", "Active"}
          /\ x.outcome \in {"None", "Deleted", "CLEANUP_FAILED", "CLEANUP_RETRY_REQUIRED", "OPERATION_FAILED"}
          /\ \A b \in {x.lease, x.intent, x.keep, x.pending, x.tombstone, x.probe,
                 x.healthFresh, x.degraded, x.resumeFresh, x.cancelled, x.unsafeUpdate} : b \in BOOLEAN
OneProcess == x.child <= 1
OneCleanupOwner == /\ Cardinality(x.cleaners) <= 1
                   /\ x.stage \in {"Cancel", "Ack", "Backend", "Remove"} =>
                          (x.owner # "None" /\ x.cleaners = {x.owner})
                   /\ x.cleaners # {} => x.cleaners = {x.owner}
DeletingHasOwner == x.status = "Deleting" => x.owner # "None"
NoResurrection == x.tombstone => (x.status = "Deleted" /\ x.child = 0 /\ ~x.lease)
ChildHasLease == x.child > 0 => x.lease
ChainExcludesRemoval == x.chain \in {1, 2} =>
    (x.lease /\ x.stage \notin {"Cancel", "Ack", "Backend", "Remove"})
NoStalePromotion == ~x.unsafeUpdate
UncertainRetained == x.keep => (x.intent /\ x.status # "Deleted")
CancelledCannotRun == x.stage = "Ack" => x.cancelled
DeleteTerminates == x.pending ~> ~x.pending
DeleteTerminalResult == [][(x.pending /\ ~x'.pending) =>
    (x'.status \in {"Deleted", "Failed"} /\
     x'.outcome \in {"Deleted", "CLEANUP_FAILED", "CLEANUP_RETRY_REQUIRED"})]_vars
=============================================================================

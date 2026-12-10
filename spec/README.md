# Instance lifecycle model

These bounded TLA+ models describe the implementation at `5e3ccf0` (after
PRs #18, #22, #23, #25 and #26). They check admission and warm capacity transfers,
port leases, lifecycle ownership, chain locking, health snapshots, prepared
cleanup/resume cancellation, and restart recovery. **Two requested invariants
fail in the current implementation**; see Findings below. No product behavior
is changed here.

## Run

Node >=20 and Python 3 are needed for the runner. The npm lockfile pins
`everystate` **0.4.6**, including its package integrity hash. It ships the native
Linux checker; install scripts are disabled. CI runs the same commands:

```sh
npm ci --prefix spec --ignore-scripts --no-audit --no-fund
python3 spec/check.py
```

The runner checks six passing configurations and requires the two findings to
fail with exit **12** and the specified invariant name. Unexpected success of a
finding is also an error: update the spec and expectations when fixing it.
Every run uses one worker. No graph, database, or checker output is committed.

To inspect a single result or counterexample:

```sh
spec/node_modules/.bin/everystate spec/Admission.tla
spec/node_modules/.bin/everystate -config spec/Prepared.cfg spec/Lifecycle.tla
spec/node_modules/.bin/everystate -config spec/AdmissionCapacity.cfg spec/Admission.tla
spec/node_modules/.bin/everystate -config spec/RecoveryStart.cfg spec/Recovery.tla
```

The last two commands intentionally fail. `-json` gives structured results;
`everystate --help` and `everystate conform -help` describe the CLI.

## Scenarios and bounds

| Configuration | Constants / finite domains | What the bound exercises |
| --- | --- | --- |
| `Admission.cfg` | 2 user identities, 2 names, 2 port-pair tokens, 1 warm slot, `MaxInstances=1` | Competing creates/starts/claims at the limit, same-name requests, exhausted ports, assigned and unassigned eviction |
| `AdmissionTwo.cfg` | Same domains, `MaxInstances=2` | Two simultaneous admissions and a third capacity consumer (warm slot) |
| `Lifecycle.cfg` | `Backend="Local"`; 1 UUID, 2 chain callers; child count 0..2 | Create/start/delete ownership, shared child slot, competing starts, chain serialization, stale health replies, panic and cleanup retry |
| `Prepared.cfg` | `Backend="Prepared"`; same UUID/callers, 1 resume and 1 probe | Intent, uncertain create, cleanup retention, cancellation/ack timeout, verified resume, three-failure health threshold |
| `Recovery.cfg` | `Backend="Local"`, `AllowStart=FALSE`; 2 disk records, 2 names, 3 overlapping/disjoint port pairs, 5 persisted statuses, 3 directory classes | Name/port collisions, partial leases, Failed/Deleting preservation, interrupted warm claims, lease release |
| `PreparedRecovery.cfg` | `Backend="Prepared"`, `AllowStart=FALSE`; same domains, 4 Kubernetes outcomes | Running/forward/missing/unreachable; remote pods may share host port numbers; unverified writes remain blocked |
| `AdmissionCapacity.cfg` | Admission domains, `MaxInstances=1` | Expected `Capacity` violation |
| `RecoveryStart.cfg` | Local recovery domains, `AllowStart=TRUE` | Expected `UniqueLiveNames` violation after API starts |

Two contenders are sufficient to exhibit a duplicate name/port or competing
owner; the third admission participant is the warm donor. Recovery port pairs
are `{1,2}`, `{2,3}`, `{3,4}` to cover partial overlap as well as disjoint leases.
Its directory classes are ordinary user metadata (`Plain`), user metadata next
to a leftover warm marker (`Claimed`), and stale unclaimed warm state (`Warm`).
These are exhaustive checks **within these bounds**, not a proof for arbitrary
numbers of instances. Identities are not reused after deletion. Lifecycle start,
health and resume cycles remain unbounded in time; finite freshness bits avoid
an unbounded generation counter.

## Implementation correspondence

| Model actions / state | Rust implementation |
| --- | --- |
| Admission `Create`, `Start`, `FillWarm`, `Count` | `instance/state.rs`: `admit`, `reserve_capacity`, `counts_towards_instance_limit`; `lifecycle.rs`: `start_local_instance`; `warm_pool.rs`: `create_warm_instance` |
| `Lease`, `StartLease`, `UniquePorts` | `PortLease`, `lease_ports`, `try_complete`; one Admission token represents a complete RPC/P2P pair |
| `Claim`, `ClaimPersistFailed` | `claim_ready_slot`: persist first, then atomically transfer the lease and shared child; a persist error triggers teardown |
| `Evict`, `Evicted`, `EvictionFailed`, `Abandon` | `assign_eviction`, `evict_unassigned`, `finish_assigned_eviction`, `restore_eviction`, `drop_reservation` / `give_up_start` |
| Lifecycle `owner`, `stage`, `Spawn`, `Publish`, `Panic` | `run_supervised`, `release_after_panic`, `run_create`, `run_start`; shared `ChildSlot` and spawn publication under the instance lock |
| `ChainEnter`, `ChainExit`, `Delete` | `lock_instance_for_chain_op`, `instance_write_unavailable`, `delete_instance_inner`, and `api/rpc_proxy.rs::rpc_proxy` (including an entire batch with an accepted mutation); DELETE waits for the same chain mutex, then rechecks the table |
| `BeginCleanup`, `CancelResume`, `BackendCleanup`, `Remove`, `CleanupFailed` | `cleanup_owned`, `stop_forward_resume`, `finish_removal`, `fail_cleanup`; only the current owner cleans up, and a failed cleanup retains the entry/lease |
| `PreflightOK`, `UncertainCreate`, `keep` | `prepared_volume/setup.rs` intent after validation; `should_keep_prepared_volume_after_cleanup_success` and `run_create` retain an uncertain create even when DELETE arrived |
| `TakeProbe`, `ApplyProbe`, freshness bits | `health.rs`: `current`, `check_instances_once`, `check_prepared_instance`; three consecutive failures degrade a running prepared instance |
| `RegisterResume`, `ResumeResult`, `ResumeAckTimeout` | `runtime.rs`: `try_spawn_prepared_forward_resume`, `update_prepared_forward_resume_status`, `stop_forward_resume`; cancellation prevents a late verified result from promoting Failed |
| Recovery `Recover`, `Delete`, `Start`, `leases` | `recover_from_metadata`, `recover_dir`, warm marker handling; `reserve_ports` / `PortLease::drop`; API start's complete-lease check |
| Symbolic cleanup outcomes | Internal lifecycle error codes; `api/mod.rs::ErrorResponse::serialize` wraps them as `error.code` / `error.message` / `error.retryable` after #26; the wire envelope is not modeled |
| GC | Uses the same modeled DELETE primitive (`api/gc.rs`); candidate selection/dry-run do not alter ownership |

Names remain reserved by Failed/Stopped entries. `Count` follows the code:
only user Starting/Running/Deleting entries count, along with warm slots except
assigned evictions. An assigned donor still owns its process and ports until
teardown, but its capacity belongs to the new reservation. This is an admission
budget, not a bound on all retained records or physical processes.

Recovery can intentionally retain duplicate names and port numbers as Failed.
Its uniqueness invariants therefore cover **live** statuses; local live entries
must own both host ports. Prepared pods use independent network namespaces.
Recovery also bypasses admission, so it does not assert the instance budget on
arbitrary disk inputs.

## Safety and progress

Passing checks cover unique names/leases in ordinary admission, at most one
child per instance, a lease for every local child, exactly one active cleanup
owner, chain operations retaining their resources through DELETE, tombstones
never becoming Running, stale health observations not promoting Failed/Deleting,
uncertain-create retention, and recovery never promoting persisted
Failed/Deleting. Cancellation must precede waiting for the resume acknowledgment.

`DeleteTerminates` checks that every pending DELETE reaches a terminal result,
and `DeleteTerminalResult` checks that the terminal state is Deleted or Failed.
The latter includes `CLEANUP_FAILED` and the intentional
`CLEANUP_RETRY_REQUIRED` for an uncertain prepared create. Both lifecycle
configurations use weak fairness of **owner progress** and **chain exit**.
Backend calls must eventually return (success or failure), and a child deferred
to the background reaper must eventually exit. Infinite stuttering at these
external waits is excluded by that fairness assumption. There is no promise
of successful deletion under permanent backend failure, nor of progress when
an already-running chain call never returns. Client disconnects do not cancel
owner progress. Repeated retries are allowed after a terminal failure.

A verified forward-resume result may intentionally promote an unowned Failed
entry if not cancelled. That is separate from automatic recovery or a stale
health probe, which must never do so.

## Findings

1. **DELETE can exceed the admission budget.** With `MAX_INSTANCES=1`:
   `Create(1) -> Fail(1) -> Create(2) -> Delete(1)` yields two counted entries.
   Failed did not count, but Deleting does, and DELETE does not reserve capacity.
   A warm eviction failure also restores the donor's count before the admitted
   reservation is relinquished; those calls are separate steps.
   `AdmissionCapacity.cfg` fails `Capacity` at depth 5 (including Init).
   Rust reproducer: `tla_delete_of_failed_instance_exceeds_max_instances`, which
   pauses DELETE at `DeleteBackendCleanup` and observes **2 > 1** before releasing
   and joining cleanup. This is a counterexample to the code's counted budget;
   it does not establish that DELETE spawns extra processes.
2. **API start bypasses a recovered name conflict.** Two same-name local disk
   records with disjoint port leases recover as Stopped and Failed. Auto-start
   can start the first and API start accepts the second, producing two Running
   entries with the same name. `RecoveryStart.cfg` fails `UniqueLiveNames` at
   depth 5. Rust reproducer:
   `tla_start_of_recovered_name_collision_duplicates_live_names`. It actually
   recovers metadata and invokes both start modes with a fake capability-aware
   daemon and CLI, then observes **two Running namesakes**. Exact tracked PIDs
   are killed/reaped and entries removed before the assertion.

Both regressions are `#[ignore]`d with scenario comments, so regular Rust CI
stays green while the findings remain visible. Run them individually to see
the failures (no real node, AWS, or Kubernetes needed):

```sh
CARGO_BUILD_JOBS=8 cargo +1.100.1 test --locked tla_delete_of_failed_instance_exceeds_max_instances -- --ignored
CARGO_BUILD_JOBS=8 cargo +1.100.1 test --locked tla_start_of_recovered_name_collision_duplicates_live_names -- --ignored
```

A separate product fix should update the matching model action/expectation and
make the corresponding regression non-ignored. This PR changes no product code.

## Optional Rust trace conformance

The existing `delete_during_prepared_create_is_cleaned_up_once_by_the_create`
race test emits three milestones when `SHADOW_TLA_TRACE` is set. The first
truncates that file; later milestones append JSONL. It records actual status,
owner and cleanup-intent presence, plus deletion outcome; it emits no credentials,
paths or infrastructure identifiers.

```sh
trace=$(mktemp)
SHADOW_TLA_TRACE="$trace" CARGO_BUILD_JOBS=8 cargo +1.100.1 test --locked delete_during_prepared_create_is_cleaned_up_once_by_the_create
spec/node_modules/.bin/everystate conform -config spec/Prepared.cfg -hidden 8 -trace "$trace" spec/Lifecycle.tla
rm -f "$trace"
```

The projected actions are `PreflightOK` (provisioner reached after intent was
published), `Delete` (202, still owned by Create), and `Remove` (the create owner
finished cleanup). `-hidden 8` permits unlogged setup/cancellation/backend steps
between observations. Nested `"...": 0` permits unspecified record fields. This
checks that this milestone projection has a matching model behavior; it does
not validate the entire implementation or every cleanup call. The test's existing
assertion independently checks exactly one provisioner `delete` invocation.

## Abstractions and limits

- Filesystem copies, source heights/hashes, fork cutting (#25), block import,
  HTTP validation, credentials and RPC payloads are outcome choices, not data
  models. `Good`/resume success means verified height/hash. `Bad` represents a
  running prepared RPC/height failure. Local auto-height stop/restart is abstracted
  as one successful setup with at most one live child.
- No full crash transition interrupts a running operation. Recovery starts from
  arbitrary **valid persisted metadata**, independent of the lifecycle model.
  Best-effort persistence failures, corrupt metadata/conf fallback, surviving
  OS processes across orchestrator death, PID reuse, directory fsync, and
  repeated crashes are outside these checks. Tombstones assume successful
  metadata/directory removal; these models do not prove crash-safe persistence.
- Freshness bits mean equality with a captured generation; every status change
  invalidates them. Lifecycle retains one probe and one resume; no integer
  generation wraparound or numeric operation-token reuse is modeled.
- Prepared cloud resources are represented by cleanup intent and an uncertain
  outcome, not an AWS controller. No guarantee about a volume becoming visible
  after a later retry, shell timeouts/process groups, orphan discovery, or actual
  Kubernetes deletion is claimed. Recovery models stale resources as Failed;
  configured automatic stale-resource deletion is abstracted by later DELETE.
- Admission checks interleavings of locked reservation/claim steps. Allocation,
  spawning and teardown are separate steps; successful stop+remove is collapsed
  where no other actor can acquire ownership. Recovery models actual overlapping
  port sets and lease-owner-specific release. Semaphores are abstracted as
  allowing both contenders through; throttling cannot strengthen these safety
  counterexamples. Warm setup failure is represented by eviction/teardown.
- Chain locking covers callers using the gate (mine/step/reorg/sentinel send,
  single RPC mutations and whole batches containing accepted mutations) and
  DELETE. A batch is one lock interval; element ordering, RPC-only read batches
  and remote node behavior are not modeled.

## Measured state space

Measured locally with the pinned native checker, one worker, including process
startup. No state/depth constraints or random simulation were used. Timings
vary by host; `python3 spec/check.py` prints fresh counts and elapsed seconds.


| Configuration | Generated | Distinct | Depth | Seconds | Result |
| --- | ---: | ---: | ---: | ---: | --- |
| Admission | 52,835 | 14,080 | 22 | 0.143 | Pass |
| AdmissionTwo | 127,319 | 27,112 | 25 | 0.262 | Pass |
| Lifecycle | 641 | 162 | 15 | 0.026 | Pass + liveness |
| Prepared | 1,826 | 464 | 24 | 0.031 | Pass + liveness |
| Recovery | 817,732 | 580,356 | 5 | 2.829 | Pass |
| PreparedRecovery | 813,988 | 577,524 | 5 | 2.605 | Pass |
| AdmissionCapacity | 129 | 81 | 5 | 0.026 | Expected Capacity failure |
| RecoveryStart | 789,609 | 703,432 | 5 | 3.101 | Expected UniqueLiveNames failure |

The complete runner takes about nine seconds on this host. Counterexample
counts are the search prefix at the first failure, not an exhaustive graph.

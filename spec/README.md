# Instance lifecycle model

These bounded TLA+ models describe admission and warm capacity transfers,
port leases, lifecycle ownership, chain locking, health snapshots, prepared
cleanup/resume cancellation, and restart recovery. The original models at
`32ff7a6` exposed two lifecycle bugs; both are **fixed in this PR**, including
the Rust implementation and regression tests. See Findings below.

## Run

Node >=20 and Python 3 are needed for the runner. The npm lockfile pins
`everystate` **0.4.6**, including its package integrity hash. It ships the native
Linux checker; install scripts are disabled. CI runs the same commands:

```sh
npm ci --prefix spec --ignore-scripts --no-audit --no-fund
python3 spec/check.py
```

The runner requires all eight configurations to pass. Every run uses one
worker. No graph, database, or checker output is committed.

To inspect a single result:

```sh
spec/node_modules/.bin/everystate spec/Admission.tla
spec/node_modules/.bin/everystate -config spec/Prepared.cfg spec/Lifecycle.tla
spec/node_modules/.bin/everystate -config spec/AdmissionCapacity.cfg spec/Admission.tla
spec/node_modules/.bin/everystate -config spec/RecoveryStart.cfg spec/Recovery.tla
```

All four commands should pass. `-json` gives structured results;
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
| `AdmissionCapacity.cfg` | Admission domains, `MaxInstances=1` | Checks `Capacity`, including DELETE and failed warm eviction |
| `RecoveryStart.cfg` | Local recovery domains, `AllowStart=TRUE` | Checks `UniqueLiveNames` after API starts |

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
| Admission `Create`, `Start`, `FillWarm`, `Count` | `instance/state.rs`: `admit`, `reserve_capacity`; `instance/mod.rs`: `ShadowInstance::counts_towards_instance_limit`; `lifecycle.rs`: `start_local_instance`; `warm_pool.rs`: `create_warm_instance` |
| `deletingCounted`, `Delete`, `Abandon` | `ShadowInstance::transition` retains the prior admission count; `give_up_start` returns transferred capacity to the donor before DELETE cleanup. The flag is in memory only: recovery converts persisted Deleting to Failed. |
| `Lease`, `StartLease`, `UniquePorts` | `PortLease`, `lease_ports`, `try_complete`; one Admission token represents a complete RPC/P2P pair |
| `Claim`, `ClaimPersistFailed` | `claim_ready_slot`: persist first, then atomically transfer the lease and shared child; a persist error triggers teardown |
| `Evict`, `Evicted`, `EvictionFailed`, `Abandon` | `assign_eviction`, `evict_unassigned`, `finish_assigned_eviction`, `release_evictions_of`, `drop_reservation` / `give_up_start` |
| Lifecycle `owner`, `stage`, `Spawn`, `Publish`, `Panic` | `run_supervised`, `release_after_panic`, `run_create` → `InstanceBackend::setup` (`instance/backend.rs`), `run_start`; shared `ChildSlot` and spawn publication under the instance lock |
| `ChainEnter`, `ChainExit`, `Delete` | `lock_instance_for_chain_op`, `instance_write_unavailable`, `delete_instance_inner`, and `api/rpc_proxy.rs::rpc_proxy` (including an entire batch with an accepted mutation); DELETE waits for the same chain mutex, then rechecks the table |
| `BeginCleanup`, `CancelResume`, `BackendCleanup`, `Remove`, `CleanupFailed` | `cleanup_owned`, `stop_forward_resume`, `InstanceBackend::cleanup` (`instance/backend.rs`), `finish_removal`, `fail_cleanup`; only the current owner cleans up, and a failed cleanup retains the entry/lease |
| `PreflightOK`, `UncertainCreate`, `keep` | `prepared_volume/setup.rs` intent after validation; `should_keep_prepared_volume_after_cleanup_success` and `run_create` retain an uncertain create even when DELETE arrived |
| `TakeProbe`, `ApplyProbe`, freshness bits | `health.rs`: `current`, `check_instances_once`, `check_prepared_instance`; three consecutive failures degrade a running prepared instance |
| `RegisterResume`, `ResumeResult`, `ResumeAckTimeout` | `runtime.rs`: `try_spawn_prepared_forward_resume`, `update_prepared_forward_resume_status`, `stop_forward_resume`; cancellation prevents a late verified result from promoting Failed |
| Recovery `Recover`, `Delete`, `Start`, `leases` | `recover_from_metadata`, `recover_dir`, warm marker handling; `reserve_ports` / `PortLease::drop`; API/auto-start complete-lease and active-name checks |
| Symbolic cleanup outcomes | Internal lifecycle error codes; `api/mod.rs::ErrorResponse::serialize` wraps them as `error.code` / `error.message` / `error.retryable` after #26; the wire envelope is not modeled |
| GC | Uses the same modeled DELETE primitive (`api/gc.rs`); candidate selection/dry-run do not alter ownership |

The backend interface uses enum dispatch for the two persisted backend tags.
`InstanceBackend::preflight`, `setup`, and `cleanup` select local-copy or prepared
I/O. Lifecycle ownership, admission, publication, resume cancellation, local child
stopping, and final removal remain in `lifecycle.rs`, in the same order.

Names remain reserved by Failed/Stopped entries. `Count` follows the code:
user Starting/Running entries count; Deleting retains the prior count.
Failed/Stopped to Deleting stays uncounted. Warm slots count except assigned
evictions. Failed teardown returns capacity atomically with abandoning the
user reservation, including panic and pending DELETE. An assigned donor
still owns its process and ports until teardown, but its capacity belongs to the new reservation. This is an admission
budget, not a bound on all retained records or physical processes.

Recovery can intentionally retain duplicate names and port numbers as Failed.
Its uniqueness invariants therefore cover **live** statuses; local live entries
must own both host ports. Prepared pods use independent network namespaces.
Recovery also bypasses admission, so it does not assert the instance budget on
arbitrary disk inputs. API/auto-start recheck other Starting/Running/Deleting
names under the table lock. Retained inactive namesakes may compete to start,
but only one can become live; the other receives `409 DUPLICATE_NAME` with
DELETE guidance. Create still reserves names across all retained statuses.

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

1. **DELETE admission budget — fixed in this PR.** Previously, with
   `MAX_INSTANCES=1`, `Create(1) -> Fail(1) -> Create(2) -> Delete(1)` counted
   two entries because Deleting always counted. DELETE now preserves the prior
   count, so Failed/Stopped cleanup stays uncounted without acquiring capacity.
   Starting/Running cleanup keeps its reservation. A failed assigned warm
   eviction keeps capacity assigned until the caller atomically abandons its
   reservation and restores the donor, even when DELETE is pending or the
   operation panics. `AdmissionCapacity.cfg` now passes `Capacity`; the ordinary
   admission configurations also check it. The enabled Rust regression
   `tla_delete_of_failed_instance_exceeds_max_instances` pauses backend cleanup
   and verifies the budget. Additional tests exercise failed donor teardown,
   reservation abandonment, and failed start eviction with pending DELETE.
2. **Recovered name conflict at start — fixed in this PR.** Previously, two
   same-name local records with disjoint leases recovered as Stopped and Failed,
   and both could start. Start now checks active names under the same write lock
   that publishes Starting, returning the existing `409 DUPLICATE_NAME` code
   with guidance to DELETE the conflicting record or its namesake.
   `RecoveryStart.cfg` now passes `UniqueLiveNames`. The enabled Rust regression
   `tla_start_of_recovered_name_collision_duplicates_live_names` recovers real
   metadata and invokes auto-start and API start using fake daemon/CLI fixtures.
   It verifies exactly one namesake runs and the other is refused, then permits
   retry after deleting the winner. Paused start/delete tests also verify both
   modes reject a name reserved by Starting or Deleting.

Both regressions run in regular Rust CI (no real node, AWS, or Kubernetes):

```sh
CARGO_BUILD_JOBS=8 cargo +1.100.1 test --locked tla_
```

The API and persisted metadata shapes are unchanged. The deletion count flag
is internal and need not survive restart because recovery maps Deleting to
Failed. The budget continues to describe admission, not all retained resources
or surviving processes in Failed state.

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
| Admission | 117,495 | 31,134 | 34 | 0.350 | Pass + Capacity |
| AdmissionTwo | 267,455 | 57,198 | 34 | 0.663 | Pass + Capacity |
| Lifecycle | 641 | 162 | 15 | 0.041 | Pass + liveness |
| Prepared | 1,826 | 464 | 24 | 0.034 | Pass + liveness |
| Recovery | 817,732 | 580,356 | 5 | 3.187 | Pass |
| PreparedRecovery | 813,988 | 577,524 | 5 | 2.853 | Pass |
| AdmissionCapacity | 117,495 | 31,134 | 34 | 0.340 | Pass |
| RecoveryStart | 2,444,356 | 882,436 | 5 | 6.317 | Pass |

The complete runner takes about fourteen seconds on this host. Counts cover
complete exhaustive searches within the documented finite domains.

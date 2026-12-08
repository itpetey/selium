# Design

## Context

See `proposal.md` — Why, and `stabilise-verification-timing`'s design D1 for the
locked decision this change delivers. This document covers only what is needed
to make that decision true in the tree.

Current state that shapes the approach:

- Every system guest is built from the same source as a stable, cooperative
  module. `selium-guest`'s worker export is gated on
  `feature = "multithreaded"` **and** `target_feature = "atomics"`, so a plain
  stable build silently remains a valid cooperative module even after the
  feature is enabled.
- `crates/runtime/src/multithreaded.rs` already provisions the engine's
  `WorkerPool` and owns Selium policy (stop word, worker count, reap,
  activity). The engine work (per-invocation TLS, shared-instance
  `call_indirect`) is pinned at wasmtiny `e7516150`.
- `scripts/build-all.sh` already carries the atomics recipe for the net-demo
  and mt-demo fixtures (`+atomics`, `--shared-memory`, `-Zbuild-std`, TLS and
  stack-pointer exports). No system guest uses it.
- The test harness (`crates/runtime/tests/common/mod.rs`) builds every guest it
  reads with a plain stable `cargo build --target wasm32-unknown-unknown`. The
  spine tests therefore load cooperative artifacts regardless of any manifest
  opt-in.
- Host→guest wakes have two carriers in the ABI mailbox: a 32-slot task-id ring
  (cooperative guests drain it inline) and a shared wake word plus a per-task
  parking-word table (multithreaded guests park on the wake word). The host
  treats a full ring as "skip the write; the parking-word bump delivers it".
  Nothing in the guest reads a host-bumped parking word, so that claim is
  false: a full ring drops wakes.
- An audit of every wake source found the loss above (ring generation advances,
  `WaitRegister`/`GenerationAdvance`, timers, and socket readiness all route
  through the same ring) plus four smaller cooperative-only or racy paths: the
  no-tracked-waiter host-queue fallback polls a reactor a pooled guest never
  runs; `yield_now` does not bump the parking word, so a yield racing an
  in-flight poll is dropped; a single stop notify releases one parked worker
  and the rest wait out the 250 ms park timeout; and the guest's generation
  wait map keeps a waker per spurious poll instead of one per task. It also
  confirmed that a wake-word *bump* does not release an already-parked `wait32`
  — the notify is the release, and the bump only closes the check-then-park
  race.
- Bootstrap calls the entrypoint once, records `[I32(1)]` as
  `Error::EntrypointFailed`, and otherwise never looks at the guest again. A
  pooled guest's poll-owner can error after its first park (the connector's TLS
  load awaits the store); the error is logged by the SDK, the pool exits, and
  `finish_pool` records a `ProcessExited` activity event whose text says
  "workers exited". Bootstrap has already returned success.
- Readiness milestones are descriptor-declared, activity-mirrored, observation
  only. `Runtime::observe_readiness` appends an activity event; the kernel's
  activity log is cursored and has `wait_for_activity_from`. There is no
  "startup" distinction among milestones today.

## Goals / Non-Goals

**Goals:**

- The artifacts the tests load are the shipped artifacts: all eleven system
  guests are built from the atomics path and execute on the worker pool.
- Every host→guest and guest→guest wake source reaches a parked worker
  deterministically, with no host re-poll and no bounded-margin workaround.
- Bootstrap reports a typed failure, naming the guest, when a pooled guest
  exits before becoming resident.
- Defaults (`cargo build --target wasm32-unknown-unknown`, host builds, native
  tests) keep working unchanged.

**Non-Goals:**

- No broadcast or polling wake scheme: the mailbox carrier's shape changes,
  but the delivery contract (per-task wake, notify on the shared wake word)
  does not.
- No change to `selium-shm`'s ring protocol, region layout, or single-writer
  rule.
- No removal of the cooperative path: it stays the compatibility path for
  modules without the worker entry and the engine's reference oracle.
- No retune of the engine's or kernel's internal timing; only the spines'
  test-side bounds (tasks 4.4).

## Decisions

### D1 — Execution mode is chosen by the module, the build recipe by the manifest

Decision: each of the eleven system-guest crates enables
`selium-guest/multithreaded` in its manifest. The worker export stays gated on
`target_feature = "atomics"`, so:

- a stable plain build (`cargo build --target wasm32-unknown-unknown`) compiles
  to the cooperative module as today;
- the nightly atomics recipe adds
  `--features selium-guest/nightly-wasm-atomics` plus the target/link flags and
  produces the pooled module.

`scripts/build-all.sh` gains a system-guest atomics pass using the same
`ATOMICS_RUSTFLAGS` as the mt-demo (including `--export=__stack_pointer`) and
runs it after the plain pass, so the final artifact for a system guest is the
pooled one. The test harness picks the recipe from the same manifest opt-in
(`selium-guest` declared with `features = ["multithreaded"]`) and builds
accordingly; the existing readers keep their signatures.

Rationale: the runtime already selects execution by probing the module
(`module_probe`), so the artifact itself is the contract. Keeping the feature
in the manifest and the atomics flags in the build recipe means a plain build
cannot silently claim to be pooled, and a pooled build cannot silently fall back
to cooperative execution.

Alternatives considered: (a) a guest-level `multithreaded` cargo feature
enabled only by the build script — rejected: a plain `cargo build` would then
produce a module whose execution mode no reader can infer, and the tests'
artifact freshness check would disagree with the shipped shape; (b) building
two flavours at distinct output paths — rejected: doubles the guest matrix, and
the pool is now the shipped shape, not a fixture; (c) test-only pooled
artifacts — rejected: the acceptance evidence must be the shipped artifacts.

### D2 — Host→guest task wakes are a lossless coalescing bitmap, not a ring

Decision: for a pooled guest, the host delivers a wake by setting a bit in a
wake bitmap, bumping the shared wake word, and notifying one parked worker.
A task wake sets the bucket of the task id; a generation wake sets the bucket
of the **region** that advanced (D6). The guest, on each pass, atomically
takes the bitmap and wakes every live task and every generation waiter whose
bucket was set; its pre-park re-check tests the bitmap as well as the run
queue, so a wake that lands between the drain and the park still prevents the
park. The bitmap occupies the existing
`RING_OFFSET .. WAKE_WORD_OFFSET` bytes (32 words = 1024 bits); the bucket is
`task_id % 1024`. The choice of carrier is the same cfg that gates the worker
export (`wasm32` + `multithreaded` + `target_feature = "atomics"`), so a plain
stable build of the same crate remains a cooperative guest with the ring
unchanged.

Rationale: the ring's 32-slot capacity is a **loss** bound, not a scheduling
bound. `GuestMailbox::enqueue` deliberately skips the write when the ring is
full and claims the parking-word bump delivers the wake; but the parking word
is a host-visible mirror that no guest path reads (the executor's per-task
`park_word` is guest-private, and `drain_mailbox` only consumes ring entries).
A pooled guest whose workers are all busy on one long pass therefore loses
every wake beyond the 32nd. A bitmap is the right shape for "which tasks are
pending": repeated wakes for a task coalesce (a task polls once after its last
wake and re-registers its interest), and there is no capacity to exhaust.
Hashing the bucket lets the set cover the full `u32` task-id space; a
collision costs one spurious poll, never a lost wake.

Alternatives considered: (a) enlarge the ring — rejected: a bigger bound is
still a dropped wake, which is the class this change exists to remove; (b) make
the host spin or block until the ring has room — rejected: it reintroduces
guest work on a poller thread, the coupling the rollout removes; (c) have the
guest scan the host-bumped parking words and compare them with a guest mirror —
rejected: a 1024-entry scan on every resume, a stale-counter hazard, and it
still needs a wake per bucket; (d) a host-side overflow queue drained by a new
`MailboxDrained` hostcall — rejected: a hot-path hostcall and more state for
the same property the bitmap gives statically.

The mailbox layout bytes do not change, but their meaning does for pooled
guests, so `SELIUM_ABI_VERSION` is bumped; host and guest are rebuilt in
lockstep and the existing negotiated-version check refuses mixed artifacts. The
notify remains the release for an already-parked `wait32`; the wake-word bump
only closes the check-then-park race, and the code comments that say otherwise
are corrected.

Because the shipped `guest-worker-pool` and `channel-wake-wait` requirements
still describe the parking-word bump and the per-task mailbox wake, this
change carries `MODIFIED` blocks for "Wake Delivery by Notify", "Cross-Process
Wait Registration" and "Cross-Thread Wake Delivery": on archive the main specs
say what the tree does (bitmap by task or by region, task id a label on the
pooled build, registrations dropped with their region and process).

### D3 — Close the other dropped signals the audit found

Decision: alongside the bitmap, the wake graph's remaining cooperative-only and
racy paths are closed:

- `wake_queue_waiter` with no tracked per-task waiter wakes a pooled guest's
  pool (wake-word bump + notify) instead of calling `poll_guest_until_stalled`,
  which is a no-op for a pooled guest. A guest that is not in receive re-checks
  the queue on its next pass; a spurious pass costs one empty poll.
- `yield_now` bumps the task's parking word like `wake_task` does, so a yield
  that races an in-flight poll is recovered by the poller's lost-wakeup
  re-check rather than dropped by a failed `PARKED → QUEUED` CAS.
- stop delivery notifies one waiter per active worker (the shape
  `spawn_poll_owner` already uses) instead of one, so a stopped pool joins
  without waiting out the 250 ms park timeout.
- `bootstrap_reactor`/`worker_enter` register the mailbox defensively (the
  macro's `init()` already does), and `module_probe` selects the multithreaded
  path only for a module that also declares shared memory and the atomic notify
  opcode it needs — otherwise the wake path would degrade to a 250 ms spin.
- the guest generation-wait map keeps at most one waker per parked task (the
  host table already dedupes this way), so a long-parked task cannot grow wasm
  memory without bound.
- the guest registers **every** generation wait with the host, naming the
  task when its waker carries one and task `0` otherwise: a future adapter
  may wrap the executor waker (`FuturesUnordered` gives each child its own
  waker), which carries no recoverable task id. On the cooperative build the
  reactor pass's serialised "task being polled" supplies it; the pooled build
  never does (see D6) and does not need it.
- a **task-addressed** host wake (a timer or host-queue completion, whose
  task id the guest named in its hostcall) also wakes every generation wait
  tagged with that task before queueing it — the stored waker may be the
  wrapped one, and a task-level wake alone would not resume it.
- a kernel poller registration published a socket to the OS before its entry
  existed in the poller's map. mio readiness is edge-triggered, so a FIN,
  queued bytes, or an already-queued connection raised the socket's only edge
  the instant the registration landed; the event loop takes an edge by
  removing the token's entry, found none, and dropped it (`None => {}`), so
  the EOF, the bytes, or the accept were never serviced. A registration now
  holds the entry map across its OS registration and its entry insert. This
  predates the change and sits one layer below the guest wake graph (the
  kernel poller), but it is the same failure class and it surfaced as a
  one-in-twelve failure of the workspace tests under the Linux gate.
- `note_generation_advance` wakes **every** waiter on the region instead of
  filtering on the advance's generation: a multi-memory session's request and
  reply rings share one parent region id but keep independent counters, so a
  numeric comparison misses one direction. Spurious wakes are benign.
- **wake delivery selects the pooled carrier from the spawn-time module
  probe, never from `loaded_guests`** (a dedicated `pooled_processes` record
  set at spawn, before the entrypoint runs, removed at cleanup). During the
  pooled entrypoint pass the process is not yet in `loaded_guests` even
  though its mailbox is registered and its tasks park generation waits, and
  every cooperative poll removes a guest from `loaded_guests` for the poll's
  duration; either window misroutes a wake onto the cooperative ring, which a
  pooled guest never drains — a permanently lost wake. Pinned by
  `a_pooled_process_receives_generation_wakes_through_the_bitmap_even_before_it_is_loaded`.
- **a reader treats a torn header at its cursor as a frame mid-publication,
  not an error — in the guests and in the host's outbound drains.** A writer
  reserves `next_tail` before its placeholder header is fully visible, so a
  re-poll can read the reserved-but-unwritten bytes. The blocking readers
  park (like the committed-placeholder case) and the writer's publish
  re-wakes them. The TCP and UDP outbound drains retry the same position,
  yielding and then backing off on the generation word; they used to exit on
  any read error, so one torn read killed the connection and dropped every
  reply still in the ring. The fast path makes this likelier on pooled
  guests: its per-commit notify wakes the drainer to read right behind the
  writer.
- **every receive path completes a kernel-originated handoff with ownership.**
  The kernel creates an accepted connection's stream region outside the owner
  table, so the receive must grant it to the receiver; only the re-poll after
  a park used to, so a connection already queued when the receiver's first
  receive ran (an external client reaching the listener while the guest was
  still starting) left the receiver without ownership and its attach was
  denied — the connection was dropped. The immediate receive, the re-poll and
  the sender's-wake completion now share one `hand_off_received_region`.

- **guests do not depend on `parking_lot`.** Its wasm parker only parks for
  real with the crate's `nightly` feature; without it every wasm build gets a
  parker whose `park` panics, and even the atomic one waits on a thread-local
  cell rather than the lock's own address. A cooperative guest
  never contends a lock across threads, so this never showed; the pooled QUIC
  connector died on its first contended lock (`Parking not supported on this
  platform`) and took the identity spine's control channel down with it. The
  two connectors that used it now use std's futex locks, which wait on the
  lock's own address; `no_guest_depends_on_parking_lot` guards the manifests.

- **a route watch is seeded from the route table when a row exists.** The
  watch's authoritative seed (a one-shot resolve) is taken before its
  baseline is read from the route table, so a registration that lands in
  between leaves them disagreeing; taking the table's version as the
  baseline then made the watch wait for a change newer than the registration
  itself, and the consumer parked until its readiness bound expired. Under
  cooperative bootstrap a provider's entrypoint ran to stall before its
  consumer started, so a consumer's first resolve already found the route;
  under pooled bootstrap provider and consumer boot concurrently, and a
  provider's registration RPC and its consumer's resolve RPC reach the
  pooled registry within microseconds of each other. The table record now
  wins whenever there is one (a present row seeds the watch as appeared, a
  tombstone as absent), and a row that later publishes the seeded target is
  the table catching up, not a replacement.

Rationale: these are the same failure class (a wake that a cooperative re-poll
papers over), and each is a small, local change. Fixing only the ring would
leave the spec's "host-queue handoffs" and "socket readiness" guarantees
dependent on a guest happening to poll again.

Alternatives considered: (a) leave the queue fallback and rely on the guest's
30 s receive timeout — rejected: that is a wall-clock backstop doing the work of
a wake, and the spec names host-queue handoffs explicitly; (b) make yields
self-wake through the waker — rejected: it loses the parking-word re-check and
spins; (c) accept the stop latency — rejected: the broadcast shape already
exists next to it and the timeout is observable in teardown tests.

### D4 — Bootstrap observes a descriptor-declared startup milestone

Decision: a readiness-milestone declaration carries a `startup` flag
(`ReadinessMilestoneDeclaration::startup`), so the startup claim lives in the
same list bootstrap already records; a descriptor declares at most one, and
bootstrap rejects a second. After the declaration-order spawn pass (not
between spawns), `bootstrap_system_guests` observes each pooled guest that
declares one:

1. install an activity cursor before spawning (the log is durable, so an exit
   during a later spawn is still seen);
2. wait on that one activity stream until every declared-startup guest has
   resolved — a milestone firing (also recorded as activity) or a
   `ProcessExited`;
3. an exit before the milestone is a typed
   `Error::GuestStartupFailed { guest, milestone }`, recorded with the guest's
   mirrored log tail so the diagnosis (for example the TLS-material error) is
   in the message; the guests started so far are rolled back;
4. a single reviewed liveness backstop (120 s) covers a guest that neither
   fires nor exits, and its typed `Error::GuestStartupTimedOut` names the
   guest and milestone. The value sits above the slowest declared milestone
   observed under lane load (tens of seconds after the spawn pass) by a
   factor that still keeps a silent guest from holding bootstrap for a lane's
   length; tests accelerate it through `Runtime::inject_startup_backstop`.

What a startup milestone can and cannot see:

- `route-ready` fires at the guest's `declare_attachable_by_resolution`
  hostcall, the host-visible step *before* its discovery registration RPC. It
  is therefore a proxy for "resident": a guest that declares its route but
  fails to register it is still reported resident. It is the best host-visible
  trigger without a new ABI surface (alternative (c) below), and the residual
  is recorded in `docs/known-unknowns.md`.
- `listener-bound` fires at the bind hostcall, before the first connection;
  it is named for what it observes (the milestone was first called
  `listener-accepting`, which promised more than the trigger delivers).
- Coverage: discovery, store, identity, control-plane, bridge, the three
  connectors that bind a listener (HTTP, QUIC, DNS), `http-demo` and both
  accountant entrypoints declare a startup milestone in every descriptor the
  spines boot them from. `bridge-channel` deliberately does not: it is a
  per-connection child the bridge spawns, its first act is an attach (no
  host-observable trigger exists for it), and its readiness is the pipe's
  first frame.

Guests that declare no startup milestone keep fire-and-forget bootstrap, so
failure-injection fixtures whose whole point is to be unavailable are
unaffected. Start order stays declaration order and no start is withheld,
reordered, or gated: the observation is at bootstrap's return, and it records
facts the host already observes.

Rationale: the connector's failure is asynchronous and its only deterministic
signal is its own exit. A bounded settle window cannot distinguish "slow" from
"failed" (the exact ambiguity the verification-timing change removed), and the
engine's `PoolReport` carries traps but not the guest's entrypoint result (that
result lives in a guest-private `JoinState`). Reusing readiness milestones keeps
the host dumb: the descriptor declares a fact, the host records it.

Alternatives considered: (a) a short post-pass wall-clock window — rejected:
the TLS load can take arbitrarily long on a loaded runner, and the window
either flakes or is another generous bound; (b) treat every declared readiness
milestone as startup — rejected: identity's `ca-issued` fires on the first
client onboarding, so bootstrap would block until traffic arrives; (c) add a
new "I am ready" hostcall — rejected: a new ABI surface for information the
existing host-observed triggers already carry; (d) inspect the worker pool's
exit code — rejected: the engine reports faults, not the entrypoint's
`Result`, and widening the engine's contract is the wrong side of the boundary.

### D5 — Acceptance is per-spine, not one all-guests fixture

Decision: a shared `assert_all_pooled` helper asserts
`multithreaded_worker_count(pid).is_some()` for every guest each spine
bootstraps; lanes that also bootstrap cooperative fixtures use
`assert_system_guests_pooled`, which skips a denylist of fixture names so an
unclassified fixture fails loudly instead of silently leaving a renamed system
guest unasserted. A unit test reads the eleven manifests and asserts the SDK
opt-in. The scheduling-isolation regression runs a pooled fixture that burns
CPU in one reactor pass while a timer deadline on a second guest, a channel
wake on a third and socket readiness for a fourth all land.

The pass is not a spin count racing the host: the fixture polls a gate channel
between slices of busy-work (a shared-memory load, no hostcall) and the test
opens the gate only after the wakes have landed, so the ordering it asserts —
every wake before the pass ends — holds whatever the load. A pass executed
inline on the poller thread holds the socket wake back until it ends, which
can now only happen after the gate, so the regression fails the same way a
lost wake does.

Rationale: booting all eleven guests in one fixture would need every
credential, volume and listener the separate spines already assemble, and would
duplicate their setup. Spreading the assertion across the spines covers the
same set with the existing seeds. The manifest test closes the gap a missing
spine would otherwise leave.

### D6 — Generation wakes to a pooled guest are addressed by region, never by task

Decision: when the host observes a generation advance on a region, every
**pooled** process with a waiter registered on that region receives one
**region-addressed** wake: the advanced region's bucket in the wake bitmap
(`region_id % 1024`), a wake-word bump, and one notify. The guest's worker
takes the bitmap and, for every set bucket, wakes the live tasks that hash to
it **and** every generation waiter it holds on a region that hashes to it —
through the waker each waiter stored, wrapped by a future adapter or not. The
host names no task for a generation advance. Task-addressed wakes (timers,
host-queue completions — whose task id the guest named in its own hostcall)
keep their task buckets; the two address spaces share the bitmap, and every
set bucket is resolved on both sides in the same drain pass, so a collision
costs one spurious re-poll and loses nothing. `SELIUM_ABI_VERSION` is 5.

The registry is pruned on advance (as before) and, so that it cannot outlive
what it names, when a region is freed or a process stops. The cooperative
build keeps its per-task ring carrier: its polls are serialised, so its
"task being polled" slot is sound and the registered task id is exact.

Rationale: **a pooled guest cannot name the task behind a generation wait
registered through a future adapter, and must not try.** Every wasmtiny
revision before `e751615` gave a pooled guest one shared
`__tls_base`-relative thread-local cell (its documented contract: "without it a
`__tls_base`-relative thread-local is shared across invocations"), so a
`thread_local!` "current task" was one cell for the whole pool. Reading it as
an ambient fallback attributed the connector's pump waits to whichever task
another worker happened to be polling; when that task was gone by the time
the reply's advance arrived, the host woke a dead task id, the real waiter's
stored waker was never woken, and the wait parked forever — with no registry
entry and no diagnostic. This was the HTTPS spine's intermittent stall (first
exchange, streaming exchange, and the boot-time `route did not become ready
within 120s` for the store): it needed only a second concurrently-polled task
in the same guest, which is why single-task probes and the other system
guests passed and why guest logging "fixed" it (hostcalls serialise workers).
The now-pinned `e751615` gives each worker invocation a private TLS block
instead — but only for a module exporting `__tls_base`, `__wasm_init_tls` and
a nonzero `__tls_size`, and per invocation rather than per thread — and the
design does not rest on it: addressing the wake by the region the host
already knows removes the dependency on task identity entirely.

Alternatives considered: (a) keep the ambient fallback and rely on the
engine's per-invocation TLS (`e751615`) — rejected: still a thread-local
dependency on an engine contract with preconditions, when a region-addressed
wake needs no task identity; (b) a per-worker current-task table keyed by the
worker entry's id —
rejected: the registering code (a future three layers under a reader) has no
sound way to learn its worker id without thread-local state; (c) on any
advance, re-poll every task of the guest that holds any generation wait —
rejected: a broadcast, which this change's non-goals exclude, and a hostcall
per spuriously re-polled waiter; (d) have the guest re-read every registered
region's generation word on every worker pass — rejected: the wait map holds
no mapping, threading one through the generation-wait callback widens three
crates' APIs, and it turns an edge into a per-pass poll.

## Risks / Trade-offs

- [The mailbox bitmap changes ABI semantics] → bump `SELIUM_ABI_VERSION`;
  host/guest are rebuilt in lockstep and the runtime refuses mismatched modules;
  the mailbox unit tests assert the pooled and cooperative carriers separately.
- [Bootstrap now returns only after declared startup milestones fire, which can
  expose a configuration whose guest depends on a later-declared peer] →
  no start is withheld and the backstop error names the guest and milestone;
  the config is wrong for that guest's own declaration, and the failure is
  actionable rather than a timeout in a test.
- [Atomics system guests are hostage to nightly `-Zbuild-std`] → the
  nightly is deliberately **not** pinned: every lane (CI, soak, publish, the
  local container gate) builds the guests with the latest `nightly`, so the
  platform's own guests are compiled by each new compiler and a compiler
  regression surfaces in the gate rather than behind a pin. The local
  container refreshes the channel on every run. A missing nightly or
  `rust-src` is a loud setup error and the gate's prerequisites step reports
  it as such; a workspace guard
  (`the_atomics_guest_toolchain_is_the_latest_nightly_not_a_pin`) fails if a
  script or workflow default names a dated nightly again. Rust stable stays
  dated.
- [Plain and atomics builds of one crate share an output path] → every reader
  derives the recipe from the same manifest opt-in, `build-all.sh` runs the
  atomics pass last, and the harness rebuilds when the recipe's flags change
  (cargo fingerprints include RUSTFLAGS and the toolchain).
- [The atomics recipe's `RUSTFLAGS` replaces `.cargo/config.toml`'s rustflags,
  so the `getrandom_backend="custom"` cfg is repeated by hand in two places] →
  `scripts/check-wasm-patches.sh` import-scans the pooled release modules as
  well as the plain debug connectors, so a dropped cfg is named at the guard
  instead of appearing as a guest that fails to instantiate.
- [Per-request diagnostics on the data path perturb the schedule they
  diagnose (logging masked the D6 stall)] → the connector and demo keep their
  per-request records as `debug!`, and the SDK's subscriber discards events
  below `Info` before formatting them (`log::set_max_level` raises the level
  for a deployment that needs them).
- [Edge-triggered readiness makes any publish-then-register step lossy] →
  a poller registration is one critical section over the entry map, with a
  documented lock order (`entries` before `poll`; the event loop never holds
  `poll` while it wants `entries`). Two regressions force the losing
  interleaving through a test-only seam and fail against the previous order.
- [Hash collisions cause spurious wakes, and task-id and region-id buckets
  share one bitmap] → a spurious poll is already legal for every wait path;
  it costs one empty pass and cannot lose a real wake, because every set
  bucket is resolved on both the task and the region side in the same drain.
- [Generation wakes to a pooled guest no longer name a task, so a guest that
  relied on the `WaitRegister` task id for delivery would regress] → no such
  guest exists: the SDK is the only registrant, and it stores each waiter's
  waker for the region wake to resume. The cooperative carrier is unchanged.
- [Startup observation adds boot latency] → only for guests that declare a
  startup milestone, and the wait is activity-driven; there is no fixed sleep.
- [The adjacent fixes touch hot paths] → each is local and covered by the same
  per-source regressions; the yield and queue-fallback changes are observable
  only as an extra wake, and the stop broadcast is exercised by the existing
  teardown/wedge tests.

## Migration Plan

1. Enable the opt-in and the atomics build path (D1), with the manifest test
   and per-guest module probe. The plain build keeps working; the spines are
   red until step 2.
2. Land the wake bitmap (D2) with the adjacent dropped-signal fixes (D3) and
   the per-source regressions. All spines should pass with pooled artifacts.
3. Land startup observation (D4) and the no-TLS regression.
4. Run the ignored pack and soak, retune the spines' remaining backstops, and
   update the docs; remove the six traceability waivers for this change.
5. Rollback: revert the manifest opt-in and rebuild; the cooperative path is
   unchanged and still specified. The ABI bump and the wake bitmap are one
   step and revert together.

## Open Questions

- Whether the pooled path should keep any ring fallback after the bitmap lands
  — **decided**: it keeps none. The ring bytes *become* the bitmap for a
  pooled guest (`RING_OFFSET` is `WAKE_BITS_OFFSET`), the host never enqueues
  on it for a pooled process, and the cooperative ring is unchanged.
- The exact value of the startup-observation backstop — **decided**: 120 s,
  from the observed boot latencies under lane load (see D4), reviewed like any
  other liveness bound and accelerated in tests through a fault seam.

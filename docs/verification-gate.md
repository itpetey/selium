# The verification gate

`scripts/gate.sh` is the single reproducible entry point for how this project
verifies itself. CI and a developer run the same command.

```sh
scripts/gate.sh                 # the full gate
scripts/gate.sh --quick         # everything except the ignored pack
scripts/gate.sh --soak          # the full gate plus soak/crash lanes
scripts/gate.sh --soak-only     # just the soak/crash lanes (nightly)
scripts/gate.sh --repeat 3      # run the ignored pack 3 times, flag flakes
scripts/gate.sh --native        # host subset; do not re-exec into Linux
```

On a non-Linux host the script re-execs itself inside the Linux container that
`scripts/test.sh` and `scripts/clippy.sh` already use, because parts of the
workspace only compile or behave on Linux. `--native` opts out for a quick
subset; that run says which Linux-only steps it skipped.

The container run sets `CARGO_PROFILE_DEV_DEBUG=0`: Docker's VM disk is shared
by every build volume, and full debuginfo roughly triples the artifact tree
(sufficient to fill a 60 GiB disk). The code, profiles, and tests are identical;
only backtrace line information is trimmed. CI, with its own disk, keeps the
default debuginfo.

The container follows CI's **toolchain policy**: the base image is
`rust:1.99.1`, and Rust stable is pinned (`rust-toolchain.toml`, every
workflow) because "system version" is meaningless for a toolchain on a fresh
runner. The nightly is deliberately **not** pinned: CI installs `nightly`, and
the container tracks the same channel (`SELIUM_NIGHTLY_TOOLCHAIN` defaults to
`nightly` and is refreshed with `rustup update` on every run, since the
mounted rustup volume would otherwise keep the first nightly it installed).
The atomics guests — the demo fixtures and the eleven pooled system guests —
are built on it with `-Zbuild-std`, so every gate run compiles the platform's
own guests with the newest compiler: that build is the regression test against
future compiler changes, and a pin would hide what it is there to catch. Set
`SELIUM_NIGHTLY_TOOLCHAIN` to a dated toolchain only to reproduce a failure;
`the_atomics_guest_toolchain_is_the_latest_nightly_not_a_pin` fails if a
default names a dated nightly again.

Installable **user-space tools** are deliberately not pinned. The gate uses the
system `wasm-tools` and `openspec`, and asserts capability rather than version
identity: `wasm-tools print` must produce a module whose declared shared memory
is visible, and `openspec` must be runnable and validate the deltas. (The
container keeps its `wasm-tools` in the cargo volume and reinstalls it only
when absent, so a newly released version is first exercised by CI's fresh
runner; the check's result does not depend on which.) A pin here
broke every run the day `wasm-tools` 1.263.0 released, which is exactly the
failure the pin was supposed to prevent; `scripts/test.sh`, `scripts/clippy.sh`,
and `scripts/build-all.sh` use the same stable and latest-nightly defaults.

Every step that runs `cargo test` is wrapped in `scripts/watchdog.sh` with a
generous per-invocation budget. The watchdog bounds one `cargo test`
invocation, not each test inside it: a hang stops that invocation (its
remaining tests are reported as not run), the hung test is named from the
runner's own output, and the lane then runs its remaining steps and prints its
summary. `scripts/watchdog.sh --self-test` is itself a gate step.

## What the gate runs

| Step | Command |
| --- | --- |
| Formatting | `cargo fmt --all --check` |
| Type check | `cargo check --workspace --all-targets` |
| Lints | `cargo clippy --workspace --all-targets -- -D warnings` |
| Watchdog self-test | `scripts/watchdog.sh --self-test` (hang detection, naming, and lane continuation) |
| Workspace tests | `cargo test --workspace --all-targets` (watchdog-bounded) |
| Doc tests | `cargo test --workspace --doc` (watchdog-bounded) |
| Wasm prerequisites | `scripts/build-all.sh` (plain guests; the nightly atomics net-demo and mt-demo fixtures; the eleven pooled system guests on the atomics path in release) |
| Atomics shared memory | `wasm-tools print .../selium_net_demo_atomics.wasm` must declare shared memory (structure only; no version assertion) |
| Wasm patch guard | `scripts/check-wasm-patches.sh` |
| Engine boundary | `scripts/check-engine-boundary.sh` (no wasm parser or platform wait-word syscall outside wasmtiny) |
| Spec traceability | `scripts/check-traceability.sh` (adjacency-enforcing, shipped specs **plus** every unparked change's deltas; `--self-test` pins the classifier) |
| OpenSpec and stale changes | `scripts/check-openspec.sh` (strict delta validation for every unparked active change; removed-path rejection) |
| Stage-2 wait words | `wait_notify` conformance plus kernel/runtime suites with `stage2-wait-words` (watchdog-bounded) |
| Ignored pack | `scripts/flake-check.sh` (full `--ignored` pack, retried; each run watchdog-bounded; atomics prerequisites seeded first) |
| Failure injection | the `failure_*` binaries, run by the ignored pack: authority unavailable, discovery unavailable, partial teardown/retry, crash vs graceful exit, lease expiry under load, claim collision/forgery, cross-process wake races |
| Soak/crash (`--soak`) | `soak` and `crash_consistency` test binaries (watchdog-bounded) |
| Result | the open known-unknowns register is printed with the outcome |

Every step runs even when an earlier one fails; the gate exits non-zero if any
step failed, so one run reports every regression it can. A green gate requires
every component to pass — there is no selected subset.

## Required check

The CI workflow's `Gate` job is the aggregate required check. "Required" is a
repository branch-protection setting, not a workflow property: in
**Settings → Branches → Branch protection rules**, the default branch must
require the `Gate` status check. The former `Cargo checks`, `Cargo tests`,
`Golden-path spine (WASM guest)`, `Shared-page fast path (atomics guest)`, and
`Shared-page fast path Stage 2` jobs were removed because the gate subsumes
them; leaving them required would merely re-run part of the gate.

`Soak and crash-consistency` is not a merge requirement: it runs nightly and on
demand. Its results are reported in the workflow run, which is where a
long-running regression becomes visible.

## Scheduled and auxiliary lanes

These lanes run outside the merge gate but are part of the verification story;
each lane's tool versions are listed (only the user-space audit and fuzz tools
are pinned; nightly lanes track the latest release).

| Lane | Command | Pin |
| --- | --- | --- |
| Security audit | `cargo audit -D warnings -D unmaintained -D unsound -D yanked` | `cargo-audit 0.22.2` |
| Fuzz smoke | `scripts/fuzz-smoke.sh` (short bounded run over the checked-in seed corpus) | `cargo-fuzz 0.13.2`, `nightly` (latest; `SELIUM_NIGHTLY_TOOLCHAIN` overrides) |
| Fuzz nightly | `.github/workflows/fuzz-nightly.yml` (60 min per target, working corpus cached between runs) | `cargo-fuzz` (latest), `nightly` (latest) |
| Soak and crash | `scripts/gate.sh --soak` (`soak`, `crash_consistency`) | — |
| Miri | `rustup component add miri --toolchain nightly && cargo +nightly miri test -p selium-memory --lib` | `nightly` (latest) + `miri` component |

The fuzz nightly lane is not a merge requirement either: it extends each target
to a 60-minute budget on a schedule and keeps the working corpus in the Actions
cache, while the merge gate keeps only the short seed-replay lane above. A
crash there fails the scheduled workflow and leaves the reproducer in the run's
artifact. Triage, local reproduction, `tmin`/`cmin` use, and the seed-refresh
sequence are in [`fuzzing-playbook.md`](fuzzing-playbook.md).

The audit lane is strict: an advisory that cannot be fixed must be a written,
reviewed entry in `docs/known-unknowns.md`, not a silent ignore. Dependencies
are kept on patched releases (`rustls >= 0.23.46`, `rustls-webpki >= 0.103.16`,
`tokio >= 1.53.3` at the time of writing).

Miri covers the unsafe-substrate crate (`selium-memory`: pointer backend,
alignment, atomics — 32 tests). `selium-shm`'s unit suite is not run under Miri:
its stress/atomic scenarios exceed a 40-minute bounded attempt, so the native
suite (including the Miri-friendly memory layer underneath it) is the evidence
there. This is recorded rather than implied.

## Flake detection

`scripts/flake-check.sh` runs the ignored pack and either retries only the
tests that failed (default) or runs the whole pack `N` times (`--runs N`). A
test that only passes on retry, or that passes in some runs and fails in
others, is reported as **FLAKY** and fails the gate. A test that fails every
run is reported as failing, not flaky. The gate cannot go green on a retry.

### Why not `cargo-nextest`?

Evaluated for sharding and retries. The retry-with-flag requirement is met by
`scripts/flake-check.sh` without adding a second runner, a second output format,
or a second configuration surface, and the single Linux job is within the
merge-gate time budget. `cargo-nextest` remains a candidate if the pack later
needs sharding across several CI runners; nothing in the current wrapper
prevents adopting it then. The point is recorded here so the decision is not
re-litigated from memory.

## Load-sensitive tests: current regime

The previous regime answered load sensitivity with larger wall-clock bounds.
That path was walked three times, and each increase deferred the next flake.
The current regime removes the load coupling instead:

- **Guest modules that export the worker entry run on the multithreaded AOT
  worker pool.** A connector's TLS or relay pass runs on its own workers, not
  inline on the kernel poller or the single timer thread, so another guest's
  wake is not starved by it. Every platform system guest is such a module;
  the cooperative reactor remains the compatibility path for guests without
  the worker entry (test fixtures, demos and user guests that have not opted
  in).
- **Convergence is awaited as an event.** Spines await descriptor-declared
  readiness milestones (discovery listener, identity CA issued, connector
  listener, served route) instead of retrying connection-level failures on a
  timer. Bounds remain only as liveness backstops, and a failed await names the
  service and milestone that never fired.
- **Log evidence is read from the kernel's durable mirror.** A record survives
  ring overwrite and process exit, so an observer no longer races the exit-path
  drain or another reader's position.
- **A hung test is bounded and named.** Every test step runs under
  `scripts/watchdog.sh`; the lane still reaches its remaining steps and summary.

| Test | Cause | Outcome |
| --- | --- | --- |
| `multithreaded` (`two_cpu_bound_tasks_beat_serial_wall_time_on_two_workers`) | wall-clock ratio inverts on a loaded host | **Fixed.** Replaced with a two-party atomic rendezvous: both workers must arrive, so a serial or single-worker run cannot pass and the result is load-independent. |
| `quic_spine` | interpreted TLS handshake and paced relay took minutes; incidental literals bounded them | **Event-driven.** Bootstrap returns only after discovery's listener and the connector's UDP listener are observed (declared startup milestones); only the demo's served route — a fixture with no startup declaration — is still awaited. `HANDSHAKE_BOUND`/`OBSERVATION_BOUND`/`RELAY_BOUND` remain reviewed liveness backstops, not the primary wait. The connector now runs on its worker pool, so its handshake no longer executes on the thread that delivers other guests' wakes. |
| `identity_spine` | connection-level retry loops (8×5 s) and log waits bounded convergence | **Event-driven.** Bootstrap observes the discovery, connector, bridge and control-plane startup milestones itself; the spine awaits only the identity CA, which onboarding issues after bootstrap, under the shared observation bound. The CLI and channel-open retry loops are gone (one bounded open/request each). The revocation rebuild waits for a *new* mirrored record rather than a retained one. |
| `stress::n_writers_single_reader_no_lost_wakeups` | a 10 s completion deadline on a host running the whole suite in parallel | **Bounded.** 120 s deadline; the failure it distinguishes is a lost wake (never completes), not a slow one. |
| Any ignored test | a lost wake or a missing artifact hung or failed a lane | **Diagnosed and bounded.** Socket timeouts on client reads, a per-invocation watchdog that names the hung test, and pack prerequisites built (or reported as setup errors) in every lane that runs the pack. |

Re-run evidence for earlier fixes stays in the historical records below; a flake
that recurs now points at a missing event or a real defect rather than an
unstated timeout.


## Verification record (this change)

The gate was run on macOS natively (`scripts/gate.sh --native --repeat 2`)
and the ignored pack was also run per binary while triaging. Recorded outcome:

- formatting, `cargo check`, clippy, workspace tests, doc tests, wasm
  prerequisites, the atomics shared-memory declaration, the wasm-patch guard,
  and spec traceability pass. (One full run's formatting step failed because
  the annotation sweep was being formatted concurrently; a re-run is clean.)
- the failure-injection suites pass 7/7, the soak's bounded-state assertion
  passes (including the departed-client session release), and the crash lane
  passes 3/3.
- the quick aggregate gate passes end to end after the RPC-session fix
  (check, clippy, workspace tests, doc tests, wasm prerequisites, the atomics
  declaration, the wasm-patch guard, and traceability).
- the full ignored pack's `power_cycle` failure was triaged and fixed (task
  8.6). The quota leg completed; under pack load it finished before the test
  observed its log channel, and the reap path had already drained the frames
  into the `ProcessExited` activity record, so `wait_for_logs` reported an
  empty log and the leg looked hung. Both log waiters now also read the
  reap-left activity summary; two concurrent `power_cycle` runs (the load that
  reproduced it) pass. The dead-sender session the first diagnosis blamed is
  the lease-renewal task's second discovery session: a short-lived guest exits
  before discovery accepts it, its region is freed, and the delivered attach is
  denied. That is a benign stale handoff, not a live client's hang, and no
  transfer change can attach a destroyed region.
- the same run surfaced and fixed two more test-observation defects: the pack's
  `--skip crash_` filter also excluded `failure_crash_vs_graceful` (now only
  the crash lane's own three names are skipped, and the failure test runs), and
  `accountant_recovery` asserted an intermediate enforcement state (it now
  waits, bounded, for every asserted quota class). `dns_spine` failed that run
  with only `dns-demo: booting` observed: its local waiter had the same
  post-exit log-loss race, now fixed; the `identity_spine`/`quic_spine` bounds
  held in this run and remain reviewed.
- the full ignored pack was re-run after those fixes
  (`scripts/flake-check.sh --runs 1`): every binary passed, with no failure or
  flake, including `power_cycle` (twice concurrently before the pack),
  `dns_spine`, `accountant_recovery`, and `failure_crash_vs_graceful` (now
  enforced rather than skipped).
- known-bad input was proved to fail the gate: a deliberately broken ignored
  spine, a clippy warning, an unformatted file, a missing waiver, and a ring
  patch resolved from crates.io each fail their step.

## Verification record (sections 10-13)

- **Full Linux gate: PASS.** Every step passed — formatting, check, clippy,
  workspace and doc tests, WASM prerequisites, the atomics shared-memory
  declaration, the wasm-patch guard, traceability, OpenSpec/stale-change
  validation, the release-tooling smoke (`publish.sh --self-test` plus
  `smoke-artifact.sh` starting the runtime and bootstrapping the golden-path
  guest), the stage-2 wait-word suites, and the full ignored pack
  (`flake-check: run 1 passed, no flakes`), including the real HTTPS and CLI
  spines.
- The Linux container's QUIC/TLS stalls were diagnosed and fixed: when the
  shared rewrite ring filled, the kernel poller drained the OS socket and
  dropped every datagram it read. It now peeks before it reads and, when the
  ring has no room for the datagram, leaves it in the kernel buffer and stops
  consuming the socket; the poller's 100 ms timeout brings it back to retry,
  and a failed capacity check stops the relay instead of stranding the
  datagram behind an edge that never re-fires. The rewrite ring is 1 MiB and
  the connector's reviewed
  idle/handshake budgets are 300 s/420 s. The identity spine now passes in
  the container, and the pack is green.
- Security audit is clean after moving to patched releases: four `rustls`
  advisories and one `rustls-webpki` advisory were fixed by `0.23.46` and
  `0.103.16`, and the `tokio` `AsyncFd` unsound advisory by `1.53.3`;
  `cargo audit -D warnings -D unmaintained -D unsound -D yanked` exits zero.
- `scripts/fuzz-smoke.sh` passes every target (~860k executions in the 15 s
  budget per target).
- `cargo +nightly-2026-10-25 miri test -p selium-memory --lib` passes 32 tests.
- The identity spine's repeated flakiness was diagnosed to the kernel poller's
  64 KiB UDP rewrite ring dropping handshake datagrams under load; the ring is
  now 1 MiB and the spine passes repeatedly.
- The CPU-bound multithreaded demo guest is interpreted, so its workload was
  reduced (`1 << 16` iterations per task): the end-to-end lane still proves a
  clean concurrent exit, while the deterministic wall-clock concurrency factor
  stays in the native wat fixture.

## Spec-scenario traceability

Every scenario in `openspec/specs/**/spec.md` is either associated with a test
or explicitly waived. The deltas of every **unparked** active change under
`openspec/changes/` are held to the same rule: a change's new scenarios need
their annotation or waiver before the change is complete, so "gate green" does
not depend on the deltas still being unsynced. A change carrying `PARKED.md`
(explicitly outside the release gate, per `scripts/check-openspec.sh`) is not
scanned.

### Annotation

Put the comment line directly above the test that actually asserts the
scenario. An annotation that is not attached to a test (a trailing declaration
block, a header comment, an annotation above a helper) is rejected and fails
the gate; `scripts/check-traceability.sh --self-test` pins that classifier with
checked-in fixtures. Scenarios the workspace deliberately does not implement
carry a specific reviewed waiver in `openspec/traceability-waivers.md`.

```rust
// scenario: discovery-registration/host-authoritative-admission/authority-failure-fails-closed
#[test]
fn an_authority_read_failure_fails_closed() { ... }
```

The id is the capability directory, then the requirement and scenario headings
slugged: lowercase, every run of non-alphanumeric characters becomes a single
`-`, leading/trailing `-` trimmed. A test may carry several annotations; one
scenario may be claimed by several tests.

### Waiver

`openspec/traceability-waivers.md` is a Markdown table of reviewed waivers:

```markdown
| Scenario | Reviewer | Reason |
| --- | --- | --- |
| capability/requirement/scenario | @reviewer | needs hardware this project does not run |
```

A waiver with no reason fails the check, and so does an annotation or waiver
naming a scenario that no longer exists (drift). Each row states why *that*
scenario cannot be tested here; a reason shared verbatim across several rows is
a blanket waiver and is treated as review debt, not evidence. A waiver whose
premise has been met (for example "until the spine lands" after it has landed)
must be replaced with an annotation.

`scripts/check-traceability.sh --report` prints the uncovered scenarios per
capability without failing, which is the adoption view; the gate runs it
strictly.

An annotation naming a scenario that exists only in an unarchived change is
accepted: the checker treats an unparked change's delta ids as known *and*
required. Write the annotation next to the asserting test as the implementation
lands; the id keeps counting after the sync step at archive. `--report` remains
the non-failing view for adoption.

## Latency assertions are behavioural bounds, not performance SLOs

The spine and timer tests use wall-clock bounds only to distinguish "the
eventual wake happened" from "it never happened". Convergence waits are
event-driven — a descriptor-declared readiness milestone or a record in the
kernel's durable log mirror — and the fixed bound is a liveness backstop, not
the primary wait. A backstop expiry names the milestone or record that never
arrived and the service that owed it, so triage does not begin by guessing at a
timeout. They are not latency reports and do not measure throughput. Bounds are
deliberately generous so a loaded CI runner fails only on a missing event, not
on scheduling jitter; a sub-second assertion that could fire under normal load is
treated as a flake, not as evidence. The bound tower is not escalated when it
flakes: an escalation hides a missing event.

`#[ignore]` classifies execution prerequisites, not evidence quality: the
ignored pack needs prebuilt WASM guests, fixed ports, or other integration
setup and is run explicitly by `flake-check.sh`; only the soak and `format_*`
crash lanes are reserved for the scheduled lane. The kernel's separately named
`*_latency_report` tests are explicitly non-gating measurements, are outside
the runtime ignored pack, and run only on request with `--nocapture`; they have
no pass threshold. None of the runtime integration tests is a latency
benchmark. A removed sub-second assertion is replaced by the guest's
own wake/echo/rendezvous behaviour, while its generous timeout remains only a
missing-event backstop. Actual timer deadline tests are the exception because
time is the contract under test.

Repeated flake discovery runs on the scheduled lane (`flake-check.sh --runs 3`)
so a test that only fails under repeated load is classified as flaky rather
than merged from a single green run.

## Verification record (multithreaded-system-guest-rollout)

- **Pooled HTTPS spine stalls (reproduced 2026-12-05, macOS native).**
  With the eleven system guests built on the atomics path and loaded pooled,
  `external_https_client_reaches_a_real_application_guest` times out after a
  completed TLS handshake: the connector logs `started`, `TLS configured`,
  `bound`, `accepted connection`, and `TLS handshake complete`; the demo logs
  `booting` and its two served routes; neither the forwarded request nor a
  response appears. The same test passes with cooperative artifacts.
- **Attribution (two defects).** First, every host→guest wake routes through
  `GuestMailbox::enqueue`, which skips the write when the 32-slot ring is full
  and relies on the parking-word bump. No guest path reads a host-bumped
  parking word (`drain_mailbox` consumes only ring entries; the executor's
  per-task `park_word` is guest-private), so the skipped entry is the dropped
  task id. The pooled path now uses a lossless wake bitmap instead.
  Second, a cross-guest generation wait registered from inside a wrapped
  future (`FuturesUnordered` in the connector's pipeline) carries an adapter
  waker with no recoverable task id, so no `WaitRegister` reached the host and
  the reply wake had no route. At this stage the SDK attributed such a wait to
  the executor's ambient task and woke every generation wait tagged with the
  host-named task — an attribution the root-cause entry below shows to be
  unsound on a pooled guest and that region addressing replaced. What stayed
  from this step: the host wakes every waiter on an advanced region (a parent
  session id covers both directions, so the generation value is advisory, not
  a filter). With both fixes the forwarded request completed, but the full
  HTTPS spine was still unstable; that residual is the next two entries.
- **Deterministic reproduction (2026-12-06).** The remaining race was chased
  with a deterministic executor-level regression suite instead of repeated
  spine runs: native tests drive the **real pooled wake path** (the mailbox
  on the wake-bitmap carrier through a test seam in `selium-guest`'s
  platform, which also withholds the cooperative build's ambient-task
  attribution so the pooled semantics are modelled exactly; workers parking
  on the shared wake word; the real generation-wait callbacks) with a
  `FuturesUnordered`-shaped wrapped child whose waker carries no task id,
  and the test thread playing the host (cross-guest frame writes through the
  raw layout primitives, no writer-side publish; wakes delivered exactly as
  the runtime's pooled carrier does). The interleavings — first wake, spurious
  wake then real, two siblings on distinct regions under one task, a burst
  of 200 cross-guest exchanges — all converge with no sleep and no retry.
- **Third defect: wake delivery selected the carrier from `loaded_guests`,
  which is absent during the pooled entrypoint window and mutated by every
  cooperative poll.** A wake born in either window was written to the
  cooperative ring — a carrier a pooled guest never drains — and lost
  permanently. The carrier now comes from a spawn-time probe record
  (`pooled_processes`, set before the entrypoint runs, removed at cleanup),
  pinned by a host-side regression that delivers an advance while the
  process is deliberately absent from `loaded_guests` and asserts the
  bitmap — not the ring — carries it.
- **Root cause of the intermittent HTTPS spine stall: task attribution for
  generation waits relied on a `thread_local!` "task being polled", which
  every wasmtiny revision before `e751615` shares across every worker of a
  pooled guest.** Those revisions do not provision per-thread TLS blocks for
  worker invocations (their documented contract: "without it a
  `__tls_base`-relative thread-local is shared across invocations"), so the
  slot held whichever task any worker last began polling. The now-pinned
  `e751615` gives each worker invocation a private TLS block instead; region
  addressing is kept because it needs no task identity and rests on no
  engine contract (see `known-unknowns.md`). The connector runs resolver,
  watch and per-connection tasks
  concurrently, so a pump's reply wait — registered through its
  `FuturesUnordered` child waker — was attributed to whichever task another
  worker happened to be polling. If that task was still alive the wake
  reached the pump anyway, through the waker it had stored; once it had
  completed, the host woke a dead task id and the pump parked forever. The
  captured state matched exactly: the connector forwarded, the demo
  `replied`, the host's wait registry held **no** connector entry, the
  connector's wake bitmap was empty, its live hostcall count was 3 (so not
  budget exhaustion), and no `WaitRegister` had failed. It also explains every
  earlier observation: single-task probes and the other system guests pass
  (their waits register under direct executor wakers, or with no concurrent
  poll to corrupt the slot); diagnostic logging "fixed" it (hostcalls
  serialise workers); and the boot face — `failed to open blob store
  'tls-certs': route did not become ready within 120s` — is the same loss on
  the connector's store-route watch.
  **Fix: generation wakes to a pooled guest are addressed by region, never
  by task** (design D6, ABI version 5). The host sets the advanced region's
  bucket in the wake bitmap; the guest's drain wakes every generation waiter
  it holds on a region hashing to that bucket, through the waker each one
  stored. Every wait registers with the host — naming its task when the
  waker carries one, task `0` otherwise — and the pooled build never reads
  the ambient slot. Pinned by native regressions
  (`region_wake_resumes_an_unattributed_child_parked_on_a_generation_wait`,
  `a_spurious_region_wake_then_a_cross_guest_write_still_resumes_the_child`,
  `a_region_wake_for_one_child_does_not_strand_the_sibling_wait`,
  `repeated_region_wakes_are_never_lost`,
  `a_task_addressed_wake_resumes_the_named_pooled_task`), by host-side
  regressions (an advance delivered before the guest is loaded, an
  unattributed registration reached by its region, several waiters on one
  region coalescing into one wake), and on real artifacts.
- **Real-artifact pooled lanes.** A pooled twin of the cross-guest wake
  probe (`selium-wake-probe-mt`, built on the nightly atomics path by the
  harness's manifest-derived recipe) proves the whole chain on real AOT
  artifacts in about a minute rather than six-minute spine runs: publisher
  and watcher both spawn worker pools (`multithreaded_worker_count`
  asserted), a cross-guest publish wakes a pooled watcher with no host
  re-poll, the **wrapped watcher** — whose generation wait registers through
  a foreign-vtable adapter waker and so names no task — converges through the
  region-addressed wake, and the **busy wrapped watcher** registers while a
  sibling task is polled on another worker and then completes, the exact
  condition that made task attribution racy. All three pass; the watcher
  exits on convergence, so its stop is tolerated as the expected outcome.
- **Fourth defect (found by the native stress regression): a reader racing a
  writer's reservation window errored the stream instead of retrying.** A
  writer reserves `next_tail` before its placeholder header is fully visible,
  so a re-poll that lands inside that window reads bytes that fail header
  verification. `BlockingReader` surfaced the transient `TornFrame` as a
  permanent stream error — killing a healthy connection on a benign
  scheduling race — even though the protocol's own rule is that a torn read
  at an uncommitted tail is retried, not absorbed (see `drain_frames`). Both
  readers now park on the torn case exactly as they do on a committed
  placeholder, and the writer's publish advances the generation and re-wakes
  them. Pinned by the stress regression's spurious-wake-before-write branch
  (`repeated_region_wakes_are_never_lost`), which races the raw cross-guest
  frame write against the reader's re-poll, and — for the departed-writer
  case, where no publish will ever complete the header — by
  `a_torn_frame_left_by_a_departed_writer_fails_instead_of_parking`.
- **Fifth and sixth defects (surfaced by the evidence dump once the stalls
  above were fixed): a kernel-originated connection was handed off without
  ownership on the immediate-receive path, and the outbound drains died on a
  torn read.** With the spine's evidence dump naming the loss point, two
  further faces of the same flakiness became readable. (1) The connector
  logged `accept failed: AttachRegion denied: process … does not own region
  …`: the kernel queues an accepted connection as process 0, and only the
  re-poll after a parked receive claimed the kernel-created stream region for
  the receiver; a connection already queued when the receiver's first receive
  ran (the connector awaits its domain table between binding and its first
  accept) left it without ownership. All three receive paths now share
  `hand_off_received_region`; pinned by
  `an_already_queued_kernel_connection_grants_the_receiver_ownership`.
  (2) The 12-request pipelined leg received one reply and a close: the
  host's TCP drain exited on any `read_frame` error, including the transient
  `TornFrame` of a header the pooled guest was still storing — the fast
  path's per-commit notify wakes the drainer to read right behind the
  writer, so a burst of replies reliably hit the window. Both drains now
  retry the same position (yield, then a short generation-word back-off);
  pinned by `outbound_drain_survives_a_frame_mid_publication`, which
  reserves a frame's span without writing its header, kicks the drainer, and
  asserts the frame is delivered once the writer commits it. Each regression
  was checked to fail under the previous behaviour.
- **Seventh defect (QUIC and identity spines): `parking_lot` in a pooled
  guest.** `parking_lot_core` only parks a contended lock on wasm when its
  `nightly` feature is enabled; without it every wasm build gets a parker
  whose `park` panics, and even the atomic parker waits on a thread-local
  cell rather than the lock's own address. A cooperative
  guest never contends a lock across threads, so this had never shown. The
  pooled QUIC connector panicked on its first contended lock — the guest log
  read `Parking not supported on this platform` — the worker fault took the
  pool down, the echo round-trips timed out, and the identity spine's control
  channel (`sel:///control`, opened over that same connector) failed with
  `connection lost`. The QUIC and DNS connectors now use std's futex locks,
  which wait on the lock's own address; `no_guest_depends_on_parking_lot`
  (in `pooled_state_is_not_thread_local`) rejects the dependency in any guest
  manifest and was checked to fail when it is reintroduced.
- **Eighth defect (QUIC, identity and DNS spines at boot): a route watch
  swallowed the very registration it was waiting for.** Every remaining
  boot failure read `route did not become ready`: the QUIC connector's
  `tls-certs` store, the DNS demo's `sel:///dns/resolve`, and — under the
  control plane's `log open failed` — its store route. A watch takes an
  authoritative seed (a one-shot resolve) and then reads its change
  baseline from the route table. A registration landing in between left the
  seed saying absent and the table saying present at version N; with the
  baseline at N the watch waited for a change newer than the registration
  itself. Cooperative bootstrap never exposed it — a provider's entrypoint
  ran to stall before its consumer started — but pooled bootstrap runs
  provider and consumer concurrently, and their registration and resolve
  RPCs reach the pooled registry within microseconds of each other. The
  table record now seeds the watch whenever one exists; pinned by five
  function-level regressions (three fail under the previous behaviour) and a
  `RouteWatch` test that a row publishing the seeded target is not a
  replacement. The QUIC spine's successful runs show the other side of the
  same coin: with the connector's AOT compile taking 74 s, the store was
  registered long before the connector's first resolve, which is why the
  boot face only appeared when the compile was fast.

- **Spine evidence with every system guest pooled (2026-12-07).** HTTPS 8/8
  (162–196 s per run), QUIC 3/3 (122–127 s), identity 2/2 (251–256 s), DNS
  3/3 (44 s). Before the fixes above the HTTPS spine stalled on its 300 s
  bound, QUIC timed out its echo round-trips at 455 s, and identity and DNS
  failed at boot. The HTTPS and QUIC spines now assert their system guests
  execute on worker pools, so a cooperative fallback cannot satisfy them;
  the QUIC spine deliberately does not claim the forwarded-request scenario
  because its serving guest is a cooperative fixture.
- **DNS spine fixture: the fake resolver gave up before the query.** With
  the product defects fixed, the DNS spine still failed 3/3 with
  `dns timeout for: example.test`. The wake timeline showed the query
  leaving the connector and the socket's readability firing, but the test's
  fake resolver never receiving anything: its `recv_from` carried a 20 s
  read timeout, and a pooled spine's bootstrap includes the AOT compilation
  of its guests — 50–75 s on this host — so the resolver thread had exited
  long before the demo's first query, which then hit a closed port. The
  fixture's bounded wait now re-arms instead of ending the resolver. This
  is the verification regime's own rule applied to a fixture: a wall-clock
  window was hiding a timing assumption that pooled bootstrap exposed.
- **Observed, not fixed: a teardown race on the cooperative path.** In a
  traced DNS run the demo (cooperative) logged `guest poll after mailbox
  wake failed … Trap: MemoryOutOfBounds` in the last 200 ms of a passing
  test, while the test's final `stop_process` was detaching its region
  mappings: a late wake's poll was still executing inside the guest. The
  guest is being destroyed at that point, so the trap is harmless there,
  but `stop_process` does not take the execution guard before detaching, so
  the race is real. It predates this change (cooperative path only) and is
  recorded in the known-unknowns register rather than widened into here.
- **Pooled startup failure was reported as success (reproduced 2026-12-05).**
  `http_connector_refuses_to_start_without_tls_material` bootstrapped a
  `BootstrapReport` containing `http-connector` while the connector exited
  after its first park. Bootstrap now observes each pooled guest's declared
  startup milestone after the spawn pass: an exit before the milestone is a
  typed `GuestStartupFailed` carrying the guest's mirrored log tail, and a
  guest that neither fires nor exits fails the reviewed 120 s backstop. The
  no-TLS connector test now fails bootstrap naming the connector and surfacing
  the TLS-material error; a pooled guest with no startup milestone still
  bootstraps fire-and-forget.
- **Every wake source has a pooled lane on real artifacts (2026-12-07).** The
  pooled probe fixture gained a role per remaining source, and each lane
  asserts the guest really executes on a worker pool so a cooperative
  fallback cannot satisfy it: the host timer thread
  (`pooled_timer_deadline_wakes_a_parked_task`), a host-queue handoff between
  two pooled guests (`pooled_host_queue_handoff_wakes_a_parked_receiver`),
  kernel socket readiness (`pooled_socket_readiness_wakes_the_guest_and_the_outbound_drain_needs_no_hostcall`),
  and stop delivery to a pool parked with no wake source
  (`pooled_stop_reaches_a_pool_parked_with_no_wake_source`). The socket lane
  also pins the outbound drain: the guest answers and then spins for several
  seconds with no hostcall, and the reply must reach the client before the
  spin ends — a hostcall-transition kick cannot run in that window, so the
  reply was carried by the guest's own ring notify. The kernel handoff's
  no-tracked-waiter fallback is pinned host-side by
  `a_queue_handoff_without_a_tracked_waiter_wakes_a_pooled_pool`, which
  asserts the pooled fallback bumps the wake word and never touches the ring.
- **A pooled guest's long reactor pass does not occupy the kernel poller
  thread (2026-12-07).** `pooled_long_reactor_pass_does_not_monopolise_the_poller_thread`
  drives a pooled guest into a several-second synchronous pass and requires
  three other pooled guests' wakes to land before it ends: the next firing of
  a periodic host timer, the next cross-guest channel write to a
  wrapped-waker watcher, and a second pooled listener's socket echo. The
  assertion is ordering, not latency. The first formulation spawned the
  timer, publisher and watcher *after* the pass had opened and lost the race
  to their AOT compilation, so the window was made to contain only wake
  delivery: every source is resident and periodic before the pass begins and
  its count is baselined when the pass opens. The lane carries the
  `connector-wake-does-not-monopolise-the-poller-thread` scenario, and the
  `guest-worker-pool` waivers this change had opened were removed once every
  one of its scenarios had an asserting test.
- **Every spine asserts its system guests are pooled (2026-12-07).**
  `assert_all_pooled` covers the spines whose every guest is a system guest
  (HTTPS, no-mTLS, control-plane bootstrap); `assert_system_guests_pooled`
  skips a denylist of fixture guests for the spines that also bootstrap
  probes and operators (identity, accounting, discovery, deploy-slice,
  discovery-replacement, power-cycle); the DNS and QUIC spines name their
  system guests directly. The denylist is deliberate: the first power-cycle
  run failed loudly on `identity-onboard`, then on `power-cycle-op` and
  `power-cycle-quota`, each an operator fixture that correctly runs on the
  cooperative reactor — an allowlist of system names would instead have
  stopped asserting a guest silently. With the list completed, every one of
  those lanes passes on macOS native with pooled artifacts, as does
  `cargo test -p selium-runtime --test multithreaded -- --ignored`.
- **Redundant startup waits removed (2026-12-07).** Bootstrap's startup
  observation makes the spines' post-bootstrap milestone awaits redundant.
  HTTPS now has a single liveness backstop (`EXCHANGE_BOUND`), the identity
  spine awaits only the CA that onboarding issues after bootstrap (under the
  shared observation bound), and the QUIC spine awaits only its fixture
  demo's served route. No spine bound was raised or lowered (one unit-test
  bound in `network.rs` was raised from 5 s to 30 s for the half-close relay
  under CI load). Re-run after the change: HTTPS 2/2 at 176 s, QUIC 1/1 at
  94 s, identity 1/1 at 288 s.
- **Pre-existing kernel poller race, found by the Linux gate (2026-12-07).**
  The first gate run failed the workspace tests once in 193:
  `eof_propagation_on_remote_close` timed out waiting for the poller to
  observe a remote close. Alone the test passed 30 of 30; under its module's
  own parallel load it failed one run in twelve, on a different test each
  time (`remote_half_close_drains_guest_replies_before_outbound_eof`). Both
  wait for the kernel poller to withdraw the inbound ring's writer after a
  FIN. The cause is one layer below the guest wake graph and predates this
  change: `register_tcp_stream` registered the socket with the OS and only
  then inserted its entry into the poller's map. mio readiness is
  edge-triggered (`EPOLLET`/`EV_CLEAR`), so a FIN already queued when the
  registration landed raised the socket's only edge at that instant; the
  event loop takes an edge by removing the token's entry, found none, and
  discarded the event. The poller's EOF handling itself is unchanged from
  the committed version. A registration now holds the entry map across both
  steps (the same applies to listeners and UDP sockets), so the event loop
  waits until the entry exists. Two regressions force the losing
  interleaving through a test-only seam and were checked to fail against the
  previous order: both report "never observed" / "never accepted" without the
  fix and pass with it. With the fix the network module passed 25 of 25 runs
  under the load that reproduced the failure.
- **Linux gate green with every system guest pooled (2026-12-08).**
  `scripts/gate.sh --soak` in the container: PASS in 3014 s, all 16 steps
  green, 1444 tests passed and 0 failed. The ignored pack passed in one run
  with no flakes and no retries (2720 s), the soak lane passed (175 s) and
  the crash-consistency lane 3/3. It took three runs. The first filled
  Docker's disk and failed four steps on `No space left on device`; under
  that noise it also exposed the kernel poller registration race above and a
  clippy error (two `#[expect(clippy::panic)]` attributes on helpers that
  fail with `assert!`, which that lint does not fire on). The disk was
  reclaimed by deleting only this repo's stale `selium-runtime` test-binary
  directories (1,033 of 1,283, all older than three days) from the gate's
  target volume — nothing was pruned by age inside build-script outputs,
  which cargo does not regenerate. The second run failed one step: the new
  pooled socket lane was flagged FLAKY because a sanity check asserted the
  guest's `echo wrote` record was visible the instant the client's read
  returned, and the host drainer can relay the reply before the guest
  publishes that record. The check now awaits the record; the load-bearing
  assertion (no `echo spin done` when the log is drained after the reply) was
  never in question. The third run was green with no failure markers.
- **Evaluation against the specs (2026-12-08).** A review of the uncommitted
  change against both deltas found the implementation sound and closed the
  gaps around it (tasks 5.1–5.9 in the change):
  - The shipped `guest-worker-pool` and `channel-wake-wait` requirements
    still mandated the parking-word bump and the per-task mailbox wake; the
    change now carries `MODIFIED` blocks for "Wake Delivery by Notify",
    "Cross-Process Wait Registration" and "Cross-Thread Wake Delivery".
  - The two new pooled lanes no longer depend on wall-clock margins. The
    socket lane's handler parks for good after its reply, so the reply must
    arrive with no later hostcall at all (the earlier "reply before the spin
    ends" assertion above is superseded). The scheduling-isolation pass runs
    until the test opens a gate the fixture polls, so a loaded host
    lengthens the pass rather than inverting the ordering. The stop lane's
    bound is the runtime's worst-case stop budget plus a margin.
  - Per-request `info!` records on the connector's and demo's data paths —
    the kind of logging that had masked the attribution stall — are
    `debug!`, and the SDK subscriber discards events below `Info` before
    formatting them (`selium_guest::log::set_max_level` raises the level for
    a deployment that needs them).
  - Startup milestones cover every system guest a spine bootstraps (both
    accountant entrypoints and the DNS connector were missing);
    `bridge-channel` has none by design. `listener-accepting` is renamed
    `listener-bound` to match its trigger.
  - The nightly is deliberately unpinned (see the toolchain policy above);
    `scripts/check-wasm-patches.sh` import-scans the pooled release modules
    as well as the plain connectors, and `flake-check.sh` treats a missing
    pooled system guest as a setup error.
  - `dns_spine.rs` reads the durable log mirror like every other spine.
  - The startup backstop is overridable and both of its outcomes have a
    native regression; a module that exports the worker entry without the
    atomics shape is rejected at spawn with `InvalidPooledModule` (it has no
    shared memory for the wake bitmap and no notify to release a parked
    worker) rather than run cooperatively or pooled.

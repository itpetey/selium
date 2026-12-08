# Tasks

## 1. Unpinned tools and honest lanes

- [x] 1.1 Remove the `WASM_TOOLS_VERSION`/`OPENSPEC_VERSION` pins and version-identity assertions from `scripts/gate.sh` (container reinstall block and `step_shared_memory`'s expected-version check); make the atomics declaration check assert structure only (the printed module declares shared memory) and make the openspec step assert a runnable validator, not a version; verify by running the gate's atomics step against the system-installed `wasm-tools` and by `scripts/check-traceability.sh` after annotating the two new scenarios.
- [x] 1.2 Supersede the uncommitted wasm-tools pin edits: change `.github/workflows/ci.yml` and `.github/workflows/publish.yml` to install `wasm-tools` and `@fission-ai/openspec` without `--version`, so the lanes use current releases; verify a gate run against a freshly installed newer `wasm-tools` passes the declaration step.
- [x] 1.3 Add a per-test watchdog to `scripts/flake-check.sh` and the gate's test steps (per-invocation `timeout` with generous lane-level budgets, hang reported by name); verify with a deliberately hung self-test that the wrapper stops it, names it, and the lane still completes its remaining steps and summary.
- [x] 1.4 Make every lane that runs the ignored pack build its prerequisites first: `scripts/flake-check.sh` invokes `scripts/build-all.sh` when artifacts are absent, and the soak workflow builds prerequisites before `--runs 3`; report a missing artifact as a setup error naming the artifact. Verify by running the soak lane commands and confirming the wake and mt pack tests execute rather than failing on missing artifacts.
  - The prerequisite list now names the eleven pooled system guests as well as the two atomics demo fixtures (`ATOMICS_ARTIFACTS` in `scripts/flake-check.sh`), since the spines load the pooled release shape. The soak job's own `scripts/build-all.sh` step builds both kinds. Evidenced in-tree by the waived `missing-prerequisite-is-a-setup-error` scenario (an empty target directory and a broken nightly both produce the named setup error); the scheduled lane's `--runs 3` repeat is the evidence still owed.
- [x] 1.5 Add a `concurrency:` group to the `Test` workflow (cancel-in-progress for superseded heads); verify a pushed branch followed by a second push cancels the first run.
  - The group is in `.github/workflows/ci.yml` (`github.workflow`/`github.event_name`/`github.ref`, `cancel-in-progress: true`). The cancel-in-progress observation needs two pushes to GitHub and is not reproducible in-tree; the first superseded push after this lands is the evidence.

## 2. Lossless host-side log observation

- [x] 2.1 Implement the kernel-side per-process log mirror: at host admission time (the same code path that drains the frame from the ring), append the decoded record to a bounded drop-oldest host-side buffer owned by the process entry; add regression tests annotating the three `guest-log-transport` delta scenarios (record survives ring overwrite, records survive process exit, retention is bounded). Verify with `cargo test -p selium-kernel`.
- [x] 2.2 Expose a mirror-read API next to `drain_log_channel` (activity-log-adjacent, per process, including exited processes) and migrate the four divergent log-wait helpers (`crates/runtime/tests/spine_common/mod.rs`, `failure_common/mod.rs`, `cross_guest_wake.rs`, `quic_spine.rs`) to a single shared implementation that reads the mirror; delete the per-site reap compensations and the QUIC tail-wait polling loop. Verify `cargo test -p selium-runtime --test cross_guest_wake --test quic_spine -- --ignored` passes and the lossy-drain race can no longer be reproduced by the documented load conditions.
- [x] 2.3 Give the `fastpath_wake` client socket a read timeout so a lost drainer wake fails as a diagnostic instead of hanging the lane; verify the test fails with a message (not a hang) when the drainer is disabled by fault injection.
  - The fault-injected run is itself the ignored test `lost_drainer_wake_fails_as_a_read_timeout` (`fastpath_wake.rs`): with the drainer disabled it asserts the read fails as a socket timeout inside its bound rather than hanging. The positive lane keeps the 10 s socket timeouts and names the missing echo in its panic.

## 3. Descriptor-declared readiness milestones

- [x] 3.1 Add readiness milestone declarations to `SystemGuestDescriptor` and record milestone firings (listener bind, CA issuance, connector accept) as typed activity events; add an await helper with a bounded typed not-ready result naming the service; add regressions annotating the `bootstrap-readiness` scenarios (milestone recorded, awaitable, missing milestone named, no policy). Verify with `cargo test -p selium-runtime` plus the golden-path spine.
- [x] 3.2 Declare milestones for discovery (listener bound), identity (CA issued), the QUIC connector (listener accepting), and the bridge (route ready); verify each declared milestone fires on the golden-path bootstrap and none is synthesised for a descriptor without one.
- [x] 3.3 Migrate the identity spine's connection-level retry loops (the 8×5 s CLI and channel-open retries and the `CONVERGENCE_BOUND`/`HANDSHAKE_BOUND` waits) to milestone awaits with short liveness backstops; verify `cargo test -p selium-runtime --test identity_spine -- --ignored` and confirm a deliberately withheld milestone fails fast naming the service.
- [x] 3.4 Migrate the HTTPS and QUIC spine convergence waits (including `https_spine.rs`'s exchange bounds around connector readiness) to milestone awaits; verify the two spines pass on a loaded runner with the backstops no longer the primary wait.

## 4. Multithreaded AOT system guests (locked decision)

> **Section 4 delivered by `multithreaded-system-guest-rollout`.** While
> this change was implemented, two runtime/SDK defects kept the section
> blocked: pooled-guest async bootstrap failure was reported as success, and
> cross-guest wakes did not reliably reach worker-parked tasks. That change
> closed both (a lossless wake bitmap, region-addressed generation wakes,
> descriptor-declared startup milestones) and landed the rollout itself; the
> tasks below are checked with a pointer to the evidence there. The cooperative
> reactor remains the compatibility path (section 4's first requirement).

- [x] 4.1 Enable the guest SDK `multithreaded` feature in all eleven system-guest crates (discovery, store, identity, accountant, control-plane, bridge, bridge-channel, connector-dns, connector-http, connector-quic, http-demo) and extend `scripts/build-all.sh` to build system guests on the atomics path (`+atomics`, `--shared-memory`, `-Zbuild-std`); verify `module_probe` selects the `Multithreaded` execution path for every system guest at bootstrap and the golden-path spine passes.
  - Delivered by `multithreaded-system-guest-rollout` tasks 1.1–1.3 (`system_guest_build.rs` manifest guard, the atomics pass in `scripts/build-all.sh`, `module_probe::every_system_guest_artifact_is_a_pooled_module`, `assert_all_pooled` in every spine).
- [x] 4.2 Add a bootstrap-level regression asserting each system guest runs on a worker pool and that a long connector reactor pass does not occupy the kernel poller or timer threads (annotate the two `guest-worker-pool` execution scenarios); verify with `cargo test -p selium-runtime --test multithreaded -- --ignored` plus a new scheduling-lane test.
  - Delivered by `multithreaded-system-guest-rollout` tasks 4.1–4.2: the `system-guest-spawns-on-the-worker-pool` scenario on the HTTPS spine, and `pooled_long_reactor_pass_does_not_monopolise_the_poller_thread` (`cross_guest_wake_pooled.rs`) for `connector-wake-does-not-monopolise-the-poller-thread`. The long pass there is a pooled fixture's, not a connector's: the pass runs until the test opens a gate the fixture polls, so the ordering it asserts is independent of host load.
- [x] 4.3 Derive default worker counts from schedulable CPU allowance (honour cgroup quotas) instead of raw core count; add a regression annotating the quota scenario (test container with a reduced quota). Verify pool sizes in a quota-limited container do not exceed the allowance.
  - Evidence is the pure mapping regression (`worker_count_honours_a_cpu_quota`) plus a host-conditional assertion (`live_cpu_allowance_is_respected`, which only asserts where a cgroup quota exists). The quota-limited container run this task asked for has **not** been recorded: no lane configures `--cpus`. The gap is listed in `docs/known-unknowns.md` rather than claimed as verified.
- [x] 4.4 Distinguish starved-but-joined pool stops from true wedges (extend the stop budget under observed scheduling delay; record `Wedged` only when the full budget expires without the worker observing the stop); add a regression annotating the starved-stop scenario. Verify the mt pack test's no-wedged assertion holds under load.

> **4.4 status:** the budget extension is bounded and one-shot (nominal,
> extended under observed scheduling delay), and the selection and
> no-wedged regressions pass. Two residual gaps are on record: the
> scheduling-delay sample is taken once at pool provisioning, so load
> arising between spawn and stop is invisible to the extension (closing
> that needs the engine to accept a budget at stop time); and no
> end-to-end regression drives a worker that joins between the nominal
> and extended budgets — the scenario is asserted at the mapping level
> only, and the wedged-shutdown bound is relaxed to the worst-case
> budget accordingly.
- [x] 4.5 Re-run the full ignored pack and the soak lane with all system guests multithreaded; verify no lane regresses, then retune the remaining wall-clock bounds down to reviewed liveness backstops now that convergence is event-driven (each retune is a reviewed constant change per the bounds policy).
  - Delivered by `multithreaded-system-guest-rollout` tasks 4.3–4.4: the full pack and the soak lane pass pooled on the Linux gate. The retune removed bounds rather than lowering numbers — the spines' startup awaits and the HTTPS lane's `OBSERVATION_BOUND` are gone because bootstrap now returns after the declared startup milestones, and no remaining constant was raised or lowered.

## 5. Driven deadlines and correctness small fixes

- [x] 5.1 Drive the `HostQueueRecvWait` deadline from the timer driver so a parked receive completes at its deadline without any wake; add a regression annotating the driven-deadline scenario. Verify with `cargo test -p selium-runtime` (a parked receive with no sender wakes at 30 s under an accelerated deadline).
- [x] 5.2 Make timer-driver startup failure fail bootstrap with a typed error naming the timer driver; add a regression annotating the loud-start scenario using the existing fault-injection surface. Verify bootstrap fails loudly under an injected spawn failure and no silent no-timer mode exists.
- [x] 5.3 Make `cross_guest_wake`'s publisher-liveness assertion cadence-based (bound scaled to the observed publish cadence rather than a fixed 2 s window) now that publishes ride the worker pool; verify the test passes on a loaded runner and still fails when the publisher actually stops.
  - The stopped-publisher half was checked by reasoning over the helper, not by a recorded failing run: `time_to_publishes` returns `None` unless it observes the requested count inside the scaled limit, and the assertion is on that `Option`, so a publisher that stops cannot satisfy it. A deliberate stop-the-publisher run is still owed to make that evidence rather than argument.

## 6. Documentation and current-state truth

- [x] 6.1 Update `DESIGN-INTENT.md` so the engine-path statement matches reality: multithreaded AOT is the execution path for the platform's system guests, with the cooperative reactor as the compatibility path for worker-entry-less guests; update the README's "What runs today" if the execution model description changes. Verify docs match the built artifacts.
  - Delivered by `multithreaded-system-guest-rollout` task 4.5 (`DESIGN-INTENT.md` §4, the README, `docs/verification-gate.md`, `docs/known-unknowns.md`); the artifacts were verified by `module_probe` over all eleven release modules.
- [x] 6.2 Rewrite `docs/verification-gate.md`'s load-sensitive table and bounds policy for the new regime (event-driven waits, watchdog, unpinned tools, mirror-backed assertions), and correct `docs/known-unknowns.md`: remove the stale 1 ms poller-pacing note, revise the load-bounded and convergence-bound entries to reflect milestones and the worker pool, and keep genuinely open limits. Verify the gate prints an accurate register.
- [x] 6.3 Run the full verification set end to end: `scripts/gate.sh` (with `GATE_REPEAT=1`) plus the soak lane, confirming every step passes, the watchdog introduces no false hangs, and `scripts/check-traceability.sh` and `scripts/check-openspec.sh` are clean for this change's delta scenarios.
  - Delivered by `multithreaded-system-guest-rollout` tasks 4.3 and 4.6 (`scripts/gate.sh --soak` on the Linux gate with every system guest pooled, all steps green; traceability and strict OpenSpec validation clean). The earlier status note below is kept as the record of the blocked state.

> **6.3 status (record of the blocked state, before the rollout):** the
> non-pack gate passed end to end in the Linux container
> (`scripts/gate.sh --quick`, 198 s), but the full run failed one ignored-pack
> binary: `identity_spine` lost the CLI connection under pack load. That was
> the cooperative-connector convergence problem the pooled rollout owned; with
> every system guest pooled the full `--soak` gate passes (see the note on
> 6.3). The scheduled lane's repeated pack run remains the flake census.

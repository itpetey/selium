# Design

## Context

The wake protocol itself is race-free (`process/scheduling.rs`'s single-entry guard with post-guard pending re-check; stage-1 register-before-recheck latching in `crates/kernel/src/backend.rs`), and the ring protocol is single-writer-domain sound. The instability comes from three structural facts around that sound core: (1) no system guest opts into multithreaded execution, so every system-guest reactor pass is inline-executed on the single wake-carrier threads (the one timer-driver thread and one kernel poller thread) — a long interpreted pass (TLS) starves every other guest's wakes; (2) bootstrap is declaration-order with no readiness observation, so spine tests assert convergence with 60-420 s bounds and 8×5 s retry loops; (3) the only assertion oracle is the log ring's weak drain, which is lossless only on an idle machine. A fourth, mechanical fact multiplies all three: the gate has no per-test watchdog, its lanes re-run the slowest tests, and its tool-version assertions broke every run once `wasm-tools` 1.263.0 released.

Constraints that shape the approach: wasmtiny owns concurrent instance execution and host wait/wake (engine boundary is gate-enforced); the host stays dumb (no dependency policy in bootstrap); the channel stays the only noun; AOT is already the engine's default path with a feature-gated interpreter as reference oracle; `scripts/gate.sh` is the single verification entry point that CI and developers run identically.

## Goals / Non-Goals

**Goals:**

- System guests execute on the multithreaded AOT worker pool (locked decision; see Decisions D1).
- Test and embedder observation of guest evidence and readiness is deterministic and lossless.
- Gate failures are fast, named, and cannot hang a lane.
- Tool-version drift cannot fail a lane.

**Non-Goals:**

- No ABI, wire-format, or ring-layout changes.
- No host-side dependency sequencer: readiness observation carries no policy (boot stays declaration-order).
- No new IPC mechanism: the log mirror is a kernel-side observation buffer, not a new channel type; the live ring keeps its current weak-drain semantics for streaming consumers.
- No sharding of the pack across CI runners (watchdog first; sharding remains the recorded `cargo-nextest` candidate if the pack still exceeds budget).
- The cooperative interpreter path is not removed: it stays the compatibility path for guests that do not export the worker entry, and the reference oracle for engine work.

## Decisions

### D1 — System guests move to the multithreaded AOT pool (locked, non-negotiable)

Decision: all eleven system-guest crates enable the guest SDK's `multithreaded` feature and are built with the atomics target (`+atomics`, `--shared-memory`, `-Zbuild-std`), so `module_probe` selects the `Multithreaded` execution path at spawn and wake delivery becomes parking-word bump + notify (`guest-worker-pool`'s existing "Wake Delivery by Notify" requirement) instead of inline reactor execution on the waking thread.

Rationale: the cooperative path couples every system guest's latency to runner load through one timer thread and one poller thread; the observed failures (0 publishes in 2 s, dropped handshake datagrams during an interpreted TLS pass) are that coupling. The worker pool is already implemented, specified, and exercised by the demo guests — this change extends it to the platform's own stack rather than inventing a scheduler. It also makes DESIGN-INTENT's "AOT is the default engine path" true in practice, not just for fixtures.

Alternatives considered: (a) keep cooperative execution and add a bounded poll slice with re-queue — rejected: it re-implements preemption inside Selium, downstream of the engine boundary, and still leaves one carrier thread; (b) raise bounds and enlarge buffers again — rejected: the known-unknowns register shows that path has been walked three times already and the instability returns with each CI load spike.

Cost accepted: all system-guest builds move to the nightly `-Zbuild-std` atomics path; `build-all.sh`'s wasm-prerequisites step gets slower and artifacts grow. System guests' linear memories become shared; their internal state stays single-flight per task (existing pool invariant), so no guest code changes beyond the feature flag are expected.

*Implementation note:* the engine TLS/indirect-context support this decision depends on landed at wasmtiny `e7516150` (PR #21). The rollout needed two runtime/SDK fixes first (pooled-guest async bootstrap failure surfacing, and cross-guest wake delivery to worker-parked tasks); `multithreaded-system-guest-rollout` delivered those and the rollout itself, so every system guest now runs on the pool. Its wake carrier is a lossless wake bitmap addressed by task or by region, not the parking-word bump this decision's original wording described.

### D2 — Readiness milestones are descriptor-declared, host-observed activity events

Decision: system-guest descriptors declare named readiness milestones; the host observes each milestone's firing (a listener bind hostcall completing, a CA issuance, a configured listener accepting) and records it as a typed activity event. An await helper (bounded query with typed not-ready naming the service) sits next to the activity log for embedders and tests. No start is gated, withheld, or reordered.

Rationale: AGENTS.md already requires the runtime to bootstrap "from descriptors and readiness rules rather than hard-coded guest names"; making milestone declarations part of descriptors follows the existing pattern. Observation via the activity log reuses the existing durable event surface instead of new state. The dumb-host invariant is preserved because a milestone is a fact the host records, not a decision it makes.

Alternatives considered: (a) a host-side sequencer that withholds starts until peers are ready — rejected: it contradicts the dumb-host non-negotiable and merely moves the convergence problem into the host; (b) guests publish readiness over their log channel — rejected: log evidence is exactly the lossy surface this change removes from the critical path.

### D3 — Lossless observation is a kernel-side mirror, not a new channel semantics change

Decision: the kernel mirrors every log record the host admits from a guest's log channel into a bounded per-process host-side buffer (in the same code path that drains the frame from the ring, so the mirror cannot miss a record the host admitted). The live ring keeps `Drop` backpressure and weak-drain semantics for streaming consumers; assertion helpers read the mirror.

*Admission-time note (recorded during review):* mirroring therefore starts at host admission rather than at guest publication — a burst that overflows the ring between two host drains is not retained, because no reader can prevent an overwrite on a Drop ring. The spine guests publish far below ring capacity between drains, so the window is closed by volume margin; `reader-strength-as-capability` proposes closing it by construction with an upgraded host drainer holding every log channel.

Rationale: the failure class is "the record existed but the observer lost it" (ring overwrite, exit-time reap into the process-exited activity message). Mirroring at accept time makes observation monotonic without touching the guest-facing transport or adding backpressure that could stall guests. A bounded per-process mirror (sized generously above any legitimate test log volume, e.g. a few thousand records) keeps teardown bounded.

Alternatives considered: (a) give the log ring `Park` backpressure — rejected: it makes a chatty guest able to stall its own entrypoint on the test's drain rate; (b) keep patching wait helpers with reap-fallbacks — rejected: three per-site compensations already exist and each new test rediscovered the race.

### D4 — Unpin user-space tools; keep dated toolchains

Decision: gate and CI use system-installed `wasm-tools`/`openspec` and assert capability (a built module prints; strict validation runs), never version identity. Rust stable stays dated, because "system version" is meaningless for a toolchain on a fresh runner. The nightly was dated here as well ("`-Zbuild-std` builds need a known-good nightly"); `multithreaded-system-guest-rollout` reversed that once the platform's own guests moved to the nightly build: the newest compiler building them is the regression test against future compiler changes, so the nightly tracks the latest release. This supersedes the uncommitted workflow edits that pin wasm-tools to 1.259.0: the pin install lines and the gate's `WASM_TOOLS_VERSION` assertion are removed rather than reconciled.

Rationale: the pin broke every gate run the day 1.263.0 released — the failure the pin existed to prevent. A print-only tool whose output format is asserted structurally (declared shared memory present in the printed module) does not need version identity, and `wat 1.263` is already in the workspace dependency tree, so the ecosystem has moved.

Alternatives considered: pin CI's install to match the gate (the uncommitted direction) — rejected by decision of record: pins go stale faster than they are maintained; the mismatch class disappears only when the assertion does.

### D5 — Watchdog at the lane wrapper, not a new test runner

Decision: `scripts/flake-check.sh` and the gate's test steps bound each test with a watchdog (a `timeout(1)`-style wrapper per test invocation, plus `libtest`'s own report of over-budget tests), so a hang fails its lane with the test's name while the remaining steps still run. `cargo-nextest` remains the recorded candidate for sharding; adopting it now would change output format, retry semantics, and the wrapper's failure parsing in the same change as the behavioural fixes.

Rationale: the current gate's headline property (every step runs, summary prints, known-unknowns register appears) is destroyed by the only existing timeout — the 240-minute job kill. A per-test watchdog restores it without a runner migration.

### D6 — Event-driven spine waits with liveness backstops

Decision: spine waits become "await milestone/await mirrored log record, bounded by a liveness backstop". The bound tower (SHORT 30 s / OBSERVATION 60 s / CONVERGENCE 120 s / HANDSHAKE 420 s / port-lock 600 s) is not retuned — it is replaced: the backstop exists to catch a dead system, and its failure output names the missing event (D2/D3 provide the names). The 8×5 s retry loops around connection-level errors collapse into milestone awaits plus a single bounded retry.

Rationale: a bound cannot distinguish slow from dead; an event await can, and its failure is diagnostic. With D1 moving system guests off the carrier threads, convergence latency stops being load-coupled, so the generous bounds lose their reason to exist.

## Risks / Trade-offs

- [Nightly `-Zbuild-std` for all system guests makes wasm prerequisites slower and hostage to nightly regressions] → a broken nightly fails the prerequisites step loudly (setup error, not a test failure) and is visible as such. The nightly is deliberately not pinned (see D4): a nightly regression is meant to surface in the gate, on the platform's own guests, rather than be hidden by a pin.
- [Shared-memory multithreaded system guests surface new races their cooperative builds never hit] → the pool's single-flight task invariant and stage-2 wait-word conformance lane already cover this class; the spine, soak, and failure-injection lanes are the acceptance coverage, and the interpreter remains the reference oracle for differential triage.
- [Mirror retention could grow unbounded under a pathological guest] → hard per-process bound with drop-oldest; the bound is asserted in a soak lane check.
- [Unpinned tools could change output format and silently weaken a check] → checks assert structure (the printed module declares shared memory), which is the contract; a formatting-only change cannot pass a structural assertion that should fail.
- [Watchdog budgets misclassify a legitimately slow test as a hang] → budgets start generous (above the slowest passing test's observed time) and are per-lane constants subject to the same review as the bounds they replace; a watchdog hit reports the test's name and its elapsed time for triage.
- [Milestone declarations rot if a guest's readiness surface changes] → each declared milestone carries a scenario-annotated test; the traceability checker keeps the annotation adjacent to an asserting test.

## Migration Plan

1. Land the unpinning and lane fixes first (D4/D5, soak prerequisites, concurrency group) — independent, immediately unblock a green signal.
2. Land the mirror (D3) and migrate the four `wait_for_log*` helper copies to it — removes the lossy-oracle class before any timing change.
3. Land readiness milestones (D2) and migrate the identity/QUIC spines off the bound tower (D6).
4. Land the multithreaded/AOT system-guest switch (D1) last — largest blast radius; the spines already migrated in step 3 give deterministic coverage to catch regressions, and the interpreter path remains for differential comparison.
5. Rollback: each step is independently revertible; D1 reverts by rebuilding system guests without the `multithreaded` feature (the cooperative path is unchanged and still passes the pre-change spines).

## Open Questions

- Whether the durable mirror should also feed the `ProcessExited` activity message (replacing the exit-time channel drain) or remain a separate buffer — answerable during implementation without changing the spec's observable properties.
- Whether the watchdog wrapper should wrap individual `cargo test` invocations per binary or move to per-test granularity via `--exact` — decided when the wrapper landed: it bounds each `cargo test` invocation (the retry granularity `flake-check.sh` already had) and names the hung test from the runner's output. Per-test granularity would change libtest's own reporting and was not needed: the invocation bound already keeps one hang from costing the lane.

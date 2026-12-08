# Proposal: Stabilise Verification Timing

## Why

The `Test` workflow has failed 42 of its last 60 runs and every run since 2026-10-07: spine tests fail after 65-623 s of wall-clock waiting, the ignored pack alone consumes 25-70 minutes, and two independent gate steps (a stale `wasm-tools` version assertion, missing soak-lane build artifacts) fail runs before any behaviour is even exercised. The systemic diagnosis is architectural, not incidental: every system guest runs on the cooperative single-worker interpreter reactor where the wake-delivering thread (the one timer thread, the one poller thread) executes guest work inline; bootstrap has no readiness signal, so tests assert asynchronous convergence with 60-420 s wall-clock bounds and retry loops; and the tests' only assertion oracle is a deliberately lossy log ring whose records can be overwritten or reaped away. The system works; its verification story cannot observe that it works.

## What Changes

- **Lock in the execution-model decision: the platform's system guests run on the multithreaded AOT worker pool.** Every system guest shipped by the platform (discovery, store, identity, accountant, control plane, bridge, bridge-channel, DNS/HTTP/QUIC connectors) opts into the guest SDK's `multithreaded` feature and is built with the atomics target, so wake delivery sets a bit in the guest's wake bitmap and notifies the shared wake word instead of inline-executing the reactor on the timer/poller threads. The cooperative single-worker reactor remains the compatibility path for guests that do not export the worker entry (user guests, demos). *Rollout delivered by `multithreaded-system-guest-rollout` (engine TLS at wasmtiny `e7516150`; the two runtime/SDK lifecycle defects are closed there), which also replaced the parking-word wake carrier this proposal first described.*
- Make guest log evidence lossless for observers: the kernel mirrors every published log record into a durable host-side observation buffer, and the spine log-wait helpers read that mirror, so a correct guest can no longer fail a test because its records were overwritten or reaped.
- Add typed bootstrap readiness milestones: the runtime observes and exposes system-guest readiness events (discovery listener bound, identity CA issued, connector listening) that embedders and tests await deterministically, as observation only — boot stays declaration-order with no host-side dependency policy.
- Drive parked deadlines from the host: the 30 s host-queue receive deadline is evaluated by the timer driver rather than only on guest re-poll, and timer-driver startup failure is loud instead of silently disabling all guest timers.
- Make the gate fail fast and honest instead of slow: a per-test watchdog bounds every lane, every lane that runs the ignored pack builds its WASM prerequisites first, the soak lane's artifact absence stops masquerading as wake-test failures, and the gate gains a CI concurrency group.
- **Remove user-space tool version pins.** The gate and CI no longer assert exact `wasm-tools`/`openspec` versions; lanes use the system-installed versions, and the shared-memory declaration check passes with any release that can print modules. Rust stable stays dated; the nightly that builds the atomics guests deliberately tracks the latest release (`multithreaded-system-guest-rollout`: the newest compiler is the regression test against compiler changes); installable user-space tools are not pinned at all.
- Replace the escalating wall-clock bound regime (30/60/120/240/300/420/600 s) with event-driven waits whose bounds remain only as short liveness backstops.

## Capabilities

### New Capabilities

- `bootstrap-readiness`: typed, host-observed readiness milestones for system-guest services, awaitable by embedders and tests, with boot remaining declaration-order policy-free.

### Modified Capabilities

- `guest-worker-pool`: worker counts reflect schedulable capacity rather than raw host cores; a starved-but-joined pool stop is not misclassified as wedged. ("System guests execute on the dedicated worker pool" — the locked decision D1 — was moved to `multithreaded-system-guest-rollout`, which delivered it.)
- `guest-log-transport`: lossless host-side observation of published log records, durable across ring overwrite and process exit.
- `selium-runtime`: host-queue receive deadlines are driven by the timer driver; timer-driver startup failure fails bootstrap loudly.
- `verification-gate`: unpinned user-space tool versions, a per-test watchdog, pack prerequisites built in every lane that runs the pack, and event-driven convergence waits in spine tests.

## Impact

- System guests: all eleven crates under `guests/` enable `multithreaded` and move to the atomics build path; `scripts/build-all.sh` builds them with `-Zbuild-std` atomics; artifacts grow and the wasm-prerequisites step gets slower. *Delivered by `multithreaded-system-guest-rollout` with the engine TLS/indirect-context support pinned at wasmtiny `e7516150`.*
- Host: `crates/runtime` (bootstrap milestone observation, worker-count derivation, queue-deadline driving, timer-start failure), `crates/kernel` (log observation mirror), test harnesses under `crates/runtime/tests`.
- CI/gate: `scripts/gate.sh`, `scripts/flake-check.sh`, `scripts/build-all.sh`, `.github/workflows/ci.yml`, `.github/workflows/publish.yml`. The uncommitted wasm-tools pin edits in those workflow files are superseded by this change's remove-the-pin direction.
- Docs: `DESIGN-INTENT.md` (AOT is genuinely the default path for the platform's own stack; *delivered with 6.1 by `multithreaded-system-guest-rollout`*), `docs/verification-gate.md` (load-sensitive table, bounds policy), `docs/known-unknowns.md` (load-bounded entry, stale 1 ms poller note).
- No ABI or wire-format changes; the cooperative interpreter path remains supported and feature-gated as the reference oracle.

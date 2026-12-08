# Proposal: Multithreaded System-Guest Rollout

> **Planning complete.** The design and the refined task breakdown are in
> `design.md` and `tasks.md`; the design resolves the two open questions the
> proposal left (startup-failure surfacing and the wake graph).

## Why

`stabilise-verification-timing` decided (D1) that every platform system guest
runs multithreaded on the AOT worker pool. The engine work that blocked the
first rollout is now published and pinned:

- wasmtiny PR #21, commit `e75161509b297bb0de00457afc673f851795bd5d`
  (per-invocation `__tls_base` routing plus `__wasm_init_tls` blocks, and
  same-instance `call_indirect` propagation of the caller's per-invocation
  context). ABI v5.

With that pin, atomics system guests no longer trap: the discovery system
guest passes its bootstrap slice multithreaded, and the identity spine gets
through onboarding, mTLS, and the control plane. Two defects remain, both in
the **runtime/SDK lifecycle and wake graph**, not the engine:

1. **Asynchronous bootstrap failure is reported as success.** A pooled guest's
   entrypoint is polled to its first park at spawn; a failure that happens
   after that park (for example the HTTP connector's TLS-material load, which
   awaits the store) is never seen by bootstrap. The
   `http_connector_refuses_to_start_without_tls_material` test therefore boots
   the connector successfully instead of failing, even though the guest then
   exits. The `http-connector` spec requires a loud refusal.
2. **Cross-guest data-path wakes are unreliable under workers.** With no host
   re-poll, a worker-parked task depends entirely on the wake graph.
   Observed with all system guests multithreaded:
   - HTTPS: the connector accepts the connection and completes the TLS
     handshake; the demo accepts and logs the request and the response; the
     connector's in-flight request still never completes inside the bound.
   - QUIC: the connector sometimes misses its own `listener-accepting`
     milestone under load (the milestone is now named `listener-bound`).
   Cooperative execution has no such gaps because the host re-polls guests.

Two related fixes from the investigation are already in the tree and should be
kept:
- RPC reply waits no longer derive a `u64::MAX` sentinel from a fresh ring's
  generation `0` (which turned the wait into a self-wake spin).
- The guest SDK installs the generation-wait callbacks on every reactor entry,
  so raw-argument guests emit `GenerationAdvance` for cross-guest ring writes.

## What Changes

Preliminary scope (the follow-up agent should refine this):

- Make bootstrap observe a pooled guest's early failure and fail with a typed
  error, without reintroducing host-side dependency policy. Candidate
  approaches: wait for the initial entrypoint poll to reach a stable state and
  observe the process-exit/error activity for a short bounded window; or let
  the descriptor declare a startup-readiness milestone that the guest must fire
  (and treat a process exit before it as a bootstrap failure).
- Complete the cross-guest wake path for worker-pooled guests: guest→guest
  generation/queue handoffs, the host `GenerationAdvance`/`WaitRegister` path,
  and socket-readiness delivery must wake a parked worker deterministically.
  Acceptance is the HTTPS, QUIC, and identity spines passing with every system
  guest on the pool.
- Re-enable the rollout: the guest SDK `multithreaded` feature on the eleven
  system-guest crates, the atomics build path in `scripts/build-all.sh` and
  the test harness, and the bootstrap-level worker-pool regression.
- Retune the remaining wall-clock backstops only after convergence is
  event-driven end to end.

## Capabilities

### Modified Capabilities

- `guest-worker-pool`: the deferred "System Guests Execute On The Worker Pool"
  requirement from `stabilise-verification-timing`, plus the startup-failure
  and wake-delivery requirements the design adds, and a `MODIFIED` block for
  "Wake Delivery by Notify" (the bitmap carrier, region-addressed generation
  wakes) so the shipped requirement stops mandating the parking-word bump.
- `channel-wake-wait`: `MODIFIED` blocks for "Cross-Process Wait Registration"
  and "Cross-Thread Wake Delivery" — a wait the guest cannot attribute is
  registered naming task `0` and reached by region; the carrier follows the
  spawn-time execution mode.
- `verification-gate`: the nightly that builds the atomics guests tracks the
  latest release by decision, never a dated pin.

## Impact

- `crates/runtime`: bootstrap success/failure semantics for pooled guests,
  wake delivery, tests (`identity_spine`, `https_spine`, `quic_spine`,
  `multithreaded`).
- `crates/guest` / `crates/wire` / `crates/shm`: wake graph and RPC reply
  observation under workers (the RPC and generation-callback fixes above are
  the starting point).
- `scripts/build-all.sh`, the runtime test harness, and the eleven
  `guests/*/Cargo.toml` files (feature flags and atomics builds).
- Docs: `docs/known-unknowns.md` (remove the "system guests still run
  cooperatively" entry when the rollout lands), `DESIGN-INTENT.md`,
  `docs/verification-gate.md`.

## References

- `stabilise-verification-timing` section 4 (deferred tasks 4.1, 4.2, 4.5 and
  6.1) and its `design.md` D1.
- wasmtiny PR #21, `e7516150`.
- Evidence traces: the `docs/known-unknowns.md` entry "System guests still run
  cooperatively (multithreaded wake graph gap)" (an entry this change
  removes); the HTTPS run where the
  connector logs `accepted connection`, `TLS handshake complete`, and the demo
  logs `request received`/`response sent`, with no reply at the connector;
  the `http_connector_refuses_to_start_without_tls_material` bootstrap report.

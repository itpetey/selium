# Tasks

> **Gated:** task groups 1-3 depend on the cross-guest wake delivery work
> owned by `multithreaded-system-guest-rollout`; a parked writer is a new
> consumer of exactly that path. Do not start before its wake tasks land.

## 1. Protocol: one lever

- [ ] 1.1 Remove `ChannelBackpressure` from the `Channel` API and stop consulting the ring-header strategy byte (keep the byte reserved and ignored; no layout change). Writers decide drop-vs-park from the upgraded-slot set at their existing full-ring decision point, under the same single-writer-domain atomicity as the slot protocol. Add regressions: writer drops on full with no upgraded reader; writer parks against the slowest upgraded slot and resumes on advance; downgrade releases the anchor.
- [ ] 1.2 Implement the upgrade linearisation (D4): slot installed at the current write position atomically; the upgrader accepts pre-install history; drain-then-upgrade is the SDK/drainer default. Add a two-thread unit regression asserting the linearisation sentence from the design.
- [ ] 1.3 Define mixed-cohort drain semantics: weak readers keep snap-forward behaviour unchanged while upgraded readers hold the writer; unit-assert both behaviours on one ring.

## 2. Capability: blocking read is a privilege

- [ ] 2.1 Add the `BlockingRead` capability to `selium-abi`: resource-scoped selectors (`ResourceClass::SharedRegion` + region id, URI prefix, or namespace), not conferable by delegation; enforcement at `WeakReader::upgrade` — ungranted upgrade fails with a typed authorisation error and installs no slot.
- [ ] 2.2 Extend the resource handshake to carry `BlockingRead` for admitted peers (D3) and make the guest SDK's subscribe path upgrade on attach, so a rendezvous writer parks by construction. Add a regression proving a data-channel writer never silently drops when its SDK-subscribed reader is slow.
- [ ] 2.3 Add regressions: ungranted upgrade refused (typed error, no slot installed); granted upgrade parks the producer on the selected resource only; the grant is not conferable through `DelegateGrants`.

## 3. Log observation: the drainer

- [ ] 3.1 Implement the host drainer (per-runtime thread): upgraded readers on every `GuestLogRegister`ed channel, continuous drain into the kernel observation mirror, final drain at teardown before the region mapping is released (drain-then-release ordering; regions with remaining mappings are not destroyed). The mirror's public API is unchanged.
- [ ] 3.2 Make the drainer's failure loud: a stalled drainer's effect presents through the wedged-activity machinery, and a soak-lane check asserts drainer liveness across the run.
- [ ] 3.3 Migrate the spine log-wait helpers' verification claim: the admission-time residual window (`stabilise-verification-timing`'s recorded limit) is closed by construction — add the regression that failed before (a guest publishing faster than any test helper polls, with every record still observable through the mirror).
- [ ] 3.4 Gate the guest SDK's log writer park path on the wake-graph fixes; verify a parked log writer is woken by the drainer's slot advance on both the cooperative reactor and the worker pool.

## 4. Dual-path removal and the auditor

- [ ] 4.1 Remove the `GuestLogWrite`/`GuestLogRead` hostcalls and the kernel's host-stored log vector (`write_guest_log`/`read_guest_logs_from`); `GuestLogRegister` remains as the control-plane notification for the host observer.
- [ ] 4.2 Migrate the accountant's audit consumption to the discovery path: resolve `sel://process/<id>/logs` (or the registered custom URI), `Channel::attach`, read; grant the accountant scoped `BlockingRead` where the audit wants backpressure. Verify the metering audit assertions pass unchanged through the new path.
- [ ] 4.3 Confirm the ABI surface rejects (or no longer encodes) the removed hostcalls, and no grant surface references them.

## 5. Migration of Park consumers

- [ ] 5.1 Migrate every existing Park channel consumer (transport, `byte_channel`, host queues, io_channels) to upgrade-at-attach via the handshake grant; delete the `backpressure() == Park` call-site branches. Verify with the full ignored pack.
- [ ] 5.2 Remove `Channel::blocking_reader`/`blocking_writer` and the `ChannelBackpressure` type; grep the workspace clean of both names (docs included).

## 6. Documentation and record

- [ ] 6.1 Record the D3 reversal in the parent change's artefacts per the new facts in this change's design (D6), and close `docs/known-unknowns.md`'s admission-time residual-window entry (opened by `stabilise-verification-timing`'s review).
- [ ] 6.2 Update `docs/verification-gate.md` (the mirror is now drainer-fed and lossless by construction; strong observation is a granted configuration) and `DESIGN-INTENT.md` if the channel-strength statement changes.
- [ ] 6.3 Run the full gate plus the soak lane; confirm no spine regresses under load and the watchdog introduces no false hangs; retune the spine backstops only after convergence is verified event-driven end to end.

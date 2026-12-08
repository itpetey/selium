# Proposal: Reader Strength As Capability

> **Preliminary.** This change records the design direction agreed while
> reviewing `stabilise-verification-timing`: channel reader strength becomes
> a capability-gated privilege instead of a producer-declared strategy. The
> spec deltas and task breakdown below are the reviewed shape; the agent who
> picks this up should re-verify the wake-graph prerequisites (it is gated on
> `multithreaded-system-guest-rollout`) and refine the linearisation rule
> against the current `selium-shm` slot protocol before applying. Its delta
> scenarios are waived in `openspec/traceability-waivers.md` until they land.

## Why

`stabilise-verification-timing` closed the lossy-observation failure class
with a kernel-side mirror fed at host admission time, and honestly recorded
the residual window: a burst that overflows a log ring *between* two host
drains is lost, because no reader — strong or weak — can prevent an
overwrite on a Drop ring. The root cause of that residual is architectural:
the ring protocol stretches **one mechanism (reader slots) across two
levers** — the producer-declared `ChannelBackpressure` strategy byte (set
once at channel creation, immutable thereafter) and the reader type
(`WeakReader` vs `BlockingReader`). On a Drop channel a `BlockingReader` is
just a `Reader`: the writer ignores its slot, so the type promises a
strength the protocol will not deliver; callers must consult the strategy
byte (`transport.rs` branches on `backpressure() == Park`) to know whether
the type means anything. Meanwhile the platform's only cross-guest log
consumption mechanism is the legacy `GuestLogWrite`/`GuestLogRead` hostcall
dual-path — host-in-the-data-path copies through a kernel-side vector,
which the same spec set already superseded with
`sel://process/<id>/logs` discovery and `Channel::attach`.

Blocking a producer is a real, sometimes *wanted* privilege: a trusted
auditor (the accountant's metering audit path is the live in-tree example)
should be able to hold a producer's log stream and consume it
transactionally. Today that privilege is expressed poorly: either as an
impossible-for-anyone architectural property (the host is the only reader,
so no guest can ever block another) or as a creation-time strategy the
consumer cannot influence. The capability system is the platform's native
tool for exactly this shape: an unforgeable, resource-scoped,
review-granted privilege.

## What Changes

- **One lever.** `ChannelBackpressure` is removed: no channel declares a
  backpressure strategy, and `Channel::blocking_reader`/`blocking_writer`
  are removed. Writer behaviour is emergent from the ring's *current*
  readers: drop-on-full while no upgraded reader holds a slot, park against
  the slowest upgraded slot while one does. The ring-header strategy byte
  stays reserved (no layout change; its value is ignored).
- **Blocking read is a granted privilege.** `WeakReader::upgrade` installs
  a reader slot and requires the new `BlockingRead` capability
  (resource-scoped, not conferable); an ungranted upgrade fails with a
  typed authorisation error and installs nothing. `downgrade` releases the
  slot. The host's own observation readers are the capability authority,
  not a subject.
- **Rendezvous channels stay lossless by construction.** The resource
  handshake that admits a peer to a data channel carries `BlockingRead` for
  that resource, and the SDK's subscribe path upgrades on attach — a
  data-channel writer can never silently drop because its reader forgot a
  step the platform performed.
- **Log observation becomes lossless end to end.** A continuous host-side
  drainer holds an upgraded reader on every registered log channel and
  feeds the kernel's durable observation mirror; teardown performs a final
  drain before releasing the region mapping (regions with remaining
  mappings are not destroyed — already the spec'd co-owner semantics). The
  mirror itself stays: retention past observer exit and past process death
  is a retention property no channel strength provides.
- **The legacy log hostcalls are removed.** `GuestLogWrite`'s host-stored
  vector and `GuestLogRead`'s dual-path merge are deleted; third-party
  consumption (the accountant first) resolves the discovery URI, attaches,
  and reads — upgrading only with a grant. `GuestLogRegister` stays: it is
  the control-plane notification that tells the host observer where to
  attach.
- **This reverses `stabilise-verification-timing` design D3's rejected
  alternative (a) on the record**, with new facts D3 did not have:
  blocking is now a granted, auditable contract rather than an
  architectural property; regions are mapping-pinned so post-exit
  consumption works; and the drainer is a dedicated parallel reader, which
  was D3's stated failure condition ("stall its own entrypoint on the
  test's drain rate"). The stall coupling does not disappear — it is
  accepted, granted, and made loud (see design risks).

## Capabilities

### Modified Capabilities

- `selium-shm`: reader strength is upgraded, not declared; writer
  full-ring behaviour is emergent from upgraded reader slots.
- `channel-wake-wait`: park backpressure fires only while an upgraded
  reader holds the ring; slot-advance wakes replace strategy selection.
- `capability-enforcement`: `BlockingRead` — a new, scoped, non-conferable
  capability gating reader upgrade; the resource handshake carries it for
  rendezvous peers.
- `guest-log-transport`: the log channel declares no strategy; the host
  observes through an upgraded reader with a continuous drainer feeding the
  durable mirror; third-party consumption rides discovery and attach
  instead of the legacy hostcalls.

## Impact

- `crates/shm`: `ChannelBackpressure`, `Channel::blocking_(reader|writer)`
  removal; slot-set writer logic; upgrade/downgrade linearisation;
  mixed-cohort (weak + upgraded readers on one ring) drain semantics.
- `crates/abi`: the `BlockingRead` capability and its enforcement surface;
  `GuestLogWrite`/`GuestLogRead` removal from the hostcall enum.
- `crates/guest`: log channel creation loses its strategy argument;
  subscribe upgrades by default on handshake-granted channels.
- `crates/kernel` / `crates/runtime`: the log drainer (per-runtime thread,
  upgraded readers on registered channels, feeds the mirror, final drain at
  teardown); teardown ordering (drain-then-release).
- `guests/accountant`: audit consumption migrates from the legacy
  hostcalls to discovery + attach (+`BlockingRead` grants).
- Every existing Park channel consumer (transport, `byte_channel`, host
  queues, io_channels) migrates to upgrade-at-attach.
- Docs: `docs/known-unknowns.md` (the mirror's admission-time residual
  window entry closes), `DESIGN-INTENT.md`, `docs/verification-gate.md`.
- No change to the multi-memory header, `WASM_PAGE_SIZE`,
  `RING_HEADER_SIZE`, or any wire format.

## References

- `stabilise-verification-timing` design D3 and its recorded alternative
  (a); the residual admission-time window that change documents.
- `multithreaded-system-guest-rollout` — this change lands alongside it:
  writer park needs the same reliable cross-domain slot-advance wakes.
- `capability-enforcement` "Cleanup Preserves Co-owners" (mapping-pinned
  regions) and "Ownership-Checked Attach" (the handshake surface).
- `guest-log-transport` "Third-party log stream discovery" — the
  already-spec'd consumption path this change makes the only one.

# Design

## Context

The ring protocol already contains every mechanism this change needs:
reader slots (`layout.rs` slot allocation, the `reader_slot_counter`),
wait-word park/wake, `WeakReader::upgrade` / `BlockingReader::downgrade`
(`channels/reader.rs`), and mapping-pinned regions (a region with a
remaining mapping is not destroyed — `capability-enforcement`'s
"Cleanup Preserves Co-owners"). What it lacks is a single honest lever:
today the *producer* declares `ChannelBackpressure` once at channel
creation, and that byte decides whether anyone else's reader slot means
anything. On a Drop channel a `BlockingReader` is indistinguishable from a
`WeakReader` — the writer ignores slots — so the type system claims a
strength the protocol voids, and `transport.rs` must branch on the
strategy byte to know which reader construction is real.

`stabilise-verification-timing` worked around the resulting observation
gap (lossy-by-volume-margin evidence) with a kernel-side mirror fed at
host admission time, and recorded the residual window honestly. This
change closes that window by making reader strength a first-class,
capability-gated runtime state, and revisits D3's rejected alternative
(a) with facts D3 did not have.

Constraints that shape the approach: the engine boundary (wasmtiny owns
concurrent execution and host wait/wake mechanics; Selium owns the ring
protocol and policy); the single-writer-domain rule per ring; the dumb
host (no dependency policy — a grant is a fact recorded at config time,
not a decision the host makes at runtime); `stabilise-verification-timing`
landed a mirror whose API must keep working for the spine tests; and the
wake-graph work `multithreaded-system-guest-rollout` owns is a
prerequisite, because a parked writer is a new consumer of cross-domain
wakes.

## Goals / Non-Goals

**Goals:**

- One lever: reader strength, held per-reader, transitioned only through
  `upgrade`/`downgrade`, gated by a capability.
- Log observation that is lossless end to end: an upgraded host reader
  feeding the durable mirror, with a final drain at teardown.
- Third-party log consumption rides the already-spec'd discovery + attach
  path; the legacy `GuestLogWrite`/`GuestLogRead` dual-path is deleted.
- No silent data loss for rendezvous channels during or after migration:
  if a writer must park, its reader is upgraded by construction.

**Non-Goals:**

- No change to the multi-memory header layout, `WASM_PAGE_SIZE`, or
  `RING_HEADER_SIZE`; the strategy byte's offset stays reserved and
  ignored.
- No removal of the durable observation mirror. Retention past observer
  exit and past process death is a retention property, not a transport
  property; no reader strength provides it.
- No host-side dependency policy: `BlockingRead` grants are declared in
  descriptors/config and enforced mechanically.
- No change to the single-writer-domain rule or the writer-slot
  self-anchoring protocol (multi-writer rings keep their existing
  writer-slot semantics untouched).

## Decisions

### D1 — One lever: strength is per-reader and dynamic

Decision: remove `ChannelBackpressure` from the protocol and from the
`Channel` API (`blocking_reader`/`blocking_writer` included). A writer's
full-ring behaviour is a *function of the ring's current upgraded
readers*: overwrite the oldest frame while the upgraded-slot set is
empty; park against the slowest upgraded slot while it is not. The
strategy byte in the ring header stays as a reserved, ignored offset so
no layout break occurs.

Rationale: the strategy lever makes strength a producer's unilateral,
creation-time declaration that no later participant can change — the
exact complaint that started this design. Emergent strength is honest in
the type system (`WeakReader` never blocks anyone; an upgraded reader
does, now and observably), and it lets a *consumer's* grant decide
backpressure per resource rather than a producer deciding for all
consumers for ever.

Cost accepted: mixed cohorts. Weak and upgraded readers share one ring;
the weak drain keeps its snap-forward behaviour while upgraded readers
hold the writer. The slot-set scan joins the writer's existing
full-ring decision point, under the same single-writer-domain
atomicity the slot protocol already uses.

### D2 — Blocking read is a granted privilege, not an architectural property

Decision: a new capability `BlockingRead`, resource-scoped
(`ResourceClass::SharedRegion` plus a region id, URI prefix, or
namespace selector), **not conferable** by delegation (house pattern for
dangerous capabilities: `RouteClaim`, `MintCertificate`). Upgrading
without a matching grant fails with a typed authorisation error and
installs no slot. The host's own observation readers upgrade directly:
the host is the capability authority, not a subject.

Rationale: this is the capability model doing what it exists for. The
DoS vector a guest-held strong reader would otherwise open (attach and
never advance → park the producer) becomes a *contract between granted
parties*, auditable at grant time. The accountant's transaction-audit
consumption is the motivating in-tree case: today it rides the legacy
hostcall dual-path; under this design it holds a scoped `BlockingRead`
grant, attaches the peer's log channel, and the peer's writer parks
while the auditor works — exactly the wanted semantics, now explicit.

### D3 — Rendezvous channels stay lossless by construction

Decision: the resource handshake that admits a peer to a data channel
carries `BlockingRead` for that resource, and the guest SDK's subscribe
path upgrades on attach. A data-channel writer parks when the ring is
full because its reader is upgraded; the failure mode "rendezvous
reader forgot to upgrade, writer silently drops" cannot occur through
the SDK.

Rationale: removing the strategy byte would otherwise change the
default for every existing Park channel from guaranteed-park to
drop-unless-upgraded — a silent data-loss regression for the platform's
core rendezvous pattern (host queues, transport, `byte_channel`). The
handshake grant makes the desired strength a property the *platform*
establishes when the participants are admitted, which is where the house
style puts such facts (declaration-time, mechanically enforced).

### D4 — Upgrade/writer linearisation

Decision: an upgrade installs its slot at the ring's current write
position, atomically (the existing `reader_slot_counter` fetch-add plus
a position store). The writer's full-ring decision re-reads the slot
set at each decision point. A frame committed before an upgrader's
install position is **not protected**: the upgrader accepts
pre-install history as lost, or drains before upgrading (the drainer
and the SDK subscribe path drain-then-upgrade, which makes the
observable window a single protocol point rather than a race).

Rationale: this gives upgrade a defined linearisation without a
writer-side lock: no writer can overwrite a frame *after* observing an
installed slot, and no upgrader can claim protection for a frame the
writer had already decided to overwrite. The contract is statable in
one sentence and testable with a two-thread unit regression.

### D5 — The log drainer: a dedicated, upgraded, parallel reader

Decision: the runtime runs one drainer per runtime (a host thread, not
per-process) that holds upgraded readers on every registered log
channel and continuously drains into the kernel observation mirror.
Teardown ordering is drain-then-release: the drainer performs a final
drain before the region mapping is released; regions with remaining
mappings are not destroyed, so post-exit consumption completes. The
mirror's public API (`read_log_mirror`/`observe_log_mirror`) is
unchanged — the spine helpers keep working.

Rationale: this is the "parallel log reader" that answers the stall
objection to strong log readers: the guest's writer parks only on the
drainer's scheduling latency, not on a test's poll rate. And the
admission-time residual window `stabilise-verification-timing`
recorded closes: the drainer's upgraded reader means the ring can no
longer overwrite a record before the host admits it.

The stall coupling D3-of-the-parent-change rejected is hereby
*accepted*, with eyes open: a chatty guest whose drainer is
descheduled parks. That is a real cost, bounded by (a) the drainer
being a dedicated thread with no other duty, (b) drainer liveness being
asserted in the soak lane, and (c) a wedged-drainer failure presenting
through the existing loud fault machinery (the guest's wake-starvation
shows up as a wedged activity event), not as silent log loss.

### D6 — This change reverses the parent's D3 alternative (a) on the record

`stabilise-verification-timing` design D3 rejected "give the log ring
Park backpressure" because "it makes a chatty guest able to stall its
own entrypoint on the test's drain rate". That rejection was correct
against the design as then framed: blocking was an architectural
property any attacher could trigger, with no dedicated reader and no
privilege model. The facts are now different, and the house rules allow
reopening a decided alternative on new facts:

- blocking is a granted, scoped, non-conferable contract (D2), not an
  open architectural property — the DoS lever is policy now;
- a dedicated drainer (D5) exists, so the drain rate is the platform's,
  not the test's;
- regions are mapping-pinned, so the post-exit story works (the parent
  change's review verified this in `release_log_channel`'s own docs).

What does *not* change: telemetry stays non-blocking by default for
ungranted observers, and the durable mirror stays as the evidence
plane (retention past process death and past observer exit).

## Risks / Trade-offs

- [A stalled drainer parks every chatty guest] → dedicated thread,
  soak-lane liveness assertion, and the failure presents loudly (wedged
  activity event) rather than as silent evidence loss. Gated on the
  wake-graph fixes so a parked writer is reliably woken.
- [A dropped-upgrade protocol misuse reintroduces silent data loss on a
  rendezvous channel] → D3's handshake grant plus SDK-construction
  (subscribe upgrades); a misuse requires bypassing the SDK.
- [Mixed cohorts complicate the drain contract] → weak drain keeps
  snap-forward semantics unchanged; upgraded readers are a strict
  addition; both behaviours are unit-asserted.
- [Migration breadth: every Park consumer changes] → mechanical
  (upgrade at attach where the Park strategy used to guarantee park),
  but wide; the migration is its own task group with the ignored pack
  as acceptance.
- [The upgrader's pre-install acceptance surprises a late attacher] →
  stated in the requirement scenario (upgrade accepts pre-install
  history); the SDK subscribe path drains first.

## Migration Plan

1. Land the wake-graph prerequisites (`multithreaded-system-guest-rollout`:
   cross-guest wake delivery to parked tasks). This change's parked
   writers are new consumers of exactly that path. This change lands
   alongside or after it.
2. Land the protocol (D1/D4) behind the existing Park/Drop behaviour:
   Park channels = "handshake grants + subscribe upgrades" produces the
   same observable semantics; the strategy byte stops being consulted.
3. Land `BlockingRead` (D2) and the handshake grant (D3); migrate the
   Park consumers; the ignored pack is the acceptance surface.
4. Land the log drainer (D5) and delete the legacy log hostcalls; migrate
   the accountant to discovery + attach.
5. Rollback: each step is independently revertible; the strategy byte's
   reserved offset means the pre-change protocol can be restored by
   re-consulting it.

## Open Questions

- Drainer placement: a runtime-owned thread (lifecycle with the
  bootstrap/teardown it serves) versus a kernel primitive thread (with
  the mirror it feeds). Leaning runtime-owned: the kernel stays
  primitive, and the drainer is orchestration. Decide at implementation
  against the teardown ordering work.
- Whether a hard-never-park per-channel opt-out is needed for
  latency-critical guests (a producer that must guarantee its own
  progress even against a granted reader). Default answer: the grant is
  the control — do not grant `BlockingRead` on that channel; revisit if a
  real guest needs the guarantee stated on the producer side.
- Whether the strategy byte's reserved offset should eventually be
  reclaimed in a future header revision (deferred; no layout change
  here).

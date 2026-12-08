# Known-unknowns register

A green gate means "green within the coverage below", not "no known unknowns".
This register lists what the gate does **not** exercise. It is deliberately
short and specific: an entry is a gap someone could close, not a disclaimer.

The gate prints the open entries with every result (`scripts/gate.sh`), so a
green run is read as qualified by this list. Record a new gap here when it is
identified rather than leaving it implicit.

## Platform coverage is Linux-only

CI and the default `scripts/gate.sh` run on Linux. Darwin's permanently
Stage-1 wait words, Windows/FreeBSD wait-word builds, and the pthread-backed
std behaviour macOS exposes are not asserted by the gate. `--native` on macOS
covers the host subset only and says so.

## Consumer writes to shared regions are trusted

A consumer granted a writable mapping can write anywhere in that region,
including ring coordination words it does not own. The platform does not
enforce consumer-write isolation; the dedicated
`hardened-consumer-shared-memory` change owns that boundary and its acceptance
coverage. Until it lands, shared-memory integrity assumes well-behaved
consumers rather than defending against a hostile co-tenant with a writable
mapping.

## Platform artifact support is bounded by the advertised runner matrix

The source gate builds and runs the Linux spine set. The release workflow builds
and smokes the runtime component on every advertised target (Linux x86_64/ARM64
GNU, macOS ARM64, Windows x86_64/ARM64 MSVC) by starting it and bootstrapping the
golden-path guest from an isolated package with no source checkout. Matrix rows
only stage archives; one aggregate job uploads them after every target passes.
What is still not covered: targets outside that matrix, the `sel` and
system-guest assets (not bundled yet), and running the full spine set on each
non-Linux target — the per-target smoke proves startup and guest bootstrap, not
the whole platform.

## Pooled guests have no per-worker thread-local state — only the SDK's own use is guarded

Every wasmtiny revision before the pinned `e751615` gave a pooled guest's
whole worker pool one shared `__tls_base`-relative thread-local cell (its
documented contract: "without it a `__tls_base`-relative thread-local is
shared across invocations"). Reading such a cell as "the task this worker is
polling" is what parked the HTTPS connector's forwarded requests
intermittently until generation wakes were addressed by region (see
`multithreaded-system-guest-rollout`, design D6). `e751615` changed the
contract: `invoke_shared` — the path the worker pool enters through — gives
each invocation a private, zeroed TLS block initialised by the module's
`__wasm_init_tls`, provided the module exports `__tls_base`, `__wasm_init_tls`
and a nonzero `__tls_size` (the atomics build recipe does), and per invocation
rather than per thread: a worker keeps its own only because it parks inside
its single invocation. The engine's own test pins that
(`concurrent_invocations_get_private_tls_blocks`); no Selium-side test does.

Selium nevertheless rests nothing on it. The SDK admits a `thread_local!`
only under a stated policy, and `pooled_state_is_not_thread_local` enforces
it: the executor's "task being polled" cell is read only on the cooperative
build, and a pooled guest's generation wakes are addressed by region, which
needs no task identity at all. The same file rejects a `parking_lot`
dependency in any guest manifest (its wasm parker panics without the crate's
`nightly` feature, which is how the pooled QUIC connector died) — in the
guest manifests, in the SDK crate manifests, and in the resolved wasm
dependency closure of `selium-guest` (`cargo tree`), so the dependency
cannot arrive through a feature toggle or a transitive default either. What
is **not** guarded: guest crates' own `thread_local!` use beyond the SDK, and
the dependencies. `std`, `tokio` (its cooperative budget is a thread-local),
`rustls`/`ring` and others carry thread-locals whose privacy on a pooled
guest rests entirely on that engine contract; each is believed benign for
the way the guests use them, but nothing in this workspace asserts it, and a
dependency upgrade could add one that is not.

## Stopping a cooperative guest does not exclude an in-flight poll

`stop_process` detaches a cooperative guest's region mappings without first
taking the execution guard that serialises its reactor polls, so a late
wake's poll can still be running inside the guest while its regions go away
and trap with `MemoryOutOfBounds`. Observed once in a traced DNS spine run,
in the last 200 ms of a passing test while the test's own `stop_process` ran.
The guest is being destroyed at that point, so the trap is harmless there,
and the pooled path is unaffected (its workers observe the stop word before
teardown joins the pool); nothing asserts the ordering, and a teardown that
needed the guest's final pass to complete — a flush, a durable record —
could not rely on it.

## Multi-host and distributed behaviour is not tested

Every spine binds loopback or a single host: no cross-machine networking,
partition, clock skew, or failover is exercised.

## Network conditions are benign

QUIC/TLS spines run over loopback with no packet loss, reordering, or
bandwidth limit. Congestion-control behaviour and retry storms under a hostile
network are unknown.

## Crash consistency is injected at named boundaries, not at machine level

The crash lane tears the on-disk framed log/manifest at every byte offset (a
short write) and corrupts a written record's checksum, then asserts replay is
the complete prefix; those tests are named `format_*` because they exercise the
record format, not a component. The store has real interruption/restart tests
between blob append and manifest publish and around injected append/sync
failures. Identity and control-plane currently have projection/replay tests,
but their failed-commit cases still use local commit helpers rather than
interrupting the real store append/sync path and restarting the component;
those helper-only cases are not component crash evidence. The required durable
agent hook is a fault at the actual `DurableLog::append`/`StoreRequest::Sync`
boundary, followed by a fresh component projection over the same volumes and
an exact acknowledged-prefix assertion. The gate still does not power-cut the
machine, fail a real `fsync`, kill a guest process mid-write from outside, or
corrupt the storage medium beneath the file, so filesystem-level ordering
guarantees are assumed, not tested.

## Pooled system guests: what the evidence does not cover

Every platform system guest is built multithreaded with the atomics target and
executes on a dedicated AOT worker pool. The wake graph that blocked the first
rollout is closed and regression-tested: host-to-guest task wakes travel a
lossless coalescing bitmap (the 32-slot ring they used to share dropped every
wake past its capacity), a generation wait is addressed to the guest by region
so a wait registered through a wrapped future waker is still deliverable, and
a pooled guest that exits before its declared startup milestone fails
bootstrap by name. The engine's per-invocation TLS and indirect-context
support every pooled guest is built for (the atomics recipe exports the TLS
symbols) is exercised by every pooled spine; as recorded above, nothing in
Selium depends on it.

What remains unknown:

- The spines' serving guests and probes (`quic-demo`, `dns-demo`, the
  `*-probe` fixtures) are not system guests and stay on the cooperative
  reactor. For those protocols the pooled evidence therefore covers the
  connector side, not the serving side; `http-demo` is the pooled serving
  guest the HTTPS spine exercises.
- The soak and crash-consistency lanes pass on the Linux gate with every
  system guest pooled, but each has done so once, and the ignored pack has
  passed pooled in a single run. One green pass cannot separate "fixed" from
  "not yet observed": the first pooled pack run surfaced a pre-existing
  kernel poller race (an edge already pending at registration was dropped)
  and a racy assertion in a new lane. The scheduled lane's repeated pack run
  is still the flake census.
- A teardown race on the cooperative path (the entry "Stopping a
  cooperative guest does not exclude an in-flight poll", above) was observed
  again in a traced DNS run, as the demo logging a guest poll after its
  mailbox had been reclaimed. It predates this change, affects only guests
  without the worker entry, and is not fixed.
- A bucket collision in the wake bitmap costs one spurious poll and never a
  lost wake. A guest that parks a very large number of tasks on one region
  pays that poll per advance; the cost is not measured under adversarial task
  counts.
- `route-ready` is a proxy for resident. The milestone fires at the guest's
  attachability declaration, the host-visible step before its discovery
  registration RPC, so a guest that declares its route and then fails to
  register it is still reported resident. There is no host-visible trigger
  for the registration itself without a new ABI surface; the connector
  milestone (`listener-bound`) has the same shape, firing at the bind before
  the route is registered.
- `bridge-channel` declares no startup milestone. It is a per-connection
  child the bridge spawns, and its first act is an attach, for which no
  host-observable trigger exists; an asynchronous startup failure of that
  guest is therefore still reported as success. Every other system guest
  declares one in every descriptor the spines boot it from.
- Two residuals of the starved-stop budget (from
  `stabilise-verification-timing` 4.4): the scheduling-delay sample that
  selects the extended stop budget is taken once at pool provisioning, so
  load arising between spawn and stop is invisible to it (closing that
  needs the engine to accept a budget at stop time); and no end-to-end
  regression drives a worker that joins between the nominal and extended
  budgets — the selection is asserted at the mapping level only.
- The CPU-quota default for worker counts is verified only as a pure
  mapping (`worker_count_honours_a_cpu_quota`) plus a host-conditional
  assertion that is vacuous where no cgroup quota exists. No lane runs the
  pool inside a quota-limited container (`docker run --cpus=…`), so
  "pool sizes in a quota-limited container do not exceed the allowance" has
  not been observed end to end.

## Load is bounded

The soak lane exercises repeated spawns, timers, and registrations at a rate a
CI runner can sustain. The platform's system guests run on their own worker
pools, so a long connector reactor pass — a TLS handshake under pack load —
occupies the connector's workers instead of delaying every other guest's
wakes: the kernel poller and timer threads keep delivering while it runs (the
pooled scheduling-isolation lane pins that ordering). Milestone awaits and the
durable log mirror keep convergence observation event-driven. Sustained
multi-tenant load, adversarial scheduling beyond the worker pool, and
hour-scale runs are still not covered, so slow leaks beyond the soak window
are unknown.

## Adversarial wire input beyond the fuzz-smoke seed corpus

Hand-written codec tests cover malformed, truncated, and conflicting frames at
each parser, and `scripts/fuzz-smoke.sh` replays a checked-in seed corpus
through every hardening target. What remains unknown is coverage beyond each
lane's short wall-clock budget and the quality of the seed corpus; see the
continuous-fuzzing limitation below.

## Guest ABI drift is lockstep, not a compatibility window

Hostcall-using modules export `__selium_abi_version`, which the runtime checks
before guest execution, and every request retains a fixed magic/version
preamble ahead of rkyv dispatch. Legacy, older, and newer modules fail bootstrap
with both versions named. The reverse direction is **not** supported: a host
built before negotiation cannot interpret the new module contract, so mixed
host/guest versions are forbidden during the alpha. Artifacts are rebuilt and
released in lockstep; no broader compatibility window is claimed.

## Continuous fuzzing is not yet a merge gate

Short fuzz-smoke targets cover hostcall envelopes, multi-memory headers, frame
codecs, and module probing (`scripts/fuzz-smoke.sh`, seed corpus under
`fuzz/seeds/`), and run in a bounded CI lane. A scheduled nightly workflow
(`.github/workflows/fuzz-nightly.yml`) extends each target's budget and caches
the working corpus between runs. Neither lane is continuous fuzzing: coverage
beyond each budget, dictionary quality, and long-horizon discovery remain
unknown.

## Traceability is claimed, not proven

`scripts/check-traceability.sh` requires each annotation to sit directly above
a test function (trailing declaration blocks fail, and `--self-test` pins that
classifier), and proves that a scenario names such a test or a reviewed waiver.
It cannot prove that the test genuinely asserts the scenario: annotations are
reviewed when added and can rot when a test changes, so `--report` shows drift,
not intent.

Main specs have been reconciled to the current multi-memory, root-level SDK,
mio/std-networking, and connector behaviour. Remaining scenario-specific waivers
in `openspec/traceability-waivers.md` document structural properties or genuine
coverage limitations rather than removed APIs. Delta scenarios of an unparked
active change follow the same rule, so a change cannot be archived with
unannotated new scenarios.

## Soak and crash lanes run nightly, not per merge

A regression that only appears in the long lanes is merged before it is
reported. The nightly run is the first evidence, not a pre-merge guarantee.

## A slow blocking writer anchors the ring window by design

A blocking writer's slot bounds how far other writers may run ahead of its last
committed frame (documented Park backpressure). A writer that goes permanently
idle therefore caps the ring window at one capacity past its position, and the
window arithmetic is not fuzzed: a long-idle neighbour, or many writers with
skewed progress, is only covered by the hand-written slot tests in
`selium-shm` and by the spine/soak lanes. Writers no longer pin themselves
(`reserve_tail_for_writer` excludes the caller's own slot, and the slot advances
to the end of each committed frame), so the large-frame and late-join cases the
bridge's acceptance-frame test used to expose are covered; whether the
cross-writer window itself should be reader-relative remains a ring-protocol
design question rather than a fixed race.

## Watch-driven boot convergence still depends on discovery reachability

`Context::resolve_ready` and protocol-handler resolution converge on
route-watch events, but the initial authoritative `lookup` and the re-resolve
after each appearance still ride the discovery RPC path. A permanently stalled
discovery connection surfaces as a typed lookup error or the milestone's
liveness backstop, not as a converged route: there is no host-side readiness
sequencer behind it.

## Convergence is event-driven, but its backstop is still a wall clock

The spines await descriptor-declared readiness milestones and records in the
kernel's durable log mirror; the reviewed bound (for example
`OBSERVATION_BOUND` or `CONVERGENCE_BOUND`) now only catches a dead system.
Convergence observation no longer depends on retry timing, and a connector's
reactor pass runs on its own workers rather than on the thread that delivers
other guests' wakes, so the earlier sequential-load failure mode no longer
has a path to delay a handshake. Residual unknown: a burst that exceeds both
the kernel receive buffer and the 1 MiB rewrite ring can still drop
datagrams, and sustained adversarial datagram load is not covered; the claim
is "the handshake completes / the milestone fires", not "no packet is ever
dropped".

## Log observation is lossless from admission, not from publication

The kernel mirrors every log record the host admits (drains) from a guest's
channel, bounded per process with drop-oldest retention, and the mirror
outlives both ring overwrite and process exit. A record the ring overwrote
*before any host drain* is not retained: no reader, weak or strong, can
prevent an overwrite on a Drop ring, so the guarantee starts at host
admission rather than at publication. The spine guests publish far below ring
capacity between drains, so the window is closed by volume margin rather
than by protocol; the `reader-strength-as-capability` change proposes
closing it by construction with an upgraded host drainer holding every log
channel.

# To do

This register consolidates outstanding, delayed, and deferred work from
`README.md`, `DESIGN-INTENT.md`, `docs/known-unknowns.md`, the active and parked
OpenSpec changes, in-code deferred/TODO comments, and the reviewed traceability
waivers. Item order is arbitrary for this first pass.

Where a change directory is named, that change owns the spec and its acceptance
criteria. `NONE` means no change has been written yet; the referenced source
records the intent. No `// @todo` markers exist in the tree at the time of this
pass; the one in-code `TODO` is item 30.

## 1. Multi-host clustering and the cluster system guest

Spec: cluster-scaling

The system guests are single-host: there is no cross-machine transport,
membership, partition handling, clock-skew handling, failover, or distributed
discovery. `guests/cluster` is retained in-tree but frozen (not a workspace
member); it records two day-1 boundaries, DNS TXT publishing and a QUIC mTLS
bridge. The parked `cluster-scaling` change covers gossip peer discovery,
hierarchical clustering, connection pooling/reuse, and load shedding.
Geographic routing, multi-region deployment, and cross-data-centre replication
remain deferred.

### References

1. `README.md` lists multi-host clustering as explicitly not working and notes the frozen cluster, scheduler, and supervisor guests.
2. `DESIGN-INTENT.md` defers clustering and names the frozen `guests/cluster` sources.
3. `guests/cluster/src/lib.rs` records `DnsTxtPublishing` and `QuicMtlsBridge` as deferred day-1 work.
4. `openspec/changes/cluster-scaling/PARKED.md`, `proposal.md`, and `tasks.md` describe the post-baseline scaling design and its deferred items.
5. `docs/known-unknowns.md` records that no cross-machine networking, partition, clock skew, or failover is exercised.

## 2. Scheduler placement, supervision, and direct-ops control verbs

Spec: NONE

The control plane owns and persists desired state, but a `deploy`, `scale`, or
`stop` that needs scheduler application returns the typed deferred status
`scheduler service not yet online` and a non-zero CLI exit. The scheduler guest
has no served RPC service and is frozen out of the workspace, as is the
supervisor guest that would own health-driven restart and reschedule policy.
There are also no direct-ops verbs for starting or stopping a single replica
outside named desired state.

### References

1. `README.md` and `DESIGN-INTENT.md` record scheduler placement and supervision as deferred.
2. `guests/control-plane/src/lib.rs` maps scheduler delegation to `SchedulerResponse::Deferred` with the `scheduler service not yet online` reason.
3. `guests/scheduler/src/lib.rs` contains a state model but only a booting entrypoint; it serves no control RPC.
4. `guests/supervisor/src/lib.rs` models restart policy and recovery intents but is not a workspace member and has no control loop.
5. `openspec/changes/archive/2026-10-31-superseded-implement-system-guests/tasks.md` records the scheduler RPC service as a separate follow-up.
6. `openspec/changes/archive/2026-09-10-implement-control-plane/design.md` defers direct-ops verbs until reconciliation works.
7. `crates/cli/src/commands.rs` renders a deferred delegation as a failed command.

## 3. Channel replication for single-host durability

Spec: channel-replication

The parked change adds replica rings on the same host, write-master routing,
applied-watermark read-slave reads, host-arbitrated master promotion, and
promotion backpressure. It is unstarted (35 unchecked tasks). Cross-host
replication and host-loss durability, quorum/acknowledged-write durability,
erasure coding, and automatic placement policy remain deferred.
Snapshot/migration is listed there too but is a rejected design alternative and
should not be pursued without revisiting `DESIGN-INTENT.md`.

### References

1. `openspec/changes/channel-replication/PARKED.md` records that no task has started and the change is outside the release gate.
2. `openspec/changes/channel-replication/proposal.md` describes the single-host re-scope and its explicitly deferred cross-host, quorum, erasure-coding, placement, and snapshot items.
3. `openspec/changes/channel-replication/tasks.md` is the full unchecked task list.
4. `DESIGN-INTENT.md` rejects consensus/Raft early and rejects guest snapshotting/migration.

## 4. Consumer write isolation for shared-memory channels

Spec: hardened-consumer-shared-memory

A consumer with a writable mapping can write anywhere in the region, including
ring coordination words it does not own. The parked change owns that boundary:
read-only consumer mappings, hostcall-mediated slot writes, a runtime
`SlotManager` with per-slot ownership and process-death GC, and a versioned
`ChannelHeaderLayout`. Its own deferrals are generalising `SharedTable<T>`, a
writer-slot hostcall path, and heartbeat-based stale-slot detection.

### References

1. `README.md`, `DESIGN-INTENT.md`, and `docs/known-unknowns.md` record consumer-write trust and assign it to `hardened-consumer-shared-memory`.
2. `openspec/changes/hardened-consumer-shared-memory/proposal.md` describes the read-only mapping, slot hostcalls, and `SlotManager`.
3. `openspec/changes/hardened-consumer-shared-memory/tasks.md` is the full unchecked task list.
4. `openspec/changes/hardened-consumer-shared-memory/PARKED.md` records that its delta specs still need a semantic rebase before implementation starts.

## 5. Storage retention, truncation, blob deletion, and compaction

Spec: NONE

Durable bytes accumulate: there is no log truncation, blob deletion,
compaction, or tenant-facing retention policy. Quotas cap a tenant's resident
bytes but nothing reclaims them. Retention needs a policy surface plus
storage-side truncation/GC; the volume primitive deliberately has no atomic
replace/rename verb yet, which retention would add additively.

### References

1. `README.md` and `DESIGN-INTENT.md` defer storage retention and compaction.
2. `openspec/changes/archive/2026-10-13-implement-durable-storage/design.md` records that there is no delete, truncate, or compaction on the storage surface and that retention is the next change.
3. `guests/store/src/store.rs` and `guests/store/src/format.rs` implement framing, recovery, and per-tenant volume naming, not reclamation policy.
4. `openspec/specs/selium-runtime/spec.md` records that durable volume bytes are released only when a volume is removed.

## 6. Bulk zero-copy storage path

Spec: NONE

Every write currently travels ring → store guest → volume hostcall → disk, and
reads are chunked with a cap. The two documented follow-ups are slice-source
appends (the volume API accepts a region/offset/length and the store passes
payload frames by reference) and file-backed mapped reads (a durable slice
mapped into the reader's memory, which needs engine/shared-region support).

### References

1. `README.md` records zero-copy payloads and file-backed mapped reads as the two documented storage follow-ups.
2. `openspec/changes/archive/2026-10-13-implement-durable-storage/design.md` describes both follow-ups and why the seam is deliberately open.
3. `openspec/specs/selium-store/spec.md` already resolves a blob or manifest to a durable slice; the remaining work is to hand that slice across without copying.
4. `openspec/specs/selium-abi/spec.md` defines durable slices for `ProcessStart`, which is the existing precedent for slice-based reads.

## 7. Host/guest ABI compatibility window

Spec: NONE

Host and guest packages are released in lockstep under one tag. A guest whose
`__selium_abi_version` does not match is rejected before request dispatch, and
there is no mixed-version compatibility window. Supporting older or newer
guests would need an explicit compatibility policy and decode paths; today the
alpha policy is deliberately "same release only".

### References

1. `docs/known-unknowns.md` records that ABI drift is lockstep, not a compatibility window.
2. `docs/release-process.md` and `docs/release-targets.md` state that host and guest packages are released together and mixed versions fail loudly.
3. `README.md` records the fixed magic/version preamble and `SELIUM_ABI_VERSION` lockstep.
4. `crates/runtime/src/wasm.rs` performs the ABI declaration check before execution.

## 8. Full platform artifact set

Spec: harden-platform-foundations

Release artifacts are component-only: the runtime plus the golden-path WASM
fixture used by the isolated smoke. `sel`, the matching system-guest WASM
modules, and the code-defined bootstrap configuration are not bundled. The
hardening change closed its packaging task by labelling component-only
artifacts explicitly; a turnkey platform artifact set remains deferred until
publication.

### References

1. `docs/release-targets.md` states that `sel`, the system-guest WASM modules, and bootstrap configuration are not bundled.
2. `docs/release-process.md` describes the component-only artifacts and the future platform artifact set.
3. `openspec/changes/harden-platform-foundations/tasks.md` records task 12.3 as closed by component-only labelling and task 12.5 as the remaining downstream proof.

## 9. Publish patched dependencies and enable crates.io

Spec: harden-platform-foundations

Tasks 12.1 and 12.6 remain open. The workspace still patches `wasmtiny`,
`wasmtiny-aotc`, a `web-time` fork, and the `getrandom`/`ring` wasm patches,
none of which resolve from crates.io. A packaged `cargo publish` cannot succeed
until the forks are published under Selium-owned packages or released upstream;
enabling the lane also needs registry credentials and a maintainer decision.
`publish.yml` keeps the crates.io lane at `if: false`.

### References

1. `docs/release-process.md` records the exact enablement steps and the repository-only patches.
2. `openspec/changes/harden-platform-foundations/tasks.md` tasks 12.1 and 12.6 describe the block and the disabled lane.
3. `.github/workflows/publish.yml` keeps the crates.io lane disabled.
4. `openspec/traceability-waivers.md` records that the real registry failure path cannot run until tasks 12.1/12.5 are satisfied.

## 10. Isolated downstream consumer against published packages

Spec: harden-platform-foundations

Task 12.5 is blocked on 12.1. An isolated consumer must build a no-WASI guest
and instantiate it against the matching published host, proving ABI
negotiation, golden-path logging, and mixed-version refusal without repository
patches. In-tree tests already cover negotiation and refusal; the missing
evidence is the downstream packaged path.

### References

1. `openspec/changes/harden-platform-foundations/tasks.md` task 12.5 records the block and the existing in-tree coverage.
2. `docs/release-process.md` describes the lockstep downstream contract.
3. `docs/release-targets.md` records that the packaged smoke proves bootstrap, not a full downstream consumer build.

## 11. Cross-platform wait-word conformance

Spec: repatriate-wasmtiny-features

CI and the default gate run on Linux. Darwin's permanently Stage-1 wait words,
Windows/FreeBSD wait-word builds, and the pthread-backed std behaviour macOS
exposes are not asserted by the gate. The wasmtiny repatriation change's
delivery note records that Linux is green but Windows and FreeBSD have no CI
runners in that repository, so their conformance remains unverified even
though the task checkbox is marked complete.

### References

1. `docs/known-unknowns.md` records Linux-only platform coverage and the Darwin Stage-1 fallback.
2. `openspec/changes/repatriate-wasmtiny-features/tasks.md` records the cross-platform conformance gap under "Still open".
3. `docs/verification-gate.md` records that the container gate is Linux and `--native` covers only a host subset.

## 12. Close the wasmtiny repatriation change's full-gate task

Spec: repatriate-wasmtiny-features

Task 9.4 (full release gate, ignored spine pack, and `mt-demo`) remains
unchecked. Its recorded blocker was a pre-existing repo-wide ignored-pack
liveness failure affecting `identity_spine`, `quic_spine`, and `multithreaded`;
later gate records say the full Linux pack is green. Re-run the full gate
against the current pin, record the result, and close or re-scope the task.

### References

1. `openspec/changes/repatriate-wasmtiny-features/tasks.md` task 9.4 and its delivery note record the blocker.
2. `docs/verification-gate.md` records later full-gate and ignored-pack passes, including the real HTTPS and CLI spines.
3. `docs/known-unknowns.md` records the residual datagram-burst limit that the ignored pack exercises.

## 13. Full spine coverage on every advertised release target

Spec: NONE

The release matrix builds and smokes each advertised target by starting the
runtime and bootstrapping the golden-path guest from an isolated package. That
proves startup and guest bootstrap, not the full spine set. Targets outside the
advertised matrix, and running the real discovery/network/HTTPS/CLI spines on
each non-Linux target, remain uncovered.

### References

1. `docs/known-unknowns.md` records that the per-target smoke proves startup and guest bootstrap, not the whole platform.
2. `docs/release-targets.md` lists the advertised matrix and the component-only smoke.
3. `docs/verification-gate.md` records that the full spine set runs on the Linux gate.

## 14. Hostile network conditions and datagram-burst resilience

Spec: NONE

QUIC/TLS spines run over loopback with no packet loss, reordering, or bandwidth
limit; congestion-control behaviour and retry storms under a hostile network
are unknown. The kernel poller now stops draining the OS socket when the
rewrite ring is full and paces a 1 ms retry, but a burst that exceeds both the
kernel receive buffer and the 1 MiB ring can still drop datagrams. Sustained
adversarial datagram load is not covered; the bound is "the handshake
completes", not "no packet is ever dropped".

### References

1. `docs/known-unknowns.md` records benign network conditions and the residual sequential-load/datagram-burst risk.
2. `docs/verification-gate.md` records the poller diagnosis and the reviewed handshake/relay bounds.
3. `crates/runtime/src/network.rs` implements the full-ring deferral and 1 ms pacing.

## 15. Machine-level crash consistency

Spec: NONE

Crash tests inject faults at named boundaries: they tear the framed log or
manifest at byte offsets, corrupt checksums, and interrupt the store between
blob append and manifest publish or around injected append/sync failures.
Identity and control-plane failed-commit cases still use local commit helpers
rather than interrupting the real store append/sync path and restarting the
component. The gate does not power-cut a machine, fail a real `fsync`, kill a
guest mid-write from outside, or corrupt the storage medium. The required hook
is a fault at the actual `DurableLog::append`/`StoreRequest::Sync` boundary,
followed by a fresh component projection over the same volumes and an exact
acknowledged-prefix assertion.

### References

1. `docs/known-unknowns.md` records the crash-consistency gap and the required durable-agent hook.
2. `openspec/changes/harden-platform-foundations/tasks.md` task 10.4 records the fault-injection work that landed at named boundaries.
3. `guests/store/src/store.rs` and `guests/store/src/format.rs` own the store's recovery and sync path.
4. `crates/runtime/tests/identity_durability.rs` and related component tests use local commit helpers for the remaining failed-commit cases.

## 16. Sustained load and merge-gate soak/crash evidence

Spec: NONE

The soak lane exercises repeated spawns, timers, and registrations at a rate a
CI runner can sustain. Sustained multi-tenant load, adversarial scheduling, and
hour-scale runs are not covered, so slow leaks beyond the soak window are
unknown. The soak and crash lanes run nightly, not per merge: a regression that
only appears in the long lanes can be merged before it is reported.

### References

1. `docs/known-unknowns.md` records bounded load and the nightly-only soak/crash lanes.
2. `docs/verification-gate.md` records that soak and crash consistency are not merge requirements.
3. `scripts/gate.sh` exposes `--soak` and `--soak-only` for the long lanes.

## 17. Continuous fuzzing beyond the bounded smoke lane

Spec: NONE

The merge gate replays a checked-in seed corpus through short fuzz-smoke
targets; the nightly lane extends each target's budget and caches the working
corpus. Neither is continuous fuzzing: coverage beyond each budget, dictionary
quality, and long-horizon discovery remain unknown. Engine-surface fuzzing now
lives in wasmtiny; Selium's lane covers only Selium-owned parsers and codecs.

### References

1. `docs/known-unknowns.md` records the fuzz-smoke seed-corpus limit and that continuous fuzzing is not a merge gate.
2. `docs/verification-gate.md` lists the fuzz-smoke and nightly lanes and their pins.
3. `docs/fuzzing-playbook.md` documents the nightly workflow, corpus caching, and reproduction steps.
4. `openspec/changes/repatriate-wasmtiny-features/proposal.md` records that engine fuzzing moved to wasmtiny.

## 18. Prove traceability assertions and retire stale waivers

Spec: NONE

`scripts/check-traceability.sh` proves that a scenario names an adjacent test
or a reviewed waiver, not that the test genuinely asserts the scenario.
Annotations can rot when a test changes; `--report` shows drift, not intent.
Many reviewed waivers also capture real coverage gaps, for example QUIC
TLS-failure and missing-certificate boots, mixed capable/incapable shared-page
attachers, cross-reader page protection, third-party log subscribers, and
several discovery/control-plane branches. Close these with tests where the
harness can now support them and remove the waiver.

### References

1. `docs/known-unknowns.md` records that traceability is claimed, not proven.
2. `docs/verification-gate.md` describes the annotation and waiver rules.
3. `openspec/traceability-waivers.md` is the reviewed waiver table with the individual gaps.
4. `scripts/check-traceability.sh` implements the classifier, `--self-test`, and `--report`.

## 19. HTTP external-domain, apex, and raw-path routing

Spec: NONE

The HTTP connector resolves Host → tenant via the synthetic tenant label and
then path → route within that tenant; provisioned external-domain and apex
routing are explicitly not part of current connector behaviour. The apex-path
scenario remains a reviewed waiver because no test sends an apex host with a
request path. `DESIGN-INTENT.md` records HTTP domain/apex/raw-path scenarios as
remaining reviewed waivers.

### References

1. `openspec/specs/http-connector/spec.md` states that provisioned external-domain and apex routing are not part of current behaviour.
2. `openspec/traceability-waivers.md` waives `addressing/apex-root-service-alias/apex-paths-route-to-the-root-service` because only bare-domain root routing is asserted.
3. `DESIGN-INTENT.md` names the HTTP domain/apex/raw-path scenarios as remaining waivers.
4. `guests/connector-http/src/lib.rs` loads the advisory domain table and resolves Host → tenant → path.

## 20. Watch-driven boot convergence without discovery reachability

Spec: NONE

`Context::resolve_ready` and protocol-handler resolution converge on route-watch
events, but the initial authoritative `lookup` and the re-resolve after each
appearance still ride the discovery RPC path. A permanently stalled discovery
connection surfaces as a typed lookup error or the readiness bound, not as a
converged route; there is no host-side readiness sequencer behind it. Add a
convergence path, or a host sequencer, that does not depend on a live discovery
RPC call.

### References

1. `docs/known-unknowns.md` records that boot convergence still depends on discovery reachability.
2. `crates/guest/src/context.rs` implements `resolve_ready` and the route-watch convergence path.
3. `crates/runtime/tests/route_watch_convergence.rs` and `route_ready_convergence.rs` exercise replacement and late-appearance convergence.

## 21. Cross-writer ring window arithmetic and slow-writer behaviour

Spec: NONE

A blocking writer's slot bounds how far other writers may run ahead of its last
committed frame; a permanently idle writer caps the ring window at one capacity
past its position. Writers no longer pin themselves, and the large-frame and
late-join cases are covered, but the cross-writer window arithmetic is not
fuzzed and is only covered by hand-written slot tests and the spine/soak lanes.
Whether the window should be reader-relative remains an open ring-protocol
design question.

### References

1. `docs/known-unknowns.md` records the slow-blocking-writer design and the open reader-relative question.
2. `crates/shm/src/layout.rs` owns the ring window and slot arithmetic.
3. `DESIGN-INTENT.md` records the ring single-writer-domain rule.

## 22. Accounting ledger retention and compaction

Spec: NONE

The accountant appends per-minute billing windows to a durable ledger. Growth
is bounded only by operator-set retention and per-minute rollups; compaction is
a later task, and the retention/compaction cadence is operator policy that is
not yet specified.

### References

1. `openspec/changes/archive/2026-09-16-implement-accounting-guest/design.md` records ledger growth, operator-set retention, and compaction as a later task.
2. `openspec/specs/selium-accountant/spec.md` specifies per-minute windows and the durable ledger.
3. `guests/accountant/src/lib.rs` appends billing windows to the ledger.

## 23. Bandwidth metering for UDP and QUIC

Spec: NONE

Bandwidth is instrumented on the TCP send/recv paths only. UDP and QUIC
transports are documented follow-ups in the accounting spec, so per-tenant
bandwidth accounting and enforcement do not yet cover the edge connectors that
use them.

### References

1. `openspec/specs/selium-accountant/spec.md` records that bandwidth is instrumented on TCP paths and that UDP and QUIC are follow-ups.
2. `crates/runtime/src/metering.rs` and `crates/runtime/src/network.rs` contain the current bandwidth projection and TCP instrumentation.
3. `openspec/changes/archive/2026-09-25-process-metering/design.md` records the same transport coverage boundary.

## 24. Operator-authored rate bands, pricing, and DNS rate policy

Spec: NONE

Bandwidth rate bands and pricing are operator-authored policy; their authoring
surface (cloud management tooling) and the connectors' consumption of those
bands are deferred. The accountant does not author them. DNS connector rate
policy is likewise deferred to a later hardening change, and HTTP has request
size limits but no per-tenant request-rate policy. QUIC has a per-tenant
stream-admission token bucket, but not a bandwidth rate band.

### References

1. `openspec/specs/selium-accountant/spec.md` records that bandwidth rate bands and pricing are operator-authored policy with a deferred authoring surface.
2. `openspec/changes/archive/2026-08-28-dns-connector/design.md` defers DNS rate policy to a later hardening change.
3. `guests/connector-quic/src/rate.rs` implements stream-admission limiting, not bandwidth rate bands.
4. `openspec/changes/archive/2026-09-16-implement-accounting-guest/design.md` lists overage pricing and invoice representation as downstream, deferred work.

## 25. Module-compilation system guest

Spec: NONE

Module uploads are stored as bytes in the durable blob store. A future
module-compilation guest would validate an uploaded module and compile it to a
`.aot` artifact; blob manifest keying was chosen to remain compatible with that
guest. Today multithreaded guests are AOT-compiled by the runtime at load, and
single-worker guests use the interpreter path.

### References

1. `openspec/changes/archive/2026-09-21-single-instance-service-guests/proposal.md` and `design.md` defer a module-compilation guest and record the manifest-keying compatibility decision.
2. `crates/runtime/src/multithreaded.rs` AOT-compiles a multithreaded module at load.
3. `crates/runtime/src/bootstrap.rs` selects the interpreted reactor or the AOT worker pool per descriptor.

## 26. Per-tenant metering of control-plane writes

Spec: NONE

The control plane keeps one platform-scoped `DurableLog`; each desired-state
record is tagged with its tenant on append and replay rebuilds a tenant-keyed
projection. The log writes are platform-attributed, so per-tenant write
metering is deferred and a tenant's control-plane writes do not currently count
against its metered usage.

### References

1. `openspec/changes/archive/2026-09-21-single-instance-service-guests/design.md` records the single platform log and deferred per-tenant write metering.
2. `guests/control-plane/src/lib.rs` owns the platform log and desired-state projection.
3. `openspec/specs/selium-accountant/spec.md` defines the per-tenant metering buckets that the deferred work would feed.

## 27. External root identity over TLS

Spec: NONE

There is no external `Namespace::Root` identity, platform root CA, or anchor
entry for an operator CLI to authenticate as root over TLS. The current bridge
and control plane identify tenant clients; root-over-TLS is deferred to
clustering and inter-runtime coordination.

### References

1. `openspec/changes/archive/2026-09-21-single-instance-service-guests/design.md` defers an external root identity, platform CA, and anchor entry to clustering.
2. `openspec/specs/capability-enforcement/spec.md` defines the internal `Namespace::Root` selector that the external identity would use.
3. `README.md` records that the bridge and control plane currently serve tenant clients through mTLS onboarding.

## 28. HSM/KMS-backed keyring

Spec: NONE

Tenant CA keys live behind a pluggable `CaStore`; the host persists a
file-backed store under the state root, and the in-process store is the
test/default backing. Hardware-backed key storage (HSM/KMS/TPM) is deferred
behind the same signing hostcall surface; no private-key read path exists.

### References

1. `crates/runtime/src/keyring.rs` documents the pluggable `CaStore` and the day-1 in-process default.
2. `openspec/changes/archive/2026-09-14-implement-identity-guest/design.md` records HSM/KMS keyring binding as deferred.
3. `openspec/changes/archive/2026-09-14-implement-identity-guest/proposal.md` describes the host-held signing oracle with an offline/HSM root.

## 29. Client-identity pass-through on bridge handoff

Spec: NONE

A bridge handoff's metadata is empty because a guest-spawned child
(`Process::start`) carries integer arguments only. The resolved client identity
therefore cannot yet be forwarded to the spawned bridge-channel; serving guests
authorise through runtime capability enforcement instead. Identity
pass-through lands with pointer-argument spawn support.

### References

1. `guests/bridge-channel/src/lib.rs` documents the empty handoff metadata and the integer-argument spawn limitation.
2. `openspec/changes/archive/2026-09-04-rebuild-guest-bridge/design.md` records the interim identity source and the deferred identity pass-through.
3. `crates/abi/src/hostcall.rs` defines the current `ProcessStart` argument shape.

## 30. Guest log span-stack capture

Spec: NONE

Structured guest log records carry an empty `spans` vector. `forward_event`
has a `TODO` to walk the span stack via `event.parent()`, so log records do not
yet include their tracing span context.

### References

1. `crates/guest/src/log.rs` contains `let spans = Vec::new(); // TODO: walk span stack via event.parent()`.
2. `openspec/specs/guest-log-transport/spec.md` describes structured log records and their span fields.
3. `crates/service/src/log.rs` defines `LogSpan` and `LogRecord`.

## 31. Reconcile stale specs and comments with implemented behaviour

Spec: NONE

Several sources still describe superseded states. The discovery integration
test header says cross-guest RPC wake is not implemented and Tier-2 is
deferred, although the README says Tier-2 resolution works. The `selium-guest`
spec keeps a prototype-local composition scenario that says the host-backed
inter-guest fabric is future work. `docs/known-unknowns.md` also records spec
drift in discovery bootstrap/registration and control-plane delegation shapes,
and several traceability waivers describe surfaces that were never implemented
(for example reader/writer upgrade and downgrade). Reconcile or delete these so
docs describe what runs.

### References

1. `crates/runtime/tests/discovery.rs` has a stale header saying Tier-2 register/lookup is deferred.
2. `openspec/specs/selium-guest/spec.md` keeps the prototype-local composition scenario.
3. `docs/known-unknowns.md` records the remaining spec-drift waivers.
4. `openspec/traceability-waivers.md` contains the affected discovery, control-plane, and reader/writer rows.

## 32. Miri coverage for the shared-memory crate

Spec: NONE

Miri covers `selium-memory` (pointer backend, alignment, atomics), but
`selium-shm`'s unit suite is not run under Miri because its stress/atomic
scenarios exceed a bounded 40-minute attempt. The native suite and the
Miri-friendly memory layer underneath it are the current evidence. Either
extract Miri-sized shm cases or add a bounded Miri lane.

### References

1. `docs/verification-gate.md` records that `selium-shm` is not run under Miri and why.
2. `crates/shm` contains the stress and atomic scenarios that exceed the bound.
3. `crates/memory` is the Miri-covered substrate underneath it.

## 33. Direct-ops control verbs

Spec: NONE

The day-1 control surface covers resolve, upload, deploy/scale/stop as
desired-state writes, and status reads. Bare direct-ops (start or stop a single
replica outside named desired state) is deferred until reconciliation works.

### References

1. `openspec/changes/archive/2026-09-10-implement-control-plane/design.md` section 8 and the open questions defer direct-ops verbs.
2. `openspec/specs/control-plane/spec.md` defines the desired-state control surface.
3. `crates/cli/src/commands.rs` implements the current deploy/scale/stop/status verbs.

## 34. Machine-readable `sel` output

Spec: NONE

`sel` currently prints human-readable text; scripts parsing it are brittle. A
`--json` flag was identified as a cheap follow-up and deliberately deferred
rather than half-designed.

### References

1. `openspec/changes/archive/2026-09-11-implement-sel-cli/design.md` records the text-output trade-off and the deferred `--json` flag.
2. `crates/cli/src/commands.rs` owns the render seam that a JSON mode would extend.
3. `openspec/specs/selium-cli/spec.md` defines the typed outcome mapping that JSON output would carry.

## 35. Multi-stream guest logging

Spec: NONE

Guest logging is initialised once per process through a global `OnceLock`.
Guests that need multiple log streams (for example per-tenant logs) must create
and manage additional channels manually. Multi-stream logging is deferred.

### References

1. `openspec/changes/archive/2026-06-10-guest-log-transport/design.md` records the single global log channel and deferred multi-stream logging.
2. `crates/guest/src/log.rs` uses a process-wide `LOGGING_STATE: OnceLock<LoggingState>`.
3. `openspec/specs/guest-log-transport/spec.md` defines the current single-log-channel contract.

## 36. Runtime schema negotiation for FlatBuffers codecs

Spec: NONE

The FlatBuffers codec generation verifies wire-type compatibility at build
time, but endpoints do not negotiate schema versions at runtime. Runtime schema
negotiation was recorded as future work; it would let two independently built
services detect incompatible schemas before exchanging payloads.

### References

1. `openspec/changes/archive/2026-06-09-flatbuffers-guest-codec/design.md` records runtime schema negotiation as future work.
2. `crates/service` holds the generated FlatBuffers bindings and `FlatMsg` helpers.
3. `crates/guest/macros/src/lib.rs` generates the compile-time schema glue.

## 37. Structured runtime resource manifest per process

Spec: NONE

The runtime and guests publish individual resource URIs and process nodes, but
not a single structured manifest listing every region by kind for a process.
Individual URIs are sufficient for lookup; a manifest was recorded as a
nice-to-have for UI inspection and deferred. The archived design used the older
`sel://process/<id>` form; current process nodes are
`sel://<tenant>/proc/<id>`.

### References

1. `openspec/changes/archive/2026-06-10-guest-log-transport/design.md` defers a structured resource manifest to a follow-up.
2. `openspec/specs/selium-runtime/spec.md` defines owner-published process nodes and resource identities.
3. `guests/discovery` owns the registration and resolution surface a manifest would extend.

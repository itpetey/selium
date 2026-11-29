# Spec Delta

## ADDED Requirements

### Requirement: System Guests Execute On The Worker Pool

Every system guest shipped by the platform SHALL be built multithreaded with the atomics target and SHALL export the worker entry, so the runtime executes it on a dedicated worker pool at spawn. The runtime SHALL NOT inline-execute a system guest's reactor on a wake-delivering host thread.

#### Scenario: System guest spawns on the worker pool

- **WHEN** the runtime bootstraps a system guest built multithreaded with atomics
- **THEN** the guest SHALL be executed by a dedicated worker pool and its reactor SHALL NOT be inline-executed on wake-delivering host threads

#### Scenario: Connector wake does not monopolise the poller thread

- **WHEN** a network event wakes a system connector guest that then performs a long reactor pass
- **THEN** the kernel poller thread SHALL NOT be occupied executing that pass, and other guests' network wakes SHALL continue to be delivered while it runs

### Requirement: Cooperative Reactor Is The Compatibility Path

The cooperative single-worker reactor SHALL remain the supported execution path for guests that do not export the worker entry.

#### Scenario: Guest without the worker entry stays cooperative

- **WHEN** a guest module that does not export the worker entry is spawned
- **THEN** the runtime SHALL execute it on the cooperative single-worker reactor, unchanged

### Requirement: Worker Count Reflects Schedulable Capacity

A guest worker pool's default size SHALL derive from the environment's schedulable CPU allowance (honouring container CPU quotas), not the raw host core count, and SHALL NOT exceed it unless explicitly overridden.

#### Scenario: Pool size honours a CPU quota

- **WHEN** a guest spawns in an environment whose schedulable CPU allowance is smaller than the host's core count
- **THEN** the default worker count SHALL NOT exceed that allowance

### Requirement: Starved Stops Are Not Wedges

A worker that is merely slow to be scheduled after the stop signal, and joins within an extended budget, SHALL be recorded as a clean stop. A `Wedged` verdict SHALL require that a worker failed to observe the stop signal for the full budget, not that it was descheduled under load.

#### Scenario: Starved but joined pool reports a clean stop

- **WHEN** the pool's workers are descheduled under load and join after the nominal stop budget but before the extended budget
- **THEN** the stop SHALL be recorded as clean and no wedged activity event SHALL be recorded

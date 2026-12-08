# Spec Delta

## ADDED Requirements

### Requirement: Cooperative Reactor Is The Compatibility Path

The cooperative single-worker reactor SHALL remain the supported execution path for guests that do not export the worker entry.

#### Scenario: Guest without the worker entry stays cooperative

- **WHEN** a guest module that does not export the worker entry is spawned
- **THEN** the runtime SHALL execute it on the cooperative single-worker reactor, unchanged

### Requirement: Starved Stops Are Not Wedges

A worker that is merely slow to be scheduled after the stop signal, and joins within an extended budget, SHALL be recorded as a clean stop. A `Wedged` verdict SHALL require that a worker failed to observe the stop signal for the full budget, not that it was descheduled under load.

#### Scenario: Starved but joined pool reports a clean stop

- **WHEN** the pool's workers are descheduled under load and join after the nominal stop budget but before the extended budget
- **THEN** the stop SHALL be recorded as clean and no wedged activity event SHALL be recorded

## MODIFIED Requirements

### Requirement: Dedicated OS Worker Threads
A multithreaded guest SHALL be executed by a pool of dedicated OS worker threads, each entering the guest's instance over its shared linear memory. The pool size SHALL be bounded by the host's configuration and SHALL NOT exceed the available CPU cores unless explicitly overridden. The default SHALL derive from the environment's schedulable CPU allowance (honouring a container CPU quota, not only the raw core count), SHALL NOT exceed it, and SHALL keep at least one worker.

#### Scenario: Worker pool is provisioned at spawn

- **WHEN** a guest configured for multithreaded execution is spawned
- **THEN** the runtime SHALL start the configured number of dedicated worker threads, each bound to the guest instance

#### Scenario: Pool size respects the core bound

- **WHEN** the host does not explicitly override the pool size
- **THEN** a multithreaded guest's worker count SHALL default to the environment's schedulable CPU allowance and SHALL NOT exceed it

#### Scenario: Pool size honours a CPU quota

- **WHEN** a guest spawns in an environment whose schedulable CPU allowance is smaller than the host's core count
- **THEN** the default worker count SHALL NOT exceed that allowance

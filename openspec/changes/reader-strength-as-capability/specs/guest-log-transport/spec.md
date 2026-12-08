# Spec Delta

## MODIFIED Requirements

### Requirement: Guest log channel creation

`selium-guest` SHALL provide a `log` module that creates a
shared-memory channel for transporting structured log records. The
channel SHALL be created without a declared backpressure strategy (the
strategy lever no longer exists): log publication is non-blocking by
default because no reader holds a slot until one upgrades, and the
platform grants no `BlockingRead` on another guest's log channel
except by explicit grant.

#### Scenario: Log channel is created with Drop backpressure

- **WHEN** a guest calls `selium_guest::log::init()`
- **THEN** the channel is created without a backpressure lever (the
  strategy lever no longer exists) and its writer drops on a full ring
  while no upgraded reader holds it — log consumers never block the
  publishing guest by default

#### Scenario: Log channel capacity is configurable

- **WHEN** a guest calls `selium_guest::log::init_with_capacity(1024 * 1024)`
- **THEN** the log channel is created with 1MB capacity

### Requirement: Kernel log channel subscription

During `log::init()`, the guest SHALL send the log channel's shared
region id to the kernel via `HostcallRequest::GuestLogRegister`, and
the runtime SHALL validate that the region belongs to the calling
process. The host SHALL attach an upgraded reader, and a continuous
host-side drainer SHALL drain the channel into the kernel's durable
observation mirror. Teardown SHALL final-drain before releasing the
region mapping.

#### Scenario: Kernel receives log channel registration

- **WHEN** a guest calls `log::init()`
- **THEN** the host attaches an upgraded reader and the drainer begins
  feeding the observation mirror

#### Scenario: Drainer-fed mirror retains every admitted record

- **WHEN** a guest publishes log records faster than any test helper
  polls
- **THEN** the drainer's continuous read feeds the mirror and every
  record the ring accepted remains observable through it

#### Scenario: Post-exit final drain completes before release

- **WHEN** a guest exits after publishing log records
- **THEN** the teardown's final drain appends the remaining records to
  the mirror before the region mapping is released

#### Scenario: Host-side consumer reads logs from kernel

- **WHEN** a host-side caller reads a process's log records through
  the kernel
- **THEN** the records the drainer fed to the observation mirror are
  returned, including records the live ring has already overwritten
  and records from processes that have exited

## ADDED Requirements

### Requirement: Log Consumption Rides Discovery And Attach

The legacy `GuestLogWrite`/`GuestLogRead` hostcall path (the host-stored
log vector and its drain-merge) SHALL NOT exist. Third-party log
consumption — including the accountant's audit path — SHALL resolve the
log stream's discovery URI (`sel://process/<id>/logs` or a
registered custom URI) and consume via `Channel::attach`. A consumer
wanting backpressure SHALL hold a `BlockingRead` grant for the
resource; an ungranted consumer remains a weak reader that can never
block the publishing guest.

#### Scenario: The accountant audits via discovery and attach

- **WHEN** the accountant consumes a peer's log stream for audit
- **THEN** it resolves the discovery URI, attaches the channel and
  reads as a granted, upgraded reader — the legacy hostcalls are not
  involved

#### Scenario: The legacy log hostcalls are gone

- **WHEN** a guest build references `GuestLogWrite` or `GuestLogRead`
- **THEN** the hostcall surface no longer encodes them, and the
  kernel stores no host-side log vector

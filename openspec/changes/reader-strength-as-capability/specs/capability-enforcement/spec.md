# Spec Delta

## ADDED Requirements

### Requirement: Blocking Read Is A Gated Privilege

Upgrading a reader on a shared region SHALL require the `BlockingRead`
capability, scoped by a resource selector (resource class plus a
region identity, URI prefix, or namespace). An upgrade without a
matching grant SHALL fail with a typed authorisation error and install
no slot. `BlockingRead` SHALL NOT be conferable by delegation. The
host's own observation readers are the capability authority, not a
subject.

#### Scenario: Ungranted upgrade is refused

- **WHEN** a guest upgrades a reader on a region without a matching
  `BlockingRead` grant
- **THEN** the upgrade fails with a typed authorisation error and no
  reader slot is installed, leaving the guest a weak reader

#### Scenario: Granted upgrade parks the producer

- **WHEN** a guest holding a scoped `BlockingRead` grant upgrades a
  reader on the selected region and the producer's writer fills the
  ring
- **THEN** the upgrade succeeds and the producer's writer parks
  instead of overwriting

#### Scenario: The grant is not conferable

- **WHEN** a guest holding `BlockingRead` attempts to delegate the
  capability to another guest through `DelegateGrants`
- **THEN** the delegation SHALL NOT confer the upgrade privilege

#### Scenario: Rendezvous peers receive the grant by handshake

- **WHEN** the resource handshake admits a peer to a data channel
- **THEN** the handshake carries `BlockingRead` for that resource and
  the peer's subscribe path upgrades on attach, so a data-channel
  writer never silently drops because its reader lacked strength

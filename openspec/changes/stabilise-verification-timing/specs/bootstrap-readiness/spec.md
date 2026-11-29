# Spec Delta

## Purpose

`bootstrap-readiness` defines how the host observes and exposes typed readiness milestones for system-guest services, so embedders and tests can await convergence as an event instead of a wall-clock bound. Readiness is observation only: boot order and dependency policy stay with the guests.

## ADDED Requirements

### Requirement: Typed Readiness Milestones Are Observed And Exposed

The runtime SHALL observe system-guest service readiness as typed milestones (for example a discovery listener bound, an identity CA issued, a connector listening) and SHALL record each milestone as an activity event naming the service and process. The milestones a service publishes SHALL be declared by its system-guest descriptor rather than hard-coded guest names.

#### Scenario: Discovery listener milestone is recorded

- **WHEN** the discovery guest binds its listener during bootstrap
- **THEN** the runtime SHALL record a typed readiness milestone naming the discovery service and its process

#### Scenario: Connector listening milestone is recorded

- **WHEN** a connector guest begins accepting on its configured listener
- **THEN** the runtime SHALL record a typed readiness milestone naming the connector service and its process

#### Scenario: Milestones come from descriptors

- **WHEN** a system-guest descriptor declares no readiness milestone for its service
- **THEN** bootstrap SHALL NOT synthesise one, and the service is simply unobserved until it declares one

### Requirement: Readiness Is Awaitable

An embedder or test SHALL be able to await a named readiness milestone deterministically. A milestone that has not fired SHALL surface as a typed not-ready result naming the missing service, never as silence or an unbounded wait.

#### Scenario: Await returns when the milestone fires

- **WHEN** a caller awaits a service's readiness milestone and the service becomes ready
- **THEN** the await SHALL return successfully with the milestone's event

#### Scenario: Missing milestone is named, not silent

- **WHEN** a caller awaits a readiness milestone within a bounded window and the service never becomes ready
- **THEN** the await SHALL fail with a typed not-ready result that names the service whose milestone never fired

### Requirement: Readiness Observation Carries No Policy

Readiness milestones SHALL NOT gate, reorder, or withhold guest starts. Boot order SHALL remain the configuration's declaration order; convergence on peers remains the guests' concern.

#### Scenario: A not-ready service does not block another start

- **WHEN** one system guest's readiness milestone has not fired while a later-declared guest is due to start
- **THEN** the runtime SHALL start the later guest without waiting for the earlier milestone

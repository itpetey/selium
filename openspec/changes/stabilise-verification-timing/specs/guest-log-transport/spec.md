# Spec Delta

## ADDED Requirements

### Requirement: Durable Host-Side Observation Of Log Records

The kernel SHALL mirror every accepted guest log record into a durable host-side observation buffer at publication time. The mirror SHALL be ordered per process, SHALL retain records after the log ring has overwritten them, and SHALL retain a process's records after the process exits, each within a bounded per-process retention. The lossy weak-drain channel semantics (no reader backpressure, overwrite-skip) SHALL remain unchanged for consumers of the live ring.

#### Scenario: Mirrored record survives ring overwrite

- **WHEN** a guest publishes log records faster than any reader drains, until the ring's oldest records are overwritten
- **THEN** every published record SHALL remain observable through the host-side mirror

#### Scenario: Mirrored records survive process exit

- **WHEN** a guest exits after publishing log records, and the exit path drains the log channel into the process-exited activity record
- **THEN** all of the guest's published records SHALL remain observable through the host-side mirror without racing the exit drain

#### Scenario: Mirror is bounded per process

- **WHEN** a guest publishes more records than the mirror's per-process retention bound
- **THEN** the mirror SHALL retain the most recent records within that bound and SHALL NOT grow without limit

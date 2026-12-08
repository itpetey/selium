# Spec Delta

## ADDED Requirements

### Requirement: Durable Host-Side Observation Of Log Records

The kernel SHALL mirror every guest log record the host admits (drains) from a log channel into a bounded per-process observation buffer. The mirror SHALL be ordered per process, retain records after the log ring has overwritten them, and retain a process's records after the process exits. The guarantee starts at host admission, not at publication. The live ring's weak-drain semantics (no reader backpressure, overwrite-skip) SHALL remain unchanged.

#### Scenario: Mirrored record survives ring overwrite

- **WHEN** a guest publishes log records faster than any reader drains, until the ring's oldest records are overwritten
- **THEN** every record the host admitted before the overwrite SHALL remain observable through the host-side mirror

#### Scenario: Admission caveat is honest

- **WHEN** a guest overwrites its ring before any host drain admits the overflowing records
- **THEN** those records are not retained by the mirror, and the platform records the residual window as a known limit rather than claiming publication-time losslessness

#### Scenario: Mirrored records survive process exit

- **WHEN** a guest exits after publishing log records, and the exit path drains the log channel into the process-exited activity record
- **THEN** all of the guest's published records SHALL remain observable through the host-side mirror without racing the exit drain

#### Scenario: Mirror is bounded per process

- **WHEN** a guest publishes more records than the mirror's per-process retention bound
- **THEN** the mirror SHALL retain the most recent records within that bound and SHALL NOT grow without limit

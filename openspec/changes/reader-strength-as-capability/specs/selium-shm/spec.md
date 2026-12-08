# Spec Delta

## MODIFIED Requirements

### Requirement: Reader/Writer Wait Semantics

`Reader`, `BlockingReader`, `Writer`, and `BlockingWriter` SHALL NOT
return an unwakeable `Poll::Pending` and SHALL NOT busy-spin. Unmet
read/write conditions SHALL register the task for a wake before
returning `Poll::Pending`: reads and weak drains register for a
generation-counter wake; a writer parking on a full ring (which happens
only while an upgraded reader holds a slot, per "Reader Strength Is
Upgraded, Not Declared") registers for the slowest upgraded reader
slot's advance.

#### Scenario: Pending implies registered

- **WHEN** any channel `poll_read` or `poll_write` returns `Poll::Pending`
- **THEN** the calling task is registered to be woken by a later
  generation bump, writer-count change, or upgraded-slot advance as
  appropriate to the condition

#### Scenario: Disconnect is observable

- **WHEN** the last writer on a channel disconnects
- **THEN** the generation counter is bumped so parked readers observe
  end-of-stream

#### Scenario: A parked writer is registered for slot advance

- **WHEN** a writer parks on a full ring because an upgraded reader
  holds it
- **THEN** the writer is registered to be woken by that reader's slot
  advance, and the wake is delivered through the same cross-domain
  wake path as every other channel wake

## ADDED Requirements

### Requirement: Reader Strength Is Upgraded, Not Declared

No channel creation path SHALL declare a backpressure strategy and no
ring-header value SHALL select writer behaviour. A writer's full-ring
behaviour SHALL be emergent from the ring's current readers:
drop-on-full while no upgraded reader holds a slot, park against the
slowest upgraded slot while one does. Reader strength SHALL transition
only through `upgrade` and `downgrade`; `Channel::blocking_reader`,
`Channel::blocking_writer` and `ChannelBackpressure` SHALL NOT exist.

#### Scenario: Unobserved writer keeps drop-on-full semantics

- **WHEN** a writer fills a ring that no upgraded reader holds
- **THEN** the writer overwrites the oldest frame without parking,
  exactly as the weak-drain channel did before this requirement

#### Scenario: An upgraded reader holds the writer

- **WHEN** a reader has upgraded on a ring and the writer fills it
- **THEN** the writer parks instead of overwriting and resumes when
  the upgraded reader's slot advances past the oldest frame

#### Scenario: Downgrade releases the anchor

- **WHEN** the only upgraded reader on a ring downgrades or detaches
- **THEN** the writer's next full-ring decision drops instead of
  parking

#### Scenario: Upgrade accepts pre-install history

- **WHEN** a reader upgrades at the ring's current write position
- **THEN** frames committed before that position are not protected:
  the upgrader accepts them as lost unless it drained before
  upgrading, and no writer decision after the install may overwrite
  a frame the installed slot protects

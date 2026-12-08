# Spec Delta

## MODIFIED Requirements

### Requirement: Wakeable Channel Writes (Park Backpressure)

A writer on a full ring SHALL park — and be woken when readers or
writers advance the minimum slot position — only while an upgraded
reader holds a slot on the ring. With no upgraded reader, a writer
SHALL keep drop-on-full semantics without parking. A writer's own
recorded slot position SHALL anchor *other* writers only: it SHALL NOT
constrain that writer's own reservation, and it SHALL advance to the
end of each committed frame so a writer cannot pin itself behind its
own last reservation.

#### Scenario: Parked writer resumes after reader advance

- **WHEN** a writer parks on a full ring held by an upgraded reader
  and that reader later advances its slot
- **THEN** the writer is woken and its reservation attempt proceeds

#### Scenario: A large frame does not pin its own writer

- **WHEN** a writer commits a frame larger than half the ring and a
  reader drains it
- **THEN** that writer's next reservation SHALL fit instead of parking
  on its own recorded slot

#### Scenario: An idle writer still anchors other writers

- **WHEN** a writer commits a frame and then stops writing
- **THEN** other writers SHALL still be bounded by that writer's
  position rather than running arbitrarily far ahead of it

#### Scenario: No upgraded reader means no park

- **WHEN** a writer fills a ring that no upgraded reader holds
- **THEN** it overwrites the oldest frame without registering a
  slot-advance wait

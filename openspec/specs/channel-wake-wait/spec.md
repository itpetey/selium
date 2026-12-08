## Purpose

TBD — channel wake/wait semantics for reactor-driven guests. Defines generation-counter-based parking and waking for channel reads and writes, timer completion via host-mediated wake, and the contract that atomic synchronisation primitives must not silently succeed as no-ops.

## Requirements

### Requirement: Wakeable Channel Reads

Channel readers SHALL register for generation-counter wakes when no data
is available, and SHALL be woken when a writer publishes a frame or the
last writer disconnects. A task awaiting channel data SHALL consume no
reactor CPU while parked.

#### Scenario: Reader parks and wakes on publish

- **WHEN** a task reads a channel with no ready frames and a writer later
  publishes one
- **THEN** the task is woken through the reactor and observes the frame
  without any polling interval elapsing

#### Scenario: Reader observes disconnect without spinning

- **WHEN** a task reads a channel whose last writer disconnects
- **THEN** the task is woken and observes end-of-stream without having
  polled in between

### Requirement: Wakeable Channel Writes (Park Backpressure)

Writers on Park channels SHALL park on a full ring and SHALL be woken when
blocking readers or blocking writers advance the minimum slot position.
Writers on Drop channels SHALL keep drop-on-full semantics without parking.
A blocking writer's own recorded slot position SHALL anchor *other* writers
only: it SHALL NOT constrain that writer's own reservation, and it SHALL
advance to the end of each committed frame so a writer cannot pin itself
behind its own last reservation.

#### Scenario: Parked writer resumes after reader advance

- **WHEN** a writer hits BufferFull on a Park channel and a blocking reader
  later advances its slot
- **THEN** the writer is woken and its reservation attempt proceeds

#### Scenario: A large frame does not pin its own writer

- **WHEN** a blocking writer commits a frame larger than half the ring and a
  reader drains it
- **THEN** that writer's next reservation SHALL fit instead of parking on its
  own recorded slot

#### Scenario: An idle writer still anchors other writers

- **WHEN** a blocking writer commits a frame and then stops writing
- **THEN** other writers SHALL still be bounded by that writer's position
  rather than running arbitrarily far ahead of it

### Requirement: Writer Attachment Wakes Channel Readers

Successful blocking-writer registration SHALL advance the channel's generation
and wake readers registered for generation changes. Failed registration SHALL
NOT publish a spurious attachment event.

#### Scenario: Reader wakes on attachment without data

- **WHEN** a reader is parked awaiting a point-to-point peer and a blocking
  writer successfully registers without writing a frame
- **THEN** the reader SHALL be woken and observe the writer's presence

#### Scenario: Writer registration fails

- **WHEN** writer-slot or writer-id allocation fails during registration
- **THEN** the writer count and generation SHALL NOT retain a partially
  published attachment

### Requirement: Timer Completion

A guest `Timer` SHALL complete at or after its deadline via a host-mediated
wake, without the guest polling the clock.

#### Scenario: Sleep completes

- **WHEN** a guest awaits a `Timer` with a 50 ms deadline
- **THEN** the task is woken no earlier than the deadline and observes
  `Instant::now() >= deadline`

### Requirement: No Spin Stubs

`MappingBackend::atomic_wait32` and `atomic_notify` SHALL perform real
synchronisation on every backend; no method in the wait/notify path MAY
return a success value without effect.

#### Scenario: No silent-success stubs

- **WHEN** code calls `atomic_wait32` on any backend
- **THEN** it either blocks/parks as documented or returns an explicit
  unsupported error — never a fake success

### Requirement: Cross-Process Wait Registration
A guest task parking on a host-writable shared ring SHALL register with the host via `WaitRegister { region_id, generation }`, naming the parked task when it can attribute the wait and task `0` otherwise. The runtime SHALL record the registration per guest and region and, on any advance of that region, wake every waiter registered on it: the generation is diagnostic, not a filter. Registrations SHALL be dropped when the region is freed or the process stops.

#### Scenario: Guest reader wakes on host-written data

- **WHEN** a guest task parks on an inbound network ring and the kernel proxy subsequently writes a frame and advances the generation
- **THEN** the runtime SHALL wake the parked task without any guest-side polling or timeout fallback

#### Scenario: Registration for unattached region

- **WHEN** a guest issues `WaitRegister` for a region it has not attached
- **THEN** the runtime SHALL fail the hostcall loudly

#### Scenario: A waiter the guest cannot attribute is still reached

- **WHEN** a task of a multithreaded guest registers a wait naming task `0`, and the region subsequently advances
- **THEN** the runtime SHALL deliver the wake to the guest by region alone, and the parked waiter SHALL resume

#### Scenario: Freed region drops its registrations

- **WHEN** a region on which guest tasks hold wait registrations is destroyed
- **THEN** the runtime SHALL drop those registrations, and a later reuse of the region id SHALL wake none of them

### Requirement: Event-Driven Proxy Threads
Kernel network proxy paths SHALL NOT use sleep-based polling. Inbound
socket readiness SHALL be delivered by an OS event port
(epoll/kqueue/IOCP via mio). Outbound ring draining SHALL block on the
host wait registry (`atomic_wait32` condvar path) with a bounded timeout
backstop, and the runtime SHALL notify registered regions on every
guest→host transition (hostcall create, hostcall poll, reactor stall).

#### Scenario: No spin loops
- **WHEN** a network connection is idle
- **THEN** its proxy threads SHALL be blocked in the OS poller or the
  condvar wait, consuming no polling CPU

#### Scenario: Stall kicks outbound drain
- **WHEN** a guest writes outbound frames and then stalls its reactor
- **THEN** the runtime SHALL notify the region's host waiters, and the
  outbound pump SHALL drain the ring to the socket without waiting for
  the backstop timeout

### Requirement: Cross-Thread Wake Delivery
A guest task parked on a host-writable ring or a host queue SHALL be woken to completion by the thread that observes the wake condition, with no other thread pumping wake delivery: a mailbox entry and a reactor re-poll for a cooperative guest, a wake-bitmap bucket (by task or by region) plus a shared-wake-word bump and notify for a multithreaded one. The carrier SHALL follow the execution mode probed at spawn. A wake racing an in-flight poll SHALL NOT be lost.

#### Scenario: Poller thread delivers an end-to-end wake

- **WHEN** the kernel network poller advances a ring generation for a region on which a guest task is registered
- **THEN** the polling thread SHALL deliver the wake through the guest's mailbox carrier (the ring for a cooperative guest, the wake bitmap for a multithreaded one) and notify the guest's shared wake word, and the task SHALL observe its data on the worker that claims it from the run queue — with no `drain`/pump call from embedder code

#### Scenario: Wake racing an in-flight poll is not lost

- **WHEN** a wake condition is observed on thread B while a worker is polling the task
- **THEN** the polling worker SHALL re-check pending wake state before parking, or thread B's notify SHALL take effect when the task next parks, so the wake SHALL NOT be lost

#### Scenario: No embedder cooperation required

- **WHEN** an embedder runs guests without calling any wake-delivery or pumping API
- **THEN** parked tasks SHALL still progress when kernel-side events (socket data, accepted connections, EOF generation bumps) occur

#### Scenario: Wake carrier follows the spawn-time execution mode

- **WHEN** a wake for a process whose module selected the worker pool is delivered while that process is absent from the loaded-guest table
- **THEN** the runtime SHALL deliver it through the wake bitmap and SHALL NOT write it to the cooperative mailbox ring

#### Scenario: Queue handoff without a tracked waiter wakes a pooled pool

- **WHEN** a kernel-side queue send finds no per-task waiter tracked for the queue and the receiving process is pooled
- **THEN** the runtime SHALL bump and notify the guest's shared wake word rather than polling its reactor

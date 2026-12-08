# Spec Delta

## MODIFIED Requirements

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

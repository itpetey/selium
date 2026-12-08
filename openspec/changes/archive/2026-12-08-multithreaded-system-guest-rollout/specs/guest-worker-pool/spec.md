# Spec Delta

## ADDED Requirements

### Requirement: System Guests Execute On The Worker Pool

Every system guest shipped by the platform SHALL be built multithreaded with the atomics target and SHALL export the worker entry, so the runtime executes it on a dedicated worker pool at spawn. The runtime SHALL NOT inline-execute a system guest's reactor on a wake-delivering host thread.

#### Scenario: System guest spawns on the worker pool

- **WHEN** the runtime bootstraps a system guest built multithreaded with atomics
- **THEN** the guest SHALL be executed by a dedicated worker pool and its reactor SHALL NOT be inline-executed on wake-delivering host threads

#### Scenario: Connector wake does not monopolise the poller thread

- **WHEN** a network event wakes a system connector guest that then performs a long reactor pass
- **THEN** the kernel poller thread SHALL NOT be occupied executing that pass, and other guests' network wakes SHALL continue to be delivered while it runs

### Requirement: Pooled Guest Startup Failures Are Seen

A pooled guest that declares a startup milestone and whose entrypoint fails or whose process exits before that milestone fires SHALL fail bootstrap with a typed error naming the guest, and bootstrap SHALL NOT report success for a guest that has already exited. A pooled guest that declares no startup milestone retains fire-and-forget bootstrap.

#### Scenario: Connector without TLS material fails bootstrap

- **WHEN** a pooled connector guest declares a startup milestone, cannot load its TLS material, and exits before the milestone fires
- **THEN** bootstrap SHALL fail loudly naming the connector and surfacing the connector's own diagnosis, rather than reporting it bootstrapped

#### Scenario: Guest without a startup milestone keeps fire-and-forget bootstrap

- **WHEN** a pooled guest whose descriptor declares no startup milestone is bootstrapped
- **THEN** bootstrap SHALL return without waiting for the guest to become resident, preserving the existing declaration-order semantics

### Requirement: Cross-Guest Wakes Reach Worker-Pooled Tasks

Host and peer-guest wake sources (ring generation advances, `WaitRegister`/`GenerationAdvance`, host-queue handoffs, socket readiness, timer deadlines, and process stop) SHALL deterministically wake a task parked on a worker-pooled guest, with no host re-poll. A burst of wakes for distinct tasks SHALL NOT be dropped because more are outstanding than a fixed-size wake queue can hold.

#### Scenario: Forwarded request completes through a pooled connector

- **WHEN** an external request is accepted by a pooled connector and forwarded to a pooled serving guest, and the serving guest replies
- **THEN** the connector's in-flight request SHALL complete and the reply SHALL reach the client

#### Scenario: A wake burst is not lost

- **WHEN** more distinct parked tasks receive a wake in one pass than the legacy mailbox ring could hold
- **THEN** every parked task SHALL resume, because the pending-wake set is lossless rather than a bounded queue

## MODIFIED Requirements

### Requirement: Wake Delivery by Notify
When the host observes a wake condition for a parked task of a multithreaded guest, it SHALL deliver the wake through the guest's wake bitmap — a task wake sets that task's bucket; a generation advance sets the advanced region's bucket and names no task — by bumping the shared wake word and notifying it, never by executing the guest's reactor or by using the cooperative mailbox ring. Wakes coalesce and SHALL NOT be dropped for lack of capacity.

#### Scenario: Parked task resumes in place

- **WHEN** the kernel poller advances a region generation for a region on which a task of a multithreaded guest is parked in an atomic wait
- **THEN** the runtime SHALL set the region's bucket in the guest's wake bitmap, bump the shared wake word and notify it, and the task SHALL resume execution on the worker that claims it from the run queue

#### Scenario: A generation wake reaches a waiter whose task is not named

- **WHEN** a task of a multithreaded guest parks a generation wait through a waker the host cannot attribute to a task, and the region advances
- **THEN** the runtime SHALL deliver the wake by region alone, and the waiter SHALL resume through the waker it stored

#### Scenario: A pooled guest wake never takes the cooperative ring

- **WHEN** a wake for a pooled guest is delivered while the guest is not yet in the loaded-guest table (its entrypoint pass, or a cooperative poll of another guest)
- **THEN** the runtime SHALL still deliver it through the wake bitmap, because the pooled guest never drains the ring

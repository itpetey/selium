# Spec Delta

## ADDED Requirements

### Requirement: Host-Queue Receive Deadlines Are Driven

A parked host-queue receive operation with a deadline SHALL have its deadline evaluated by a host driver, not only when the guest happens to re-poll. A receive whose deadline passes with no sender and no wake SHALL complete at its deadline with a typed timeout outcome.

#### Scenario: Receive times out without any wake

- **WHEN** a guest parks on a host-queue receive whose deadline expires, and no sender ever arrives and no other wake re-polls the operation
- **THEN** the receive SHALL complete at its deadline with a typed timeout outcome

### Requirement: Timer Driver Startup Is Loud

Failure to start the timer driver SHALL fail bootstrap with a typed error. The runtime SHALL NOT enter a mode where guest timers silently never fire.

#### Scenario: Timer driver spawn failure fails bootstrap

- **WHEN** the timer driver's host thread cannot be started during bootstrap
- **THEN** bootstrap SHALL fail with a typed error naming the timer driver, rather than completing with guest timers disabled

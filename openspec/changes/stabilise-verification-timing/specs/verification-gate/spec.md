# Spec Delta

## ADDED Requirements

### Requirement: User-Space Tool Versions Are Not Pinned
Gate and CI lanes SHALL use the system-installed versions of user-space tools (wasm-tools, openspec) without asserting exact version identity: a lane SHALL verify a tool's presence and capability (it can print a built module, it can validate changes), not its version string. This covers installable user-space tools only; Rust stable is dated, and the nightly for the atomics guests tracks the latest release by decision (`multithreaded-system-guest-rollout`).

#### Scenario: Gate passes with a newer tool release

- **WHEN** the gate runs with a system-installed wasm-tools newer than any version previously used by the project
- **THEN** the shared-memory declaration check SHALL pass, because it asserts the printed module's declared shared memory, not the tool's version

#### Scenario: No lane asserts version identity

- **WHEN** a lane needs a user-space tool
- **THEN** it SHALL check the tool is installed and functional, and SHALL NOT compare its version against a recorded pin

### Requirement: Per-Test Watchdog
Every gate lane that executes tests SHALL bound each test invocation (one `cargo test` run) with a watchdog, so a hung test is stopped and reported by name within the lane, and the lane's remaining steps and result summary still run. The watchdog bounds the invocation, not each test inside it; the hung test's name SHALL come from the runner's own output, with the test binary as the fallback.

#### Scenario: Hung test is stopped and named

- **WHEN** a test hangs past its invocation's watchdog budget
- **THEN** the watchdog SHALL stop the invocation, report the hung test by name (or its test binary when no name was printed), and the lane SHALL continue to its remaining steps and print its result summary

### Requirement: Pack Prerequisites Are Built In Every Pack-Running Lane

Any lane that runs the ignored pack (the merge gate and the scheduled soak lane) SHALL build the WASM guest prerequisites, including the atomics demo guests, before running the pack. A missing prerequisite SHALL be reported as a lane setup error, not as a failing test name.

#### Scenario: Soak lane builds prerequisites before the pack

- **WHEN** the scheduled soak lane runs the ignored pack
- **THEN** the pack's atomics demo guests SHALL already be built, and the wake and multithreaded pack tests SHALL execute rather than failing on missing artifacts

#### Scenario: Missing prerequisite is a setup error

- **WHEN** a pack test cannot run because a WASM guest artifact was never built
- **THEN** the lane SHALL report a setup error naming the missing artifact, not a test failure attributed to the test's name

### Requirement: Spine Convergence Waits Are Event-Driven

Spine tests SHALL await readiness milestones and log evidence as events (readiness milestones from bootstrap observation, log records from the durable host-side mirror). Fixed wall-clock bounds SHALL remain only as liveness backstops, and a convergence failure SHALL name the milestone or log record that never arrived.

#### Scenario: Identity spine awaits readiness milestones

- **WHEN** the identity spine runs on a loaded runner
- **THEN** its onboarding and control-channel waits SHALL complete on readiness milestones, with the reviewed bounds serving only as liveness backstops

#### Scenario: Convergence failure names the missing event

- **WHEN** a spine wait fails at its liveness backstop
- **THEN** the failure output SHALL name the readiness milestone or log record that never arrived and the service that owed it

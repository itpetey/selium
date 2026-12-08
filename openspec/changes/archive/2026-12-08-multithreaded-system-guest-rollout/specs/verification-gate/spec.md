# Spec Delta

## ADDED Requirements

### Requirement: Nightly Builds Track The Latest Compiler
The nightly toolchain that builds the atomics guests SHALL be the latest available release in every lane that builds them — the merge gate, the soak lane, the publish lane and the local container gate — never a dated pin, so each new compiler builds the platform's own guests and a compiler regression surfaces in the gate. A lane SHALL refresh the channel on every run. Rust stable remains dated; a missing nightly or `rust-src` is a loud setup error.

#### Scenario: Every atomics lane uses the moving nightly

- **WHEN** any gate, soak, publish or local container lane builds the atomics guests
- **THEN** it SHALL install the `nightly` channel and refresh it, and no lane SHALL name a dated nightly for that build

#### Scenario: A dated nightly for the guest build is rejected

- **WHEN** a script or workflow default names a dated nightly for the atomics guest build
- **THEN** the workspace's guard SHALL fail, naming the file, so the pin cannot return unnoticed

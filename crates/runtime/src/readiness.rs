//! Typed readiness milestones for system-guest services.
//!
//! Bootstrap is declaration-order and carries no dependency policy: nothing
//! here gates, reorders, or withholds a start. A system-guest descriptor
//! declares the named milestones its service will reach; the runtime observes
//! each milestone's host-visible trigger (a listener bind completing, a tenant
//! CA being issued, a listener accepting, a served resource's attachability
//! declaration) and records it. Embedders and tests then await convergence as
//! an event instead of asserting a wall-clock window over the guest log.
//!
//! The milestone record is typed and host-side. Each firing is also appended
//! to the existing activity log (with a structured message), so no hostcall or
//! wire format changes: the milestone's type is this module's, not a new
//! `ActivityKind` variant.

use std::{collections::HashMap, fmt, time::Duration};

use parking_lot::{Condvar, Mutex};
use selium_abi::{ActivityEvent, ActivityKind, ProcessId};

use crate::Runtime;

/// The host-observable event that fires a declared readiness milestone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadinessTrigger {
    /// The guest created or attached its serving listener
    /// (`TcpBind`/`UdpBind`/`DiscoveryListener` completed). A bound listener
    /// is a listening one: this fires the "connector listening" milestone of
    /// the bootstrap-readiness spec, and it is the startup milestone a
    /// connector declares. It does not wait for the first connection.
    ListenerBound,
    /// The guest issued a tenant CA (`SignTenantCa` completed).
    CertificateIssued,
    /// One of the guest's listeners accepted a connection.
    ListenerAccepted,
    /// The guest declared a served resource attachable by resolution: the
    /// host-visible step immediately preceding its route registration.
    RouteReady,
}

/// A named readiness milestone declared by a system-guest descriptor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadinessMilestoneDeclaration {
    /// Stable milestone name within the service (e.g. `listener-bound`).
    pub name: String,
    /// The host event whose completion fires this milestone.
    pub trigger: ReadinessTrigger,
    /// Whether this milestone marks the guest as resident for bootstrap.
    ///
    /// A descriptor declares at most one startup milestone: the milestone its
    /// initialisation reaches before the service begins work (a listener
    /// bound, a route served, a CA issued). Bootstrap observes it after the
    /// declaration-order spawn pass: a process that exits before it fires is a
    /// typed bootstrap failure. A descriptor with no startup milestone keeps
    /// fire-and-forget bootstrap.
    pub startup: bool,
}

impl ReadinessMilestoneDeclaration {
    /// Builds a service-readiness declaration of `name` fired by `trigger`.
    pub fn new(name: impl Into<String>, trigger: ReadinessTrigger) -> Self {
        Self {
            name: name.into(),
            trigger,
            startup: false,
        }
    }

    /// Builds a declaration that also marks `name` as the guest's startup
    /// milestone.
    pub fn startup(name: impl Into<String>, trigger: ReadinessTrigger) -> Self {
        Self {
            name: name.into(),
            trigger,
            startup: true,
        }
    }
}

/// A recorded readiness milestone: what fired, for which service and process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadinessMilestone {
    /// The service (the guest name from its descriptor).
    pub service: String,
    /// The declared milestone name.
    pub milestone: String,
    /// The process that reached the milestone.
    pub process_id: ProcessId,
}

/// The typed result of an await whose milestone never fired inside the bound.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadinessNotReady {
    /// The service whose milestone did not fire.
    pub service: String,
    /// The milestone that never fired.
    pub milestone: String,
    /// How long the caller waited before giving up.
    pub waited: Duration,
}

impl fmt::Display for ReadinessNotReady {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "service {:?} did not reach readiness milestone {:?} within {:?}",
            self.service, self.milestone, self.waited
        )
    }
}

impl std::error::Error for ReadinessNotReady {}

pub(crate) struct DeclaredReadiness {
    service: String,
    declarations: Vec<ReadinessMilestoneDeclaration>,
}

/// Per-runtime readiness observation state.
#[derive(Default)]
pub(crate) struct ReadinessState {
    declared: HashMap<ProcessId, DeclaredReadiness>,
    milestones: Vec<ReadinessMilestone>,
}

impl Runtime {
    /// Records the milestones a newly started system guest declares.
    ///
    /// An empty declaration list leaves the service unobserved: bootstrap
    /// never synthesises a milestone for a descriptor that does not carry one.
    pub(crate) fn declare_readiness(
        &self,
        process_id: ProcessId,
        service: &str,
        declarations: &[ReadinessMilestoneDeclaration],
    ) {
        if declarations.is_empty() {
            return;
        }
        self.readiness.0.lock().declared.insert(
            process_id,
            DeclaredReadiness {
                service: service.to_string(),
                declarations: declarations.to_vec(),
            },
        );
    }

    /// Records every declared milestone for `process_id` triggered by `trigger`.
    ///
    /// Fires at most once per (service, milestone, process). A process with no
    /// declarations, or no matching declaration, records nothing.
    pub(crate) fn observe_readiness(&self, process_id: ProcessId, trigger: ReadinessTrigger) {
        let (state_lock, changed) = &*self.readiness;
        let mut state = state_lock.lock();
        let Some((service, declarations)) = state
            .declared
            .get(&process_id)
            .map(|declared| (declared.service.clone(), declared.declarations.clone()))
        else {
            return;
        };

        let mut fired = Vec::new();
        for declaration in declarations {
            if declaration.trigger != trigger
                || state.milestones.iter().any(|milestone| {
                    milestone.process_id == process_id
                        && milestone.service == service
                        && milestone.milestone == declaration.name
                })
            {
                continue;
            }
            fired.push(ReadinessMilestone {
                service: service.clone(),
                milestone: declaration.name,
                process_id,
            });
        }
        if fired.is_empty() {
            return;
        }
        state.milestones.extend(fired.iter().cloned());
        drop(state);

        for milestone in &fired {
            self.kernel.processes().record_activity(ActivityEvent {
                kind: ActivityKind::GuestBootstrapped,
                process_id: Some(process_id),
                message: format!(
                    "readiness milestone: {}/{}",
                    milestone.service, milestone.milestone
                ),
            });
        }
        changed.notify_all();
    }

    /// Awaits a named readiness milestone for at most `timeout`.
    ///
    /// Returns the recorded milestone when it fires. A milestone that never
    /// fires returns [`ReadinessNotReady`] naming the service and milestone;
    /// the wait is always bounded.
    pub fn await_readiness_milestone(
        &self,
        service: &str,
        milestone: &str,
        timeout: Duration,
    ) -> Result<ReadinessMilestone, ReadinessNotReady> {
        let deadline = std::time::Instant::now() + timeout;
        let (state_lock, changed) = &*self.readiness;
        let mut state = state_lock.lock();
        loop {
            if let Some(found) = state
                .milestones
                .iter()
                .find(|candidate| candidate.service == service && candidate.milestone == milestone)
            {
                return Ok(found.clone());
            }
            let now = std::time::Instant::now();
            if now >= deadline {
                break;
            }
            changed.wait_for(&mut state, deadline - now);
        }
        Err(ReadinessNotReady {
            service: service.to_string(),
            milestone: milestone.to_string(),
            waited: timeout,
        })
    }

    /// Returns every readiness milestone recorded so far.
    pub fn readiness_milestones(&self) -> Vec<ReadinessMilestone> {
        self.readiness.0.lock().milestones.clone()
    }
}

pub(crate) type ReadinessShared = std::sync::Arc<(Mutex<ReadinessState>, Condvar)>;

/// Creates the shared readiness state (mutex + change notification).
pub(crate) fn new_state() -> ReadinessShared {
    std::sync::Arc::new((Mutex::new(ReadinessState::default()), Condvar::new()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use selium_abi::CapabilityGrant;

    fn start(runtime: &Runtime, name: &str) -> ProcessId {
        runtime
            .kernel()
            .processes()
            .start_process(name, "main", Vec::<CapabilityGrant>::new())
            .local_id
    }

    // scenario: bootstrap-readiness/typed-readiness-milestones-are-observed-and-exposed/discovery-listener-milestone-is-recorded
    #[test]
    fn observed_milestone_is_recorded_and_named() {
        let runtime = Runtime::default();
        let process_id = start(&runtime, "discovery");
        runtime.declare_readiness(
            process_id,
            "discovery",
            &[ReadinessMilestoneDeclaration::new(
                "listener-bound",
                ReadinessTrigger::ListenerBound,
            )],
        );
        runtime.observe_readiness(process_id, ReadinessTrigger::ListenerBound);

        let recorded = runtime.readiness_milestones();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].service, "discovery");
        assert_eq!(recorded[0].milestone, "listener-bound");
        assert_eq!(recorded[0].process_id, process_id);
        assert!(
            runtime
                .activity_log()
                .iter()
                .any(|event| event.process_id == Some(process_id)
                    && event
                        .message
                        .contains("readiness milestone: discovery/listener-bound")),
            "the firing must also be recorded as an activity event"
        );

        // A repeated trigger does not duplicate the milestone.
        runtime.observe_readiness(process_id, ReadinessTrigger::ListenerBound);
        assert_eq!(runtime.readiness_milestones().len(), 1);
    }

    // scenario: bootstrap-readiness/typed-readiness-milestones-are-observed-and-exposed/connector-listening-milestone-is-recorded
    #[test]
    fn connector_listening_milestone_is_recorded() {
        let runtime = Runtime::default();
        let process_id = start(&runtime, "connector-quic");
        runtime.declare_readiness(
            process_id,
            "connector-quic",
            &[ReadinessMilestoneDeclaration::new(
                "listener-bound",
                ReadinessTrigger::ListenerBound,
            )],
        );
        runtime.observe_readiness(process_id, ReadinessTrigger::ListenerBound);

        let recorded = runtime.readiness_milestones();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].service, "connector-quic");
        assert_eq!(recorded[0].milestone, "listener-bound");
        assert_eq!(recorded[0].process_id, process_id);
    }

    // scenario: bootstrap-readiness/readiness-is-awaitable/await-returns-when-the-milestone-fires
    #[test]
    fn await_returns_when_the_milestone_fires() {
        let runtime = Runtime::default();
        let process_id = start(&runtime, "connector-quic");
        runtime.declare_readiness(
            process_id,
            "connector-quic",
            &[ReadinessMilestoneDeclaration::new(
                "first-connection",
                ReadinessTrigger::ListenerAccepted,
            )],
        );

        let awaiting = runtime.clone();
        let handle = std::thread::spawn(move || {
            awaiting
                .await_readiness_milestone(
                    "connector-quic",
                    "first-connection",
                    Duration::from_secs(5),
                )
                .expect("milestone fires")
        });

        std::thread::sleep(Duration::from_millis(50));
        runtime.observe_readiness(process_id, ReadinessTrigger::ListenerAccepted);
        let milestone = handle.join().expect("awaiting thread");
        assert_eq!(milestone.service, "connector-quic");
        assert_eq!(milestone.milestone, "first-connection");
    }

    // scenario: bootstrap-readiness/readiness-is-awaitable/missing-milestone-is-named-not-silent
    // scenario: verification-gate/spine-convergence-waits-are-event-driven/convergence-failure-names-the-missing-event
    #[test]
    fn missing_milestone_is_named_not_silent() {
        let runtime = Runtime::default();
        let result =
            runtime.await_readiness_milestone("identity", "ca-issued", Duration::from_millis(10));
        let not_ready = result.expect_err("a milestone that never fires is not ready");
        assert_eq!(not_ready.service, "identity");
        assert_eq!(not_ready.milestone, "ca-issued");
    }

    // scenario: bootstrap-readiness/typed-readiness-milestones-are-observed-and-exposed/milestones-come-from-descriptors
    // scenario: bootstrap-readiness/readiness-observation-carries-no-policy/a-not-ready-service-does-not-block-another-start
    #[test]
    fn declarations_are_required_and_never_block_other_starts() {
        let runtime = Runtime::default();
        let unobserved = start(&runtime, "unobserved-service");
        runtime.declare_readiness(unobserved, "unobserved-service", &[]);
        runtime.observe_readiness(unobserved, ReadinessTrigger::ListenerBound);
        assert!(
            runtime.readiness_milestones().is_empty(),
            "a descriptor without a declaration synthesises no milestone"
        );

        // A service whose milestone has not fired does not block a later
        // start: starting is declaration-order and carries no dependency
        // policy.
        let not_ready = start(&runtime, "not-ready");
        runtime.declare_readiness(
            not_ready,
            "not-ready",
            &[ReadinessMilestoneDeclaration::new(
                "listener-bound",
                ReadinessTrigger::ListenerBound,
            )],
        );
        let later = start(&runtime, "later");
        assert!(
            runtime.kernel().processes().is_running(later),
            "the later-declared guest starts without waiting for the earlier milestone"
        );
        assert!(runtime.readiness_milestones().is_empty());
    }
}

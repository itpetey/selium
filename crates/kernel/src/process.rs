use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use parking_lot::{Condvar, Mutex};
use selium_abi::{
    ActivityEvent, ActivityKind, CapabilityGrant, GuestLogEntry, MeteringObservation,
    ProcessDescriptor, ProcessId, SharedResourceId,
};
use selium_shm::layout;

use crate::{Error, Result, kernel::hashed_id, memory::MemoryRegistry};

#[derive(Clone)]
pub struct ProcessTable {
    pub(crate) inner: Arc<ProcessTableInner>,
}

pub(crate) struct LogChannelState {
    pub(crate) backend: crate::KernelBackend,
    pub(crate) read_position: u64,
}

/// Log records retained per process by the host-side observation mirror.
///
/// Sized generously above any legitimate test's log volume; a guest that
/// publishes more is truncated oldest-first, which the `guest-log-transport`
/// retention scenario asserts.
pub(crate) const LOG_MIRROR_RECORDS_PER_PROCESS: usize = 4096;

/// Process mirrors retained at once. A long-lived runtime reaps many processes;
/// keeping every mirror for ever would grow without bound, so the oldest
/// process mirror is dropped once this many are held. Test-scale runs stay far
/// below it.
pub(crate) const LOG_MIRROR_MAX_PROCESSES: usize = 1024;

/// Host-side per-process observation mirror for admitted log records.
///
/// It is populated in [`ProcessTable::drain_log_channel`], the host's only
/// admission path for frames a guest publishes to its log ring, and is
/// independent of the ring's
/// reader position and of the process record's lifetime: a record the ring (or
/// the exit path) has since overwritten or consumed stays observable here.
#[derive(Default)]
pub(crate) struct LogMirror {
    records: HashMap<ProcessId, VecDeque<Vec<u8>>>,
    /// Insertion order of mirrored processes, for bounded eviction.
    order: VecDeque<ProcessId>,
}

impl LogMirror {
    fn append(&mut self, process_id: ProcessId, frames: &[Vec<u8>]) {
        if frames.is_empty() {
            return;
        }
        if !self.records.contains_key(&process_id) {
            self.order.push_back(process_id);
            if self.order.len() > LOG_MIRROR_MAX_PROCESSES
                && let Some(evicted) = self.order.pop_front()
            {
                self.records.remove(&evicted);
            }
            self.records.insert(process_id, VecDeque::new());
        }
        let Some(buffer) = self.records.get_mut(&process_id) else {
            return;
        };
        for frame in frames {
            if buffer.len() == LOG_MIRROR_RECORDS_PER_PROCESS {
                buffer.pop_front();
            }
            buffer.push_back(frame.clone());
        }
    }

    fn read(&self, process_id: ProcessId) -> Vec<Vec<u8>> {
        self.records
            .get(&process_id)
            .map(|records| records.iter().cloned().collect())
            .unwrap_or_default()
    }
}

pub(crate) struct ProcessState {
    pub(crate) module_id: String,
    pub(crate) entrypoint: String,
    pub(crate) running: bool,
    pub(crate) grants: Vec<CapabilityGrant>,
    pub(crate) log_channel_shared_id: Option<SharedResourceId>,
    pub(crate) log_channel_state: Option<LogChannelState>,
}

pub(crate) struct ProcessTableInner {
    pub(crate) processes: Mutex<HashMap<ProcessId, ProcessState>>,
    pub(crate) activity_log: Mutex<Vec<ActivityEvent>>,
    pub(crate) activity_log_changed: Condvar,
    pub(crate) guest_logs: Mutex<Vec<GuestLogEntry>>,
    pub(crate) log_mirror: Mutex<LogMirror>,
    pub(crate) metering: Mutex<HashMap<ProcessId, MeteringObservation>>,
    pub(crate) next_process_id: AtomicU64,
    pub(crate) id_seed: u64,
}

impl ProcessTable {
    pub(crate) fn new(id_seed: u64) -> Self {
        Self {
            inner: Arc::new(ProcessTableInner {
                processes: Mutex::new(HashMap::new()),
                activity_log: Mutex::new(Vec::new()),
                activity_log_changed: Condvar::new(),
                guest_logs: Mutex::new(Vec::new()),
                log_mirror: Mutex::new(LogMirror::default()),
                metering: Mutex::new(HashMap::new()),
                next_process_id: AtomicU64::new(0),
                id_seed,
            }),
        }
    }

    pub(crate) fn next_process_id(&self) -> u64 {
        loop {
            let counter = self.inner.next_process_id.fetch_add(1, Ordering::SeqCst);
            let id = hashed_id(self.inner.id_seed, counter);
            if id != 0 {
                return id;
            }
        }
    }

    /// Starts a process record with the supplied module, entrypoint, and grants.
    pub fn start_process(
        &self,
        module_id: impl Into<String>,
        entrypoint: impl Into<String>,
        grants: Vec<CapabilityGrant>,
    ) -> ProcessDescriptor {
        let local_id = self.next_process_id();
        let descriptor = ProcessDescriptor {
            local_id,
            module_id: module_id.into(),
            entrypoint: entrypoint.into(),
        };
        self.inner.processes.lock().insert(
            local_id,
            ProcessState {
                module_id: descriptor.module_id.clone(),
                entrypoint: descriptor.entrypoint.clone(),
                running: true,
                grants,
                log_channel_shared_id: None,
                log_channel_state: None,
            },
        );
        self.record_activity(ActivityEvent {
            kind: ActivityKind::ProcessStarted,
            process_id: Some(local_id),
            message: format!("process {} started", descriptor.module_id),
        });
        descriptor
    }

    /// Stops a running process record.
    pub fn stop_process(&self, process_id: ProcessId) -> Result<()> {
        let mut processes = self.inner.processes.lock();
        let process = processes
            .get_mut(&process_id)
            .ok_or_else(|| Error::NotFound(format!("process {process_id}")))?;
        if !process.running {
            return Err(Error::ProcessStopped(process_id));
        }
        process.running = false;
        self.record_activity(ActivityEvent {
            kind: ActivityKind::ProcessStopped,
            process_id: Some(process_id),
            message: format!("process {} stopped", process.module_id),
        });
        Ok(())
    }

    /// Removes a process record and associated metering.
    pub fn reap_process(&self, process_id: ProcessId) -> Result<()> {
        let removed = self.inner.processes.lock().remove(&process_id);
        if removed.is_none() {
            return Err(Error::NotFound(format!("process {process_id}")));
        }
        self.inner.metering.lock().remove(&process_id);
        Ok(())
    }

    /// Drops a process's log-channel reader, detaching its host mapping.
    ///
    /// Teardown reclaims shared regions before the process record is reaped,
    /// so the mapping has to be released explicitly: a region with a remaining
    /// mapping is not destroyed, and the mapping would otherwise outlive the
    /// process.
    pub fn release_log_channel(&self, process_id: ProcessId) {
        let mut processes = self.inner.processes.lock();
        if let Some(process) = processes.get_mut(&process_id) {
            process.log_channel_state = None;
            process.log_channel_shared_id = None;
        }
    }

    /// Returns whether a process is still running (started and not stopped).
    ///
    /// A poll that finishes concurrently with a stop uses this to avoid
    /// re-inserting a guest the stop already unloaded.
    pub fn is_running(&self, process_id: ProcessId) -> bool {
        self.inner
            .processes
            .lock()
            .get(&process_id)
            .is_some_and(|process| process.running)
    }

    /// Returns the descriptor for a process.
    pub fn inspect_process(&self, process_id: ProcessId) -> Result<ProcessDescriptor> {
        let processes = self.inner.processes.lock();
        let process = processes
            .get(&process_id)
            .ok_or_else(|| Error::NotFound(format!("process {process_id}")))?;
        Ok(ProcessDescriptor {
            local_id: process_id,
            module_id: process.module_id.clone(),
            entrypoint: process.entrypoint.clone(),
        })
    }

    /// Records an activity event and wakes activity waiters.
    pub fn record_activity(&self, event: ActivityEvent) {
        self.inner.activity_log.lock().push(event);
        self.inner.activity_log_changed.notify_all();
    }

    /// Reads activity events starting at a cursor offset.
    pub fn read_activity_from(&self, cursor: usize) -> Vec<ActivityEvent> {
        let activity_log = self.inner.activity_log.lock();
        let cursor = cursor.min(activity_log.len());
        activity_log.get(cursor..).unwrap_or_default().to_vec()
    }

    /// Waits for activity past a cursor, then returns available events.
    pub fn wait_for_activity_from(&self, cursor: usize, timeout_ms: u64) -> Vec<ActivityEvent> {
        let mut activity_log = self.inner.activity_log.lock();
        if activity_log.len() <= cursor {
            self.inner
                .activity_log_changed
                .wait_for(&mut activity_log, Duration::from_millis(timeout_ms));
        }
        let cursor = cursor.min(activity_log.len());
        activity_log.get(cursor..).unwrap_or_default().to_vec()
    }

    /// Appends a guest log entry.
    pub fn write_guest_log(&self, entry: GuestLogEntry) {
        self.inner.guest_logs.lock().push(entry);
    }

    /// Reads guest log entries starting at a cursor offset.
    pub fn read_guest_logs_from(&self, cursor: usize) -> Vec<GuestLogEntry> {
        let guest_logs = self.inner.guest_logs.lock();
        let cursor = cursor.min(guest_logs.len());
        guest_logs.get(cursor..).unwrap_or_default().to_vec()
    }

    /// Registers a shared region as the log channel for a process.
    ///
    /// The kernel attaches to the shared region as a non-blocking reader.
    /// Log entries published to the channel will be available via
    /// `read_guest_logs_from` alongside entries written via the legacy
    /// `write_guest_log` path (dual-path during transition).
    pub fn register_log_channel(
        &self,
        memory: &MemoryRegistry,
        process_id: ProcessId,
        shared_id: selium_abi::SharedResourceId,
    ) -> Result<()> {
        let backend = memory.attach_backend(shared_id)?;

        let mut processes = self.inner.processes.lock();
        let process = processes
            .get_mut(&process_id)
            .ok_or_else(|| Error::NotFound(format!("process {process_id}")))?;
        process.log_channel_shared_id = Some(shared_id);
        process.log_channel_state = Some(LogChannelState {
            backend,
            read_position: 0,
        });
        Ok(())
    }

    /// Returns the log channel shared region id for a process, if registered.
    pub fn log_channel_shared_id(
        &self,
        process_id: ProcessId,
    ) -> Option<selium_abi::SharedResourceId> {
        self.inner
            .processes
            .lock()
            .get(&process_id)
            .and_then(|p| p.log_channel_shared_id)
    }

    /// Drains available frames from a process's log channel.
    ///
    /// Returns raw frame payloads (without the 12-byte header). The caller
    /// is responsible for decoding the payloads (e.g., as FlatBuffer LogRecords).
    ///
    /// Uses the layout-level weak drain (`layout::drain_frames`), which holds
    /// no reader slot and therefore never backpressures the guest writer.
    /// Handles overwrite gracefully: if the read position has been overtaken
    /// by the writer, the drain snaps forward to the newest window and skips
    /// the records that were already overwritten.
    ///
    /// Every frame accepted by this drain is also appended to the process's
    /// host-side observation mirror ([`Self::read_log_mirror`]), so the record
    /// stays observable after the ring overwrites it or the process exits.
    pub fn drain_log_channel(&self, process_id: ProcessId) -> Result<Vec<Vec<u8>>> {
        let mut processes = self.inner.processes.lock();
        let process = processes
            .get_mut(&process_id)
            .ok_or_else(|| Error::NotFound(format!("process {process_id}")))?;

        let state = match process.log_channel_state.as_mut() {
            Some(s) => s,
            None => return Ok(Vec::new()),
        };

        let backend_ref: &dyn selium_memory::MappingBackend = &state.backend;

        let data_capacity =
            layout::load_capacity(backend_ref).map_err(|e| Error::Wasm(e.to_string()))?;
        if data_capacity == 0 || !data_capacity.is_power_of_two() {
            return Err(Error::Wasm(format!(
                "log channel has invalid capacity {data_capacity}"
            )));
        }

        let (frames, read_pos) =
            layout::drain_frames(backend_ref, state.read_position, data_capacity)
                .map_err(|e| Error::Wasm(e.to_string()))?;

        state.read_position = read_pos;

        // Mirror at admission: the drain is the host's only admission path
        // for log frames, so the mirror cannot miss a record the host
        // admitted. Records the ring overwrote before any drain are not
        // retained (a Drop ring cannot be protected by any reader).
        if !frames.is_empty() {
            self.inner.log_mirror.lock().append(process_id, &frames);
        }

        Ok(frames)
    }

    /// Returns every log frame retained by the process's observation mirror.
    ///
    /// The mirror is per process and outlives both ring overwrite and process
    /// exit/reap. It is bounded: the most recent
    /// `LOG_MIRROR_RECORDS_PER_PROCESS` records are retained per process.
    /// Returns an empty vector for a process that never published or is
    /// unknown.
    pub fn read_log_mirror(&self, process_id: ProcessId) -> Vec<Vec<u8>> {
        self.inner.log_mirror.lock().read(process_id)
    }

    /// Refreshes the process's log mirror from its channel, then returns it.
    ///
    /// This is the observer-facing entry point: draining is best effort,
    /// because a process that has already exited has no channel left while its
    /// earlier records remain durable in the mirror.
    pub fn observe_log_mirror(&self, process_id: ProcessId) -> Vec<Vec<u8>> {
        drop(self.drain_log_channel(process_id));
        self.read_log_mirror(process_id)
    }

    /// Returns the capability grants assigned to a process.
    pub fn process_grants(&self, process_id: ProcessId) -> Result<Vec<CapabilityGrant>> {
        let processes = self.inner.processes.lock();
        let process = processes
            .get(&process_id)
            .ok_or_else(|| Error::NotFound(format!("process {process_id}")))?;
        Ok(process.grants.clone())
    }

    /// Stores a metering observation for a process.
    pub fn observe_metering(&self, process_id: ProcessId, observation: MeteringObservation) {
        self.inner
            .metering
            .lock()
            .insert(process_id, observation.clone());
        self.record_activity(ActivityEvent {
            kind: ActivityKind::MeteringObserved,
            process_id: Some(process_id),
            message: format!(
                "metering updated cpu={} memory={} bandwidth={}",
                observation.cpu_instructions, observation.memory_bytes, observation.bandwidth_bytes
            ),
        });
    }

    /// Returns the latest metering observation for a process, if present.
    pub fn metering_observation(&self, process_id: ProcessId) -> Option<MeteringObservation> {
        self.inner.metering.lock().get(&process_id).cloned()
    }
}

impl Drop for LogChannelState {
    fn drop(&mut self) {
        // The reader holds a host mapping of the guest's log region, and no
        // other owner names that mapping. Detaching it here keeps the mapping
        // registry from outliving the process — and, because a region is only
        // destroyed once its mapping count reaches zero, a leaked mapping also
        // leaked the region (found by the soak lane).
        self.backend.detach_mapping();
    }
}

#[cfg(test)]
mod tests {
    use crate::kernel::Kernel;

    use super::*;

    // scenario: selium-kernel/activity-and-metering-hooks/guest-process-consumes-resources
    // scenario: selium-kernel/sub-struct-architecture/sub-structs-are-independently-usable
    #[test]
    fn process_activity_and_metering_are_visible() {
        let kernel = Kernel::default();
        let processes = kernel.processes();
        let grants = vec![CapabilityGrant::new(
            selium_abi::Capability::ProcessLifecycle,
            vec![selium_abi::ResourceSelector::Locality(
                selium_abi::LocalityScope::Cluster,
            )],
        )];
        let process = processes.start_process("module", "main", grants.clone());
        processes.observe_metering(
            process.local_id,
            MeteringObservation {
                cpu_instructions: 10,
                memory_bytes: 20,
                bandwidth_bytes: 40,
            },
        );

        assert_eq!(
            processes
                .inspect_process(process.local_id)
                .expect("inspect")
                .entrypoint,
            "main"
        );
        assert_eq!(
            processes
                .metering_observation(process.local_id)
                .expect("metering")
                .cpu_instructions,
            10
        );
        assert_eq!(
            processes
                .process_grants(process.local_id)
                .expect("process grants"),
            grants
        );
        assert!(processes.read_activity_from(0).len() >= 2);
        assert!(processes.read_activity_from(usize::MAX).is_empty());
    }

    use std::sync::Arc;

    use selium_memory::{MappingBackend, RING_HEADER_SIZE};
    use selium_shm::layout::{self, RingWriter};

    /// Builds a bare log ring for `process_id` and registers it as the
    /// process's log channel, returning a writer over the same region.
    fn log_channel_ring(kernel: &Kernel, process_id: ProcessId, capacity: u64) -> RingWriter {
        let memory = kernel.memory();
        let (backend, shared_id) = memory
            .allocate_backend((RING_HEADER_SIZE + capacity) as u32)
            .expect("allocate log ring");
        layout::init_ring(&backend).expect("initialise ring");
        layout::store_capacity(&backend, capacity).expect("store capacity");
        kernel
            .processes()
            .register_log_channel(&memory, process_id, shared_id)
            .expect("register log channel");
        let writer: Arc<dyn MappingBackend> =
            Arc::new(memory.attach_backend(shared_id).expect("attach writer"));
        RingWriter::open(writer, capacity).expect("open writer")
    }

    // scenario: guest-log-transport/durable-host-side-observation-of-log-records/mirrored-record-survives-ring-overwrite
    #[test]
    fn mirror_retains_records_after_the_ring_overwrites_them() {
        let kernel = Kernel::default();
        let process = kernel
            .processes()
            .start_process("module", "main", Vec::new());
        let capacity = 256;
        let writer = log_channel_ring(&kernel, process.local_id, capacity);

        writer.write_frame(b"first", 0, 0).expect("write first");
        let drained = kernel
            .processes()
            .drain_log_channel(process.local_id)
            .expect("drain first");
        assert_eq!(drained, vec![b"first".to_vec()]);

        // Publish more than the ring can hold without draining. The live ring
        // overwrites (and skips) the first record; the mirror already holds it.
        let payload = [7u8; 64];
        for _ in 0..(capacity / 64 + 2) {
            writer.write_frame(&payload, 0, 0).expect("write overflow");
        }
        let after_overwrite = kernel
            .processes()
            .drain_log_channel(process.local_id)
            .expect("drain after overwrite");
        assert!(
            !after_overwrite.iter().any(|frame| frame == b"first"),
            "the live ring should have overwritten the first record"
        );

        let mirror = kernel.processes().read_log_mirror(process.local_id);
        assert!(
            mirror.iter().any(|frame| frame == b"first"),
            "the mirror must retain a record the ring has overwritten"
        );
    }

    // scenario: guest-log-transport/durable-host-side-observation-of-log-records/admission-caveat-is-honest
    #[test]
    fn records_overwritten_before_any_drain_are_not_retained() {
        let kernel = Kernel::default();
        let process = kernel
            .processes()
            .start_process("module", "main", Vec::new());
        let capacity = 256;
        let writer = log_channel_ring(&kernel, process.local_id, capacity);

        // Publish more than the ring can hold WITHOUT any drain in between:
        // the ring overwrites the early records before the host ever admits
        // them, so the mirror's guarantee — which starts at host admission,
        // not at publication — cannot cover them.
        writer
            .write_frame(b"lost-early", 0, 0)
            .expect("write early");
        let payload = [9u8; 64];
        for _ in 0..(capacity / 64 + 2) {
            writer.write_frame(&payload, 0, 0).expect("write overflow");
        }
        let drained = kernel
            .processes()
            .drain_log_channel(process.local_id)
            .expect("drain after overwrite");
        assert!(
            !drained.iter().any(|frame| frame == b"lost-early"),
            "the live ring should have overwritten the early record"
        );

        let mirror = kernel.processes().read_log_mirror(process.local_id);
        assert!(
            !mirror.iter().any(|frame| frame == b"lost-early"),
            "the mirror starts at host admission: a record the ring \
             overwrote before any drain is not retained"
        );
        assert!(
            mirror
                .iter()
                .any(|frame| frame.as_slice() == payload.as_slice()),
            "records the host did admit remain observable"
        );
    }

    // scenario: guest-log-transport/durable-host-side-observation-of-log-records/mirrored-records-survive-process-exit
    #[test]
    fn mirror_retains_records_after_process_exit_and_reap() {
        let kernel = Kernel::default();
        let process = kernel
            .processes()
            .start_process("module", "main", Vec::new());
        let writer = log_channel_ring(&kernel, process.local_id, 256);

        writer.write_frame(b"before-exit", 0, 0).expect("write");

        // The exit path drains the remaining frames into the process-exited
        // activity record, then releases the channel. After that, the channel
        // drain has nothing to return, but the mirror still has the record.
        let tail = kernel
            .processes()
            .drain_log_channel(process.local_id)
            .expect("exit drain");
        assert_eq!(tail, vec![b"before-exit".to_vec()]);
        kernel
            .processes()
            .stop_process(process.local_id)
            .expect("stop process");
        kernel.processes().release_log_channel(process.local_id);
        assert!(
            kernel
                .processes()
                .drain_log_channel(process.local_id)
                .expect("drain released channel")
                .is_empty()
        );
        assert!(
            kernel
                .processes()
                .read_log_mirror(process.local_id)
                .iter()
                .any(|frame| frame == b"before-exit"),
            "the mirror must outlive the released channel"
        );

        kernel
            .processes()
            .reap_process(process.local_id)
            .expect("reap process");
        assert!(
            kernel
                .processes()
                .read_log_mirror(process.local_id)
                .iter()
                .any(|frame| frame == b"before-exit"),
            "the mirror must outlive the reaped process record"
        );
    }

    // scenario: guest-log-transport/durable-host-side-observation-of-log-records/mirror-is-bounded-per-process
    #[test]
    fn mirror_retention_is_bounded_per_process() {
        let kernel = Kernel::default();
        let process = kernel
            .processes()
            .start_process("module", "main", Vec::new());
        let writer = log_channel_ring(&kernel, process.local_id, 256);

        let total = LOG_MIRROR_RECORDS_PER_PROCESS + 10;
        for index in 0..total {
            writer
                .write_frame(&(index as u64).to_le_bytes(), 0, 0)
                .expect("write record");
            kernel
                .processes()
                .drain_log_channel(process.local_id)
                .expect("drain record");
        }

        let mirror = kernel.processes().read_log_mirror(process.local_id);
        assert_eq!(mirror.len(), LOG_MIRROR_RECORDS_PER_PROCESS);
        let first = u64::from_le_bytes(mirror[0].clone().try_into().expect("u64 record"));
        assert_eq!(first, 10, "the oldest records are dropped first");
        let last = u64::from_le_bytes(
            mirror
                .last()
                .expect("non-empty mirror")
                .clone()
                .try_into()
                .expect("u64 record"),
        );
        assert_eq!(last, (total - 1) as u64);
    }
}

// --- Spec traceability (scripts/check-traceability.sh) -------------------
// These tests are the evidence for the `selium-kernel` scenarios. One scenario may
// be claimed by several tests; the annotation lives next to the evidence.

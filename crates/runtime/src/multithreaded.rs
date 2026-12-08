//! Multithreaded guest execution: a dedicated pool of OS worker threads
//! running one AOT-compiled instance over the guest's shared linear memory.
//!
//! A multithreaded guest (one whose module exports `__selium_guest_worker`)
//! is AOT-compiled at load and executed concurrently: the entrypoint runs on
//! the shared instance at spawn, then `worker_count` OS threads each enter
//! the worker export, which drives the guest's work-stealing executor until
//! the process exits. Wakes are delivered by atomic notify on the guest's
//! shared wake word — the host never drives the reactor as a unit — and a
//! faulted worker stops the pool and reaps the process (see the
//! `guest-worker-pool` spec).
//!
//! The generic pool mechanics (spawn, per-worker argument, trap-site capture,
//! monitor/join, retrying stop delivery, detach-on-wedge) live in the engine's
//! [`wasmtiny::aot::WorkerPool`]. This module keeps only Selium policy: the
//! stop signal (ABI stop word plus wake-word notify), the worker count, the
//! completion policy (log drainage and reaping), and the activity events.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use parking_lot::Mutex;
use tracing::debug;
use wasmtiny::{
    RegionProt, SharedRegionId, WasmValue,
    aot::{
        AotInstance, AotLoader, AotStore, PoolReport, StopOutcome, StopSignal, WorkerFault,
        WorkerPool, WorkerPoolConfig,
    },
    runtime::TrapCode,
};
use wasmtiny_aotc::{CompilerConfig, compile_artifact};

use crate::{
    Error, Result,
    config::SystemGuestArg,
    error::map_wasm_error,
    mailbox::GuestMailbox,
    module_probe::WORKER_ENTRY_EXPORT,
    runtime::{Runtime, WeakRuntime},
    wasm::{decode_wasm_arguments, encode_wasm_value},
};

/// How long teardown waits for a stopped worker pool to join before deciding
/// it is wedged and reclaiming the process without joining (see
/// [`MultithreadedGuest::stop_and_join`]).
///
/// The nominal budget is enough for a worker that is actually scheduled. When
/// the host is observed to be under scheduling delay the extended budget is
/// used instead, so a starved-but-joining worker is recorded as a clean stop;
/// only a worker that never observes the stop inside the full extended budget
/// is a wedge.
const STOP_BUDGET: std::time::Duration = std::time::Duration::from_secs(5);
/// Extended stop budget used when the host shows scheduling delay. `pub(crate)`
/// so the runtime's wedged-shutdown test can bound itself by the worst-case
/// selected budget instead of a hardcoded literal.
pub(crate) const STOP_BUDGET_UNDER_LOAD: std::time::Duration = std::time::Duration::from_secs(30);
/// Scheduling delay (overrun of a 1 ms sleep) above which the host is treated
/// as loaded for stop-budget selection.
const SCHEDULING_DELAY_THRESHOLD: std::time::Duration = std::time::Duration::from_millis(50);

/// Returns the stop budget to use for an observed scheduling delay.
fn stop_budget_for_delay(delay: Duration) -> Duration {
    if delay >= SCHEDULING_DELAY_THRESHOLD {
        STOP_BUDGET_UNDER_LOAD
    } else {
        STOP_BUDGET
    }
}

/// Measures this host's scheduling delay as the overrun of a 1 ms sleep.
fn observed_scheduling_delay() -> Duration {
    let start = Instant::now();
    std::thread::sleep(Duration::from_millis(1));
    start.elapsed().saturating_sub(Duration::from_millis(1))
}

/// The default worker count: the environment's schedulable CPU allowance.
///
/// A Linux cgroup CPU quota bounds what a container may schedule even when the
/// host has many cores, so the quota (when present) caps the default. A floor
/// of one worker keeps a pool functional on a sub-CPU allowance.
pub(crate) fn default_worker_count() -> usize {
    let parallelism = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1);
    match cgroup_cpu_quota() {
        Some((quota, period)) => worker_count_from_quota(quota, period, parallelism),
        None => parallelism,
    }
}

/// Applies a cgroup `quota / period` CPU allowance to a parallelism ceiling.
fn worker_count_from_quota(quota: u64, period: u64, parallelism: usize) -> usize {
    if period == 0 {
        return 1;
    }
    let allowed = (quota / period).max(1);
    allowed.min(parallelism.max(1) as u64) as usize
}

/// Reads a Linux cgroup CPU quota/period pair, if one is set.
///
/// Supports cgroup v2 (`cpu.max`) and v1 (`cpu.cfs_quota_us` +
/// `cpu.cfs_period_us`). `max`/`-1` means "no quota". Non-Linux hosts have
/// neither file, so this returns `None` and the host's parallelism is used.
fn cgroup_cpu_quota() -> Option<(u64, u64)> {
    if let Ok(contents) = std::fs::read_to_string("/sys/fs/cgroup/cpu.max") {
        let mut fields = contents.split_whitespace();
        let quota = fields.next()?;
        let period = fields.next()?.parse::<u64>().ok()?;
        if quota == "max" {
            return None;
        }
        let quota = quota.parse::<u64>().ok()?;
        return (period > 0).then_some((quota, period));
    }

    let quota = std::fs::read_to_string("/sys/fs/cgroup/cpu/cpu.cfs_quota_us")
        .ok()?
        .trim()
        .parse::<i64>()
        .ok()?;
    let period = std::fs::read_to_string("/sys/fs/cgroup/cpu/cpu.cfs_period_us")
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()?;
    if quota <= 0 || period == 0 {
        return None;
    }
    Some((u64::try_from(quota).ok()?, period))
}

/// A multithreaded guest: one AOT instance shared by a pool of worker threads.
pub(crate) struct MultithreadedGuest {
    /// The shared AOT instance all workers enter concurrently.
    instance: Arc<AotInstance>,
    /// Function index of the `__selium_guest_worker` export.
    worker_func: u32,
    /// The engine worker pool, created once the worker count is known.
    pool: Mutex<Option<WorkerPool>>,
    /// Worker count this guest was provisioned with.
    pub(crate) worker_count: usize,
}

impl MultithreadedGuest {
    /// AOT-compiles `module_bytes` and instantiates the shared instance with
    /// the runtime's `selium` host-import surface.
    pub(crate) fn load(
        runtime: &Runtime,
        process_id: selium_abi::ProcessId,
        module_bytes: &[u8],
    ) -> Result<Self> {
        let artifact = compile_artifact(module_bytes, &CompilerConfig::host())
            .map_err(|error| Error::Host(format!("AOT compilation failed: {error}")))?;
        let module = AotLoader::new().load(&artifact).map_err(map_wasm_error)?;
        let store = AotStore::shared();
        let imports = runtime.runtime_aot_imports(process_id);
        let instance =
            AotInstance::instantiate(&store, &module, &imports).map_err(map_wasm_error)?;
        let worker_func = instance
            .export_func_index(WORKER_ENTRY_EXPORT)
            .ok_or_else(|| {
                Error::Host(format!(
                    "multithreaded guest lacks the {WORKER_ENTRY_EXPORT} export"
                ))
            })?;
        Ok(Self {
            instance: Arc::new(instance),
            worker_func,
            pool: Mutex::new(None),
            worker_count: 0,
        })
    }

    /// Runs the entrypoint on the shared instance (pointer arguments are
    /// staged into the guest's linear memory first).
    pub(crate) fn run_entrypoint(
        &self,
        entrypoint: &str,
        arguments: &[SystemGuestArg],
    ) -> Result<Vec<WasmValue>> {
        let args = resolve_aot_entrypoint_arguments(&self.instance, arguments)?;
        self.instance
            .invoke_export_shared(entrypoint, &args)
            .map_err(|error| {
                // Surface the trap site: the engine maps the faulting PC to its
                // wasm function index and code offset.
                match self.instance.last_trap_site() {
                    Some((func, offset, _code)) => {
                        Error::Host(format!("{error} at wasm function {func}+{offset}"))
                    }
                    None => map_wasm_error(error),
                }
            })
    }

    /// Attaches a shared region into the guest's shared linear memory,
    /// mirroring the interpreter path's `WasmApplication::attach_shared_region`
    /// (the region's pages map top-down inside the same reservation, so they
    /// coexist with the bottom-up `memory.grow` appends). Safe to call while
    /// the worker pool is executing: the AOT instance's attach takes the
    /// memory and registry locks in the same order as every other engine
    /// path. Returns the page offset the guest addresses the region at.
    pub(crate) fn attach_shared_region(
        &self,
        region_id: SharedRegionId,
        prot: RegionProt,
        reader_slot: Option<u32>,
    ) -> wasmtiny::runtime::Result<u32> {
        self.instance
            .attach_shared_region(region_id, prot, reader_slot)
    }

    /// Detaches a shared region from the guest's shared linear memory.
    pub(crate) fn detach_shared_region(
        &self,
        region_id: SharedRegionId,
    ) -> wasmtiny::runtime::Result<()> {
        self.instance.detach_shared_region(region_id)
    }

    /// Returns the shared instance's engine metering snapshot: the executed
    /// instruction count and committed owned-memory pages. Because every worker
    /// enters the same instance, a single snapshot aggregates the whole pool
    /// into one per-process reading.
    pub(crate) fn stats(&self) -> wasmtiny::runtime::Result<wasmtiny::runtime::InstanceStats> {
        self.instance.stats()
    }

    /// Sets or resets the shared instance's execution budget (maximum metering
    /// units); `None` means unbounded. Because every worker charges the shared
    /// instance's meter, the budget caps the whole pool's per-window execution.
    pub(crate) fn set_execution_budget(
        &self,
        budget: Option<u64>,
    ) -> wasmtiny::runtime::Result<()> {
        self.instance.set_execution_budget(budget)
    }

    /// Provisions `count` dedicated OS worker threads through the engine pool,
    /// each entering the worker export with its worker id, plus the engine
    /// monitor that reports completion to [`finish_pool`].
    pub(crate) fn start_workers(
        &mut self,
        runtime: Runtime,
        process_id: selium_abi::ProcessId,
        count: usize,
    ) -> Result<()> {
        let runtime = runtime.background_handle();
        self.worker_count = count;

        let stop = Arc::new(SeliumStopSignal {
            runtime: runtime.clone(),
            process_id,
            worker_count: count,
        });
        let mut pool = WorkerPool::new(
            Arc::clone(&self.instance),
            self.worker_func,
            WorkerPoolConfig {
                worker_count: count,
                // Limitation: the budget is selected once, here, from a
                // scheduling-delay sample observed at provisioning — not at
                // stop delivery — so load arising between spawn and stop is
                // invisible to the starved-stop extension. Extending the
                // budget for stop-time load would require handing the engine a
                // budget at stop time rather than fixing it in the pool config.
                stop_budget: stop_budget_for_delay(observed_scheduling_delay()),
            },
            stop,
            |worker_id| vec![WasmValue::I32(worker_id as i32)],
            move |report| finish_pool(process_id, runtime.clone(), report),
        );
        pool.start()
            .map_err(|error| Error::Host(format!("worker pool start failed: {error}")))?;
        *self.pool.lock() = Some(pool);
        Ok(())
    }

    /// Signals the workers to return (ABI stop word + wake-word notify) and
    /// reaps the pool. Idempotent with the monitor's own reap: the pool claims
    /// the stop, and the completion callback sees `stopped` and leaves
    /// teardown to the runtime.
    ///
    /// If the pool does not join within [`STOP_BUDGET`], a worker is wedged —
    /// it trapped inside a critical section (leaving a lock held), or is
    /// blocked on a lock a faulted worker held, so it can never observe the
    /// stop. The engine detaches instead of joining, and this method records
    /// the wedge so the caller's teardown reclaims the process (Per-Worker
    /// Fault Isolation). The wedged threads hold an `Arc` to the shared
    /// instance (and its linear memory), so they leak bounded resources and
    /// cannot corrupt the reclaimed process.
    pub(crate) fn stop_and_join(&self, runtime: &Runtime, process_id: selium_abi::ProcessId) {
        let Some(pool) = self.pool.lock().take() else {
            return;
        };
        if pool.stop() == StopOutcome::Wedged {
            runtime
                .kernel
                .processes()
                .record_activity(selium_abi::ActivityEvent {
                    kind: selium_abi::ActivityKind::ProcessExited,
                    process_id: Some(process_id),
                    message: format!(
                        "multithreaded guest {process_id} worker pool wedged on stop; \
                         reclaimed without joining the remaining workers"
                    ),
                });
        }
    }
}

impl Runtime {
    /// Test/integration hook: the longest a pool stop can legitimately take
    /// on this host — the stop budget a pool selected at provisioning, at its
    /// extended value (a pool provisioned under scheduling delay is allowed
    /// the extended budget to join cleanly). A liveness bound on a stop in a
    /// test is expressed relative to this, not to a nominal-load literal, so
    /// a starved-but-clean stop under load is not misreported as a wedge.
    #[doc(hidden)]
    pub fn pool_stop_budget_ceiling(&self) -> Duration {
        STOP_BUDGET_UNDER_LOAD
    }
}

/// The pool's completion callback: classify whether the pool finished by
/// fault or normal exit and tear the process down (idempotent with the
/// runtime's stop path).
fn finish_pool(process_id: selium_abi::ProcessId, runtime: WeakRuntime, report: PoolReport) {
    if report.stopped {
        // The runtime's stop path claimed teardown and will reap.
        return;
    }
    let Some(runtime) = runtime.upgrade() else {
        return;
    };
    let guest_logs = runtime.drain_guest_log_messages(process_id);
    let message = match &report.fault {
        Some(fault) => format!(
            "multithreaded guest {process_id} worker trapped ({}); recent guest logs: {guest_logs:?}",
            describe_fault(fault)
        ),
        None => format!(
            "multithreaded guest {process_id} workers exited; recent guest logs: {guest_logs:?}"
        ),
    };
    runtime
        .kernel
        .processes()
        .record_activity(selium_abi::ActivityEvent {
            kind: selium_abi::ActivityKind::ProcessExited,
            process_id: Some(process_id),
            message,
        });
    drop(runtime.cleanup_failed_process(process_id));
}

/// Renders an engine worker fault as Selium's activity text.
///
/// Budget exhaustion is a distinct first-class outcome: the engine reports it
/// and the runtime owns the reap, so surface it rather than a raw trap site.
fn describe_fault(fault: &WorkerFault) -> String {
    if fault.trap_code == Some(TrapCode::ExecutionBudgetExceeded) {
        return "exhausted its CPU instruction budget".to_string();
    }
    match fault.trap_site {
        Some((function, offset)) => {
            format!("{} at wasm function {function}+{offset}", fault.message)
        }
        None => fault.message.clone(),
    }
}

/// Selium's stop policy for an engine worker pool: set the ABI stop word and
/// notify the guest wake word once per worker.
struct SeliumStopSignal {
    runtime: WeakRuntime,
    process_id: selium_abi::ProcessId,
    worker_count: usize,
}

impl StopSignal for SeliumStopSignal {
    fn signal(&self) {
        if let Some(runtime) = self.runtime.upgrade() {
            signal_stop(&runtime, self.process_id, self.worker_count);
        }
    }
}

/// Resolves structured [`SystemGuestArg`]s into the flattened `WasmValue`
/// slot list for an AOT instance. Pointer arguments have their payload copied
/// into the guest's linear memory first and become `(address, length)` slots.
fn resolve_aot_entrypoint_arguments(
    instance: &AotInstance,
    arguments: &[SystemGuestArg],
) -> Result<Vec<WasmValue>> {
    let mut encoded: Vec<Vec<u8>> = Vec::new();
    for argument in arguments {
        match argument {
            SystemGuestArg::Integer(value) => {
                encoded.push(encode_wasm_value(WasmValue::I64(*value as i64)));
            }
            SystemGuestArg::Pointer(payload) => {
                let address = write_aot_entrypoint_bytes(instance, payload)?;
                encoded.push(encode_wasm_value(WasmValue::I64(address as i64)));
                encoded.push(encode_wasm_value(WasmValue::I64(payload.len() as i64)));
            }
        }
    }
    decode_wasm_arguments(&encoded)
}

/// Signals a guest's worker pool to return (ABI stop word + wake-word bump)
/// without joining. Used when a pool cannot be fully provisioned: the workers
/// already started observe the stop and exit instead of parking forever on an
/// instance whose monitor will never join them.
fn signal_stop(runtime: &Runtime, process_id: selium_abi::ProcessId, worker_count: usize) {
    if let Some(mailbox) = runtime.mailbox(process_id) {
        signal_stop_once(&mailbox, process_id, worker_count);
    }
}

/// Delivers one stop signal to `mailbox`: sets the ABI stop word and notifies
/// the pool. Mailbox errors are logged rather than discarded — wake delivery
/// is best-effort, but a failure during isolation or teardown must not pass
/// unnoticed.
///
/// `set_stop` bumps the shared wake word, which covers a worker that has not
/// yet parked (its `wait32` returns on the value mismatch), but a wake-word
/// bump does not release an already-parked waiter: `memory.atomic.notify` is
/// the release. Each notify wakes exactly one waiter, so the signal notifies
/// once per worker — a single notify would leave the rest to the park timeout
/// even though the stop word is already set.
fn signal_stop_once(
    mailbox: &GuestMailbox,
    process_id: selium_abi::ProcessId,
    worker_count: usize,
) {
    if let Err(error) = mailbox.set_stop() {
        debug!(process_id, error = %error, "failed to set guest stop word");
    }
    for _ in 0..worker_count.max(1) {
        if let Err(error) = mailbox.notify_wake_word(1) {
            debug!(process_id, error = %error, "failed to notify guest wake word");
        }
    }
}

/// Grows the guest's linear memory and copies `bytes` into it, returning the
/// byte address the entrypoint should be handed as the pointer argument.
fn write_aot_entrypoint_bytes(instance: &AotInstance, bytes: &[u8]) -> Result<u64> {
    const WASM_PAGE_SIZE: u64 = 65536;
    let memory = instance.memory_handle(0).ok_or_else(|| {
        Error::Host("multithreaded guest does not expose a linear memory".to_string())
    })?;
    let mut memory = memory
        .lock()
        .map_err(|_lock_err| Error::Host("guest memory lock poisoned".to_string()))?;
    let old_bytes = u64::from(memory.size()) * WASM_PAGE_SIZE;
    let delta_pages = bytes.len().div_ceil(WASM_PAGE_SIZE as usize) as u32;
    if delta_pages > 0 {
        memory.grow(delta_pages).map_err(map_wasm_error)?;
    }
    if !bytes.is_empty() {
        memory
            .write(old_bytes as u32, bytes)
            .map_err(map_wasm_error)?;
    }
    Ok(old_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    // scenario: guest-worker-pool/dedicated-os-worker-threads/pool-size-honours-a-cpu-quota
    // scenario: guest-worker-pool/dedicated-os-worker-threads/pool-size-respects-the-core-bound
    #[test]
    fn worker_count_honours_a_cpu_quota() {
        assert_eq!(
            worker_count_from_quota(150_000, 100_000, 32),
            1,
            "a 1.5-CPU quota must not provision two workers"
        );
        assert_eq!(worker_count_from_quota(400_000, 100_000, 8), 4);
        assert_eq!(
            worker_count_from_quota(800_000, 100_000, 4),
            4,
            "the pool never exceeds the host's parallelism"
        );
        assert_eq!(
            worker_count_from_quota(50_000, 100_000, 32),
            1,
            "a sub-CPU quota still needs one worker to run the guest"
        );
    }

    // scenario: guest-worker-pool/dedicated-os-worker-threads/pool-size-honours-a-cpu-quota
    #[test]
    fn live_cpu_allowance_is_respected() {
        let allowance = default_worker_count();
        println!("default worker count: {allowance}");
        if let Some((quota, period)) = cgroup_cpu_quota() {
            let cap = (quota / period).max(1) as usize;
            println!("cgroup quota: {quota}/{period} => at most {cap}");
            assert!(
                allowance <= cap,
                "default worker count {allowance} exceeds the cgroup allowance {cap}"
            );
        }
    }

    // scenario: guest-worker-pool/starved-stops-are-not-wedges/starved-but-joined-pool-reports-a-clean-stop
    #[test]
    fn stop_budget_extends_under_scheduling_delay() {
        assert_eq!(
            stop_budget_for_delay(Duration::from_millis(1)),
            STOP_BUDGET,
            "an unloaded host uses the nominal budget"
        );
        assert_eq!(
            stop_budget_for_delay(Duration::from_millis(100)),
            STOP_BUDGET_UNDER_LOAD,
            "a loaded host extends the budget so a starved join is not a wedge"
        );
    }
}

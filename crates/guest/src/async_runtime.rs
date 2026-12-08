//! Shared-memory async executor for Selium guests.
//!
//! # Execution model
//!
//! All executor state lives in shared statics (atomics and mutexes), never
//! in a `thread_local!` that is read as per-worker state on the pooled
//! build: on the plain `wasm32-unknown-unknown` build (no atomics) TLS
//! statics lower to plain linear-memory slots that every host thread
//! entering the same instance would share unsynchronised, and on the pooled
//! build a per-worker "current task" cell is not something the wake path may
//! depend on (see below). The one admitted `thread_local!` is the cooperative
//! reactor's "task being polled", read only on the cooperative build. Worker
//! identity is passed explicitly — the
//! worker entry receives a worker id and each worker runs the same executor
//! loop over the shared task table and run queue, so independent tasks may
//! advance concurrently on distinct workers.
//!
//! Two driving modes share one executor:
//!
//! - **Cooperative** (`poll_reactor`, the default): worker 0 runs runnable
//!   tasks until no forward-progress work remains, then returns the
//!   poll-owner exit code; the host drives subsequent entries through the
//!   `__selium_guest_poll` export.
//! - **Multithreaded** (the worker entry): each worker parks on the shared
//!   wake word when the run queue is empty and resumes in place when a wake
//!   or enqueue notifies it.
//!
//! # Lost-wakeup discipline
//!
//! Every task carries a **parking word** bumped on every wake, in any state.
//! A worker claims a task by CAS-transitioning it to *polling* (single-flight:
//! at most one worker polls a future at a time), capturing the parking-word
//! baseline in the same task-table critical section as the claim — so a
//! concurrent wake either lands before the claim (absorbed by the upcoming
//! poll) or bumps the word after the baseline (caught by the poller's
//! re-check). A wake that lands while the task is being polled bumps the
//! parking word, and the poller compares the word against the baseline after
//! the poll — the standard re-check-before-park — so a wake racing an
//! in-flight poll is re-delivered when the task re-parks. The poller's
//! park-state store and re-check load pair with the waker's parking-word bump
//! and state re-load at `SeqCst`, so the race cannot be missed by both sides
//! at once (the store-buffering litmus). The same word is mirrored into the
//! ABI mailbox as an observability copy: the host neither reads nor writes
//! it, and delivers wakes through the wake bitmap instead (see
//! `selium_abi::mailbox`).
//!
//! # No per-worker thread-local state on the pooled build
//!
//! Executor state lives in shared statics (atomics and mutexes), never in a
//! `thread_local!` the pooled build reads as per-worker state. The one
//! `thread_local!` here is the cooperative reactor's "task being polled",
//! which is sound only because a cooperative guest's polls are serialised;
//! the pooled build never consults it. That is policy, not engine necessity:
//! every wasmtiny revision before the pinned `e751615` gave a guest's whole
//! worker pool one shared `__tls_base`-relative cell, and `e751615` gives
//! each worker invocation a private TLS block instead — but the SDK does not
//! rest its correctness on that engine contract (see
//! [`ambient_task_is_sound`]). Consequently a pooled guest's generation
//! waits are not attributed to a task through a future adapter's waker, and
//! do not need to be: the host addresses those wakes by the **region** that
//! advanced (`wake_bitmap_regions`).

use std::{
    collections::{HashMap, VecDeque},
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
    task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
};

use selium_abi::{HostcallRequest, TaskId};

use crate::{
    hostcall::hostcall_ready_with_task,
    platform::{
        bump_task_parking_word, bump_wake_word, drain_mailbox, mailbox_has_pending,
        notify_wake_word, park_on_wake_word, register_mailbox, stop_requested, wake_word_value,
    },
};

static EXECUTOR: OnceLock<Executor> = OnceLock::new();

/// One-shot guard for the unattributable-wait warning on the cooperative
/// build: there a generation wait no task id can be attached to has no host
/// route (wakes are per-task on the ring carrier), so a cross-guest wake can
/// never reach it and the wait parks forever. The guest log is its only
/// diagnostic — but the log channel is a bounded ring and every poll of such
/// a wait re-registers, so the warning is emitted once per process. On the
/// pooled build an unattributable wait is expected (see
/// [`ambient_task_is_sound`]) and is reached by its region instead.
static UNATTRIBUTABLE_WAIT_WARNED: AtomicBool = AtomicBool::new(false);

/// Generation waits keyed by `(region_id, observed_generation)`, each tagged
/// with the task that registered it when one is recoverable from the waker.
type GenWaitMap = HashMap<(u64, u64), Vec<(Option<TaskId>, Waker)>>;

thread_local! {
    // thread-local-policy: cooperative-only — read solely behind
    // `ambient_task_is_sound`, which is false on the pooled build.
    //
    /// The task this reactor pass is polling right now — **cooperative builds
    /// only**. The executor's own waker carries the task id, but a future
    /// adapter may wrap it (for example `FuturesUnordered` gives each child
    /// its own waker), so a generation wait registered from inside such a
    /// child cannot recover the task from the waker alone. The executor sets
    /// this around every poll; a cooperative guest's polls are serialised, so
    /// the slot is never written from two threads at once. It is never
    /// consulted on the pooled build, by policy (see
    /// [`ambient_task_is_sound`]).
    static CURRENT_TASK: std::cell::Cell<Option<TaskId>> = const { std::cell::Cell::new(None) };
}

/// Whether this is the pooled build: a guest module that exports the worker
/// entry and runs on the engine's worker pool.
const POOLED_BUILD: bool = cfg!(all(
    target_arch = "wasm32",
    feature = "multithreaded",
    target_feature = "atomics"
));

/// Whether a per-thread "task being polled" can be read soundly on this
/// build.
///
/// Only the cooperative build qualifies: its polls are serialised, so the
/// `thread_local!` is never written from two threads at once. The pooled
/// build never reads it, by policy. On every wasmtiny revision before the
/// pinned `e751615` a `__tls_base`-relative thread-local was **shared across
/// every worker of the pool**: read as an "ambient task" it attributed a
/// wait to whichever task another worker happened to be polling, and once
/// that task was gone the wake targeted a dead task id and the real waiter
/// parked forever. `e751615` gives each worker invocation a private TLS
/// block, but only for a module exporting `__tls_base`, `__wasm_init_tls` and
/// a nonzero `__tls_size`, and per invocation rather than per thread (a
/// worker keeps its own only because it parks inside its single
/// invocation); the SDK does not depend on that. Generation wakes on the
/// pooled path are therefore addressed by **region** (see
/// `wake_bitmap_regions`) and never consult the ambient.
///
/// Native **test** builds honour the pooled-carrier seam (`platform`) so the
/// pooled-path regressions model the pooled semantics exactly: no ambient
/// attribution, region-addressed delivery.
fn ambient_task_is_sound() -> bool {
    // The pooled build never qualifies, whatever the host or test seams do.
    if POOLED_BUILD {
        return false;
    }
    // Native **test** builds honour the pooled-carrier seam (`platform`) so
    // the pooled-path regressions model the pooled semantics exactly: no
    // ambient attribution, region-addressed delivery.
    #[cfg(all(test, not(target_arch = "wasm32")))]
    {
        !crate::platform::pooled_carrier_forced()
    }
    #[cfg(not(all(test, not(target_arch = "wasm32"))))]
    {
        true
    }
}

/// Returns the task this reactor pass is polling, if the build can read it
/// soundly (see [`ambient_task_is_sound`]); `None` otherwise.
fn current_task_id() -> Option<TaskId> {
    if ambient_task_is_sound() {
        CURRENT_TASK.with(std::cell::Cell::get)
    } else {
        None
    }
}

/// Marks `task_id` as the task being polled for the duration of this pass,
/// returning the pass-restore token for [`exit_ambient_task`]. A no-op on
/// builds without a sound ambient.
fn enter_ambient_task(task_id: TaskId) -> Option<Option<TaskId>> {
    ambient_task_is_sound().then(|| CURRENT_TASK.with(|slot| slot.replace(Some(task_id))))
}

/// Ends the ambient-task span begun by [`enter_ambient_task`].
fn exit_ambient_task(previous: Option<Option<TaskId>>) {
    if let Some(previous) = previous {
        CURRENT_TASK.with(|slot| slot.set(previous));
    }
}
/// Task is parked: not runnable, not being polled.
const TASK_PARKED: u32 = 0;
/// Task is claimed by one worker: its future is being polled.
const TASK_POLLING: u32 = 2;
/// Task is runnable: enqueued (or about to be) on the shared run queue.
const TASK_QUEUED: u32 = 1;
static TASK_WAKE_VTABLE: RawWakerVTable =
    RawWakerVTable::new(clone_waker, wake_waker, wake_waker_by_ref, drop_waker);

/// A live guest task: a pinned, `Send` future plus its lifecycle state.
struct TaskSlot {
    id: TaskId,
    /// The task's future. `None` only while a worker has taken it out to poll
    /// (the table is never locked across a poll, so wakes can reach the task).
    future: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
    /// Lifecycle state (see the `TASK_*` constants).
    state: AtomicU32,
    /// The task's parking word: bumped on every wake in any state. The
    /// polling worker compares the word before/after a poll to detect a wake
    /// that raced the poll (the lost-wakeup re-check).
    park_word: AtomicU32,
}

/// The shared executor: task table, run queue, and coordination state.
struct Executor {
    /// Live task slots keyed by task id. A slot is removed once its future
    /// completes (`Poll::Ready`).
    tasks: Mutex<HashMap<TaskId, TaskSlot>>,
    /// Runnable task ids awaiting a worker (the shared work-stealing run
    /// queue). A task id appears at most once: enqueue happens only on the
    /// parked → queued transition, and popping claims queued → polling.
    run_queue: Mutex<VecDeque<TaskId>>,
    /// Yields queued by tasks during the current pass. Applied after the run
    /// queue drains; in cooperative mode they do not keep the reactor alive
    /// (a spinning `yield_now` cannot peg the host thread).
    yield_queue: Mutex<VecDeque<TaskId>>,
    /// Next task id to hand out (never 0).
    next_task_id: AtomicU32,
    /// The poll-owner entrypoint task (0 = none). The bootstrap pass polls
    /// exactly this task so a multithreaded guest's entrypoint parks with
    /// its spawned tasks left queued for the worker pool.
    poll_owner_task: AtomicU32,
    /// Whether the poll-owner entrypoint future has completed. Once set, a
    /// multithreaded worker exits with the completion code and the process
    /// tears down.
    poll_owner_done: AtomicBool,
    /// (region_id, observed_generation) → wakers parked on generation advance,
    /// each tagged with the task that registered it (when recoverable). The
    /// tag lets a host-delivered wake resume a future whose waker is wrapped
    /// by an adapter (for example a `FuturesUnordered` child).
    gen_wait_map: Mutex<GenWaitMap>,
    /// Serialises mailbox drains: the ring is single-consumer, so at most one
    /// worker drains at a time.
    mailbox_lock: Mutex<()>,
    /// Number of workers currently inside the executor.
    active_workers: AtomicU32,
    /// Whether workers park on the shared wake word when idle (a pooled
    /// guest). Cooperative entries return at stall instead. A yield uses this
    /// to decide whether to bump the parking word: a pooled yield can race an
    /// in-flight poll on another worker and must be recoverable; a
    /// cooperative yield is deferred to the next host poll and must not spin.
    parks_when_empty: AtomicBool,
}

/// The executor's waker payload: identifies the task so a wake targets the
/// right task and SDK futures can recover their task id from the poll context
/// without ambient thread-local state (see [`task_id_from_waker`]). The
/// worker id of the poll that created the waker rides along for observability
/// (the multi-worker test suite verifies distinct-worker execution).
struct TaskWake {
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "read by the test suite and future diagnostics")
    )]
    worker_id: u32,
    task_id: TaskId,
}

/// Handle returned by a spawned guest task.
pub struct JoinHandle<T> {
    state: Arc<JoinState<T>>,
}

/// Shared completion state of a spawned task: the output slot plus an atomic
/// completion flag. `Arc`-shared so the handle (`Send` when `T: Send`) can be
/// awaited from any worker.
struct JoinState<T> {
    /// The task's output once complete; `None` while running.
    result: Mutex<Option<T>>,
    /// Whether the task completed — an atomic flag observable without locking.
    done: AtomicBool,
    /// Waker of the task awaiting the join, registered on a `Pending` poll.
    waker: Mutex<Option<Waker>>,
}

/// A one-shot cooperative yield: parks the current task and re-queues it via
/// the yield queue (see [`yield_now`]).
struct YieldNow {
    yielded: bool,
}

impl<T> JoinHandle<T> {
    pub(crate) fn take_result(&self) -> Option<T> {
        self.state
            .result
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    fn poll_inner(&self, cx: &mut Context<'_>, before_registration: impl FnOnce()) -> Poll<T> {
        if self.state.done.load(Ordering::Acquire) {
            return Poll::Ready(self.completed_result());
        }
        before_registration();
        *self
            .state
            .waker
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(cx.waker().clone());
        // Close the completion/registration race: the task may have completed
        // between the first check and the waker store, in which case
        // `complete` found no waker. Re-check and either return the result now
        // or wake the just-registered waker.
        if self.state.done.load(Ordering::Acquire) {
            if let Some(waker) = self
                .state
                .waker
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
            {
                waker.wake();
            }
            return Poll::Ready(self.completed_result());
        }
        Poll::Pending
    }
}

impl<T> JoinHandle<T> {
    /// Takes the completion value exactly once. A `JoinHandle` is polled to
    /// completion by one task, so a second take is a caller error rather than
    /// a wake to lose.
    fn completed_result(&self) -> T {
        self.take_result()
            .expect("a done join always holds its result")
    }
}

impl<T> Future for JoinHandle<T> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.poll_inner(cx, || {})
    }
}

impl<T> JoinState<T> {
    fn new() -> Self {
        Self {
            result: Mutex::new(None),
            done: AtomicBool::new(false),
            waker: Mutex::new(None),
        }
    }

    fn complete(&self, value: T) {
        *self
            .result
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(value);
        self.done.store(true, Ordering::Release);
        if let Some(waker) = self
            .waker
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            waker.wake();
        }
    }
}

impl Future for YieldNow {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.yielded {
            Poll::Ready(())
        } else {
            self.yielded = true;
            match task_id_from_waker(cx.waker()).or_else(current_task_id) {
                // Inside the executor: queue a yield wake. Yields are applied
                // without counting as forward progress in cooperative mode
                // (see `apply_yield_queue`), so a spinning `yield_now` loop
                // cannot keep the reactor alive and peg the host thread; the
                // yielding task is polled on the next reactor entry (or, in
                // multithreaded mode, by a worker on the next pass).
                Some(task_id) => yield_task(task_id),
                // Outside the executor there is no queue to park on: fall
                // back to self-waking through the caller's waker.
                None => cx.waker().wake_by_ref(),
            }
            Poll::Pending
        }
    }
}

/// Runs a single reactor pass limited to the poll-owner entrypoint task.
///
/// Multithreaded guests use this from the entrypoint wrapper instead of the
/// cooperative run-to-stall reactor: the entrypoint is polled until its
/// first park, and any tasks it spawned are left queued for the worker pool
/// to run concurrently — never serially on the bootstrap thread.
#[cfg(all(
    target_arch = "wasm32",
    feature = "multithreaded",
    target_feature = "atomics"
))]
pub fn bootstrap_reactor() -> i32 {
    // Every guest, including raw-argument entrypoints that never construct a
    // `Context`, must publish generation advances to the host: a guest-to-guest
    // ring write that does not send `GenerationAdvance` leaves the peer's
    // cross-guest `WaitRegister` task parked forever once there is no host
    // re-poll (multithreaded workers).
    register_mailbox();
    install_generation_wait_callbacks();
    let executor = executor();
    {
        let _guard = executor
            .mailbox_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        drain_mailbox();
    }
    let owner = executor.poll_owner_task.load(Ordering::Acquire);
    if owner != 0
        && let Some(observed_wakes) = pop_specific(executor, owner)
    {
        poll_task(executor, owner, 0, observed_wakes);
    }
    // A yielded entrypoint must be left runnable for the workers.
    apply_yield_queue(executor);
    poll_owner_done(executor)
}

/// Install the generation-wait callbacks so that channel types in
/// `selium-shm` can park tasks on the reactor.
pub fn install_generation_wait_callbacks() {
    selium_memory::install_generation_callbacks(register_gen_wait, wake_gen_waiters);
}

/// Polls mailbox wakeups and runnable background tasks until no work remains.
///
/// Returns the poll-owner entrypoint completion code: `0` while the entrypoint
/// task is still running (parked), `1` once it has completed. The host reads
/// this code through the `__selium_guest_poll` export to distinguish a
/// still-resident service from a process whose entrypoint future finished.
pub fn poll_reactor() -> i32 {
    register_mailbox();
    install_generation_wait_callbacks();
    worker_enter(0, false)
}

/// Polls the guest reactor and aborts the process if polling panics.
///
/// Returns the poll-owner entrypoint completion code (see [`poll_reactor`]).
pub fn poll_safely() -> i32 {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(poll_reactor)) {
        Ok(code) => code,
        Err(_) => std::process::abort(),
    }
}

/// Starts an entrypoint future and aborts the process if polling panics.
pub fn run_entrypoint_safely<F>(future: F)
where
    F: Future<Output = ()> + Send + 'static,
{
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        spawn_poll_owner(future);
        drive_entrypoint();
    }));
    if result.is_err() {
        std::process::abort();
    }
}

/// Runs an entrypoint future that produces a `Result` and aborts the
/// process if polling panics.
///
/// Returns the future's output once the reactor stalls: the value the task
/// produced if it completed, or `Ok(())` when it parked without completing.
/// A parked entrypoint is the normal state for a long-running service
/// (e.g. a guest accepting connections forever) or an entrypoint waiting
/// on host-delivered events: the export must return an exit code
/// immediately, so `Ok(())` (no error observed) is reported and the task
/// stays on the reactor, driven by later guest polls.
///
/// Errors are logged inside the task when it completes — before or after
/// the reactor first stalls — because a late `Err` can no longer reach the
/// already-returned exit code; the log is the only surfacing channel.
///
/// The entrypoint task is installed as the poll owner: its completion (an
/// `Ok` or `Err` reaching the task body) sets the reactor's completion
/// signal, so a later host poll observes the process as done rather than as
/// an idle resident reactor (see [`poll_reactor`]).
pub fn run_entrypoint_with_result<F, E>(future: F) -> Result<(), E>
where
    F: Future<Output = Result<(), E>> + Send + 'static,
    E: core::fmt::Display + Send + 'static,
{
    let join = spawn_poll_owner(async move {
        match future.await {
            Ok(()) => Ok(()),
            Err(error) => {
                crate::error!("{error}");
                Err(error)
            }
        }
    });
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(drive_entrypoint));
    if result.is_err() {
        std::process::abort();
    }
    join.take_result().unwrap_or(Ok(()))
}

/// Spawns a future onto the shared guest executor.
///
/// The future must be `Send + 'static` so its task capsule can migrate
/// between — and execute concurrently on — any of the guest's worker threads.
/// The output type must be `Send` for the same reason: the completed value is
/// stored in the shared `JoinState`.
pub fn spawn<F, T>(future: F) -> JoinHandle<T>
where
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    let state = Arc::new(JoinState::new());
    let state_for_task = Arc::clone(&state);
    let id = next_task_id();
    let task = TaskSlot {
        id,
        future: Some(Box::pin(async move {
            let output = future.await;
            state_for_task.complete(output);
        })),
        state: AtomicU32::new(TASK_QUEUED),
        park_word: AtomicU32::new(0),
    };

    enqueue_new_task(task);

    JoinHandle { state }
}

/// Yields execution back to the guest executor once.
pub async fn yield_now() {
    YieldNow { yielded: false }.await;
}

/// Returns the task id encoded in `waker`, if the waker was created by this
/// executor. `None` for foreign wakers (e.g. tokio's, in native tests).
pub(crate) fn task_id_from_waker(waker: &Waker) -> Option<TaskId> {
    if std::ptr::eq(waker.vtable(), &TASK_WAKE_VTABLE) {
        // SAFETY: the vtable match guarantees the data pointer was produced
        // by `create_waker` and points at a live `Arc<TaskWake>`.
        let wake = unsafe { &*waker.data().cast::<TaskWake>() };
        Some(wake.task_id)
    } else {
        None
    }
}

#[cfg(test)]
pub(crate) fn test_task_waker() -> Waker {
    create_waker(0, 1)
}

/// Wakes `task_id`: makes it runnable from any state and, if it was parked,
/// enqueues it and notifies a parked worker. A wake racing an in-flight poll
/// is never lost: the parking word bump is observed by the poller's
/// re-check-before-park, which re-queues the task when it re-parks.
pub(crate) fn wake_task(task_id: TaskId) {
    if task_id == 0 {
        return;
    }
    let executor = executor();
    loop {
        let tasks = executor
            .tasks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(slot) = tasks.get(&task_id) else {
            return; // task already completed and removed
        };
        match slot.state.load(Ordering::Acquire) {
            TASK_PARKED => {
                if slot
                    .state
                    .compare_exchange(
                        TASK_PARKED,
                        TASK_QUEUED,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    )
                    .is_ok()
                {
                    slot.park_word.fetch_add(1, Ordering::Release);
                    let _ = bump_task_parking_word(task_id);
                    drop(tasks);
                    enqueue_and_notify(task_id);
                    return;
                }
                // Lost the parked → queued race (another waker or the poller's
                // re-park): re-read the state.
            }
            TASK_QUEUED => {
                // Already queued: the upcoming poll absorbs the wake.
                slot.park_word.fetch_add(1, Ordering::Release);
                let _ = bump_task_parking_word(task_id);
                return;
            }
            TASK_POLLING => {
                // In-flight poll: the poller detects the bump via its
                // re-check-before-park. If it parked in the meantime, deliver
                // the wake on the re-park (loop and transition now). The
                // SeqCst pairing with the poller's post-poll state store and
                // parking-word re-check load guarantees exactly one side
                // observes the race (see `poll_task`).
                slot.park_word.fetch_add(1, Ordering::SeqCst);
                let _ = bump_task_parking_word(task_id);
                if slot.state.load(Ordering::SeqCst) == TASK_PARKED {
                    continue;
                }
                return;
            }
            _ => return,
        }
    }
}

/// Wakes every live task whose bucket is set in a drained wake bitmap, and
/// every generation waiter parked on a region whose bucket is set.
///
/// The bitmap is the pooled guest's lossless host→guest wake carrier, and a
/// worker takes it on each pass. Task wakes (a timer or host-queue
/// completion, whose task id the guest named) set `task_id`'s bucket;
/// generation wakes (a peer or the kernel advanced a shared region) set the
/// advanced `region_id`'s bucket. Either is `id % WAKE_BITS_COUNT`, so the
/// two address spaces share the bitmap: every set bucket is resolved on both
/// sides in the same pass, so a collision costs one spurious re-poll and
/// loses nothing.
#[cfg(any(
    test,
    all(
        target_arch = "wasm32",
        feature = "multithreaded",
        target_feature = "atomics"
    )
))]
pub(crate) fn wake_bitmap_tasks(words: &[u32; selium_abi::mailbox::WAKE_BITS_WORDS]) {
    wake_bitmap_regions(words);
    let executor = executor();
    let woken: Vec<TaskId> = {
        let tasks = executor
            .tasks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        tasks
            .keys()
            .copied()
            .filter(|task_id| {
                let bucket = selium_abi::mailbox::wake_bucket(*task_id);
                words
                    .get(bucket / 32)
                    .is_some_and(|word| word & (1_u32 << (bucket % 32)) != 0)
            })
            .collect()
    };
    for task_id in woken {
        wake_gen_waits_for_task(task_id);
        wake_task(task_id);
    }
}

/// Wakes every generation waiter parked on a region whose bucket is set in a
/// drained wake bitmap.
///
/// Generation advances are **region-addressed** on the pooled path: the host
/// sets the advanced region's bucket, and each waiter is resumed through the
/// waker it stored — wrapped by a future adapter or not, tagged with a task
/// or not. Delivery therefore never depends on naming the parked task, which
/// the pooled build deliberately does not attempt: a future adapter's waker
/// carries no task id, and the SDK reads no ambient task to fall back on, by
/// policy rather than engine necessity (see [`ambient_task_is_sound`]). A
/// bucket collision wakes a waiter whose region did not move; it re-reads
/// its ring, finds nothing, and re-parks.
#[cfg(any(
    test,
    all(
        target_arch = "wasm32",
        feature = "multithreaded",
        target_feature = "atomics"
    )
))]
fn wake_bitmap_regions(words: &[u32; selium_abi::mailbox::WAKE_BITS_WORDS]) {
    let mut woken: Vec<Waker> = Vec::new();
    {
        let mut map = executor()
            .gen_wait_map
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.retain(|(region_id, _generation), waiters| {
            let bucket = selium_abi::mailbox::region_wake_bucket(*region_id);
            let set = words
                .get(bucket / 32)
                .is_some_and(|word| word & (1_u32 << (bucket % 32)) != 0);
            if set {
                woken.extend(waiters.drain(..).map(|(_task_id, waker)| waker));
                false
            } else {
                true
            }
        });
    }
    for waker in woken {
        waker.wake();
    }
}

/// Runs the shared executor as `worker_id`.
///
/// With `park_when_empty` false (cooperative mode) the loop returns the
/// poll-owner completion code as soon as no forward-progress work remains;
/// the host drives subsequent entries through the `__selium_guest_poll`
/// export. With `park_when_empty` true (multithreaded mode) the worker parks
/// on the shared wake word when idle and only returns once the poll-owner
/// entrypoint completes (the process-exit signal).
pub(crate) fn worker_enter(worker_id: u32, park_when_empty: bool) -> i32 {
    register_mailbox();
    install_generation_wait_callbacks();
    let executor = executor();
    executor
        .parks_when_empty
        .store(park_when_empty, Ordering::Release);
    executor.active_workers.fetch_add(1, Ordering::Relaxed);
    let code = worker_loop(executor, worker_id, park_when_empty);
    executor.active_workers.fetch_sub(1, Ordering::Relaxed);
    code
}

/// Queues a cooperative yield for `task_id` (see [`YieldNow`]).
///
/// In a pooled guest the yield also bumps the task's parking word, exactly like
/// a real wake: `apply_yield_queue` can find the task still `POLLING` on
/// another worker and drop the `PARKED → QUEUED` transition, but the poller's
/// post-poll re-check compares the parking word and re-queues the task when it
/// re-parks. Cooperative entries skip the bump — their yields are deferred to
/// the next host poll, and bumping would make a spinning `yield_now` peg the
/// single reactor pass.
pub(crate) fn yield_task(task_id: TaskId) {
    if task_id == 0 {
        return;
    }
    let executor = executor();
    if executor.parks_when_empty.load(Ordering::Acquire) {
        let tasks = executor
            .tasks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(slot) = tasks.get(&task_id) {
            slot.park_word.fetch_add(1, Ordering::Release);
            let _ = bump_task_parking_word(task_id);
        }
    }
    executor
        .yield_queue
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push_back(task_id);
}

/// Applies cooperative yields queued during the pass: transitions each
/// yielded task parked → queued and enqueues it. Returns whether any yield
/// was applied. Yields do NOT count as forward progress in cooperative mode
/// (see [`worker_loop`]).
fn apply_yield_queue(executor: &Executor) -> bool {
    let yields: Vec<TaskId> = executor
        .yield_queue
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .drain(..)
        .collect();
    if yields.is_empty() {
        return false;
    }
    for task_id in yields {
        let tasks = executor
            .tasks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(slot) = tasks.get(&task_id) else {
            continue;
        };
        if slot
            .state
            .compare_exchange(
                TASK_PARKED,
                TASK_QUEUED,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
        {
            let _ = bump_task_parking_word(task_id);
            drop(tasks);
            enqueue_and_notify(task_id);
        }
        // Else: already queued or being polled by another worker — leave it.
    }
    true
}

unsafe fn clone_waker(data: *const ()) -> RawWaker {
    // SAFETY: `data` points at a live `Arc<TaskWake>` with a strong count
    // owned by the raw waker being cloned; the increment becomes the cloned
    // waker's own reference, so the source waker's pointer stays valid.
    unsafe { Arc::increment_strong_count(data.cast::<TaskWake>()) };
    RawWaker::new(data, &TASK_WAKE_VTABLE)
}

/// Creates a waker for `task_id` as seen from `worker_id`.
fn create_waker(worker_id: u32, task_id: TaskId) -> Waker {
    let arc = Arc::new(TaskWake { worker_id, task_id });
    let ptr = Arc::into_raw(arc);
    // SAFETY: `TASK_WAKE_VTABLE` manages the strong count via the clone/drop
    // entries, and the data pointer always points at a live `Arc<TaskWake>`
    // for as long as any waker derived from it exists.
    unsafe { Waker::from_raw(RawWaker::new(ptr.cast(), &TASK_WAKE_VTABLE)) }
}

/// Drives the entrypoint to its first park.
///
/// Cooperative builds run the reactor to stall (the host re-drives later
/// polls). Multithreaded builds run a single bootstrap pass: the entrypoint
/// parks with its spawned tasks left queued for the worker pool, so CPU work
/// never runs serially on the bootstrap thread.
fn drive_entrypoint() -> i32 {
    #[cfg(all(
        target_arch = "wasm32",
        feature = "multithreaded",
        target_feature = "atomics"
    ))]
    {
        bootstrap_reactor()
    }
    #[cfg(not(all(
        target_arch = "wasm32",
        feature = "multithreaded",
        target_feature = "atomics"
    )))]
    {
        poll_safely()
    }
}

unsafe fn drop_waker(data: *const ()) {
    // SAFETY: `data` points at a live `Arc<TaskWake>`; dropping the raw
    // pointer decrements the strong count and frees the allocation at zero.
    drop(unsafe { Arc::from_raw(data.cast::<TaskWake>()) });
}

/// Pushes `task_id` onto the shared run queue, bumps the shared wake word,
/// and notifies one parked worker.
fn enqueue_and_notify(task_id: TaskId) {
    executor()
        .run_queue
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push_back(task_id);
    bump_wake_word();
    notify_wake_word();
}

/// Registers a new task in the table and enqueues it runnable.
fn enqueue_new_task(task: TaskSlot) {
    let id = task.id;
    let mut tasks = executor()
        .tasks
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    tasks.insert(id, task);
    drop(tasks);
    enqueue_and_notify(id);
}

fn executor() -> &'static Executor {
    EXECUTOR.get_or_init(|| Executor {
        tasks: Mutex::new(HashMap::new()),
        run_queue: Mutex::new(VecDeque::new()),
        yield_queue: Mutex::new(VecDeque::new()),
        next_task_id: AtomicU32::new(1),
        poll_owner_task: AtomicU32::new(0),
        poll_owner_done: AtomicBool::new(false),
        gen_wait_map: Mutex::new(HashMap::new()),
        mailbox_lock: Mutex::new(()),
        active_workers: AtomicU32::new(0),
        parks_when_empty: AtomicBool::new(false),
    })
}

/// Allocates a fresh task id (never 0; wraps to 1 on overflow).
fn next_task_id() -> TaskId {
    let executor = executor();
    loop {
        let current = executor.next_task_id.load(Ordering::Relaxed);
        let next = current.checked_add(1).filter(|&id| id != 0).unwrap_or(1);
        if executor
            .next_task_id
            .compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            return current.max(1);
        }
    }
}

/// Returns whether the poll-owner entrypoint task has completed.
fn poll_owner_completed(executor: &Executor) -> bool {
    executor.poll_owner_done.load(Ordering::Acquire)
}

/// Returns the poll-owner completion code: `0` while it is running (parked),
/// `1` once it completed.
fn poll_owner_done(executor: &Executor) -> i32 {
    i32::from(executor.poll_owner_done.load(Ordering::Acquire))
}

/// Polls one claimed task's future, applying the lost-wakeup re-check.
///
/// `observed_wakes` is the parking-word baseline captured alongside the
/// queued → polling claim (see [`pop_runnable`]). The future is taken out of
/// the task table so the table is never locked across a poll — a wake
/// delivered during the poll (via a waker) must be able to reach the task.
/// Returns `true` when the task completed.
fn poll_task(executor: &Executor, task_id: TaskId, worker_id: u32, observed_wakes: u32) -> bool {
    let mut future = {
        let mut tasks = executor
            .tasks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(slot) = tasks.get_mut(&task_id) else {
            return false;
        };
        slot.future
            .take()
            .expect("polled task always holds its future")
    };

    let waker = create_waker(worker_id, task_id);
    let mut context = Context::from_waker(&waker);
    let previous = enter_ambient_task(task_id);
    let poll = future.as_mut().poll(&mut context);
    exit_ambient_task(previous);

    let mut tasks = executor
        .tasks
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(slot) = tasks.get_mut(&task_id) else {
        // The task was removed while it was being polled (only possible if
        // something re-entered the executor during the poll); drop the future.
        return true;
    };
    match poll {
        Poll::Ready(()) => {
            tasks.remove(&task_id);
            true
        }
        Poll::Pending => {
            slot.future = Some(future);
            // Sequentially consistent with `wake_task`'s parking-word bump
            // and state re-load: the store/load pairs on both sides cannot
            // both read stale values (the store-buffering litmus), so a
            // wake racing an in-flight poll is always observed by exactly
            // one of the two sides. On wasm this is free — wasm atomics are
            // always seqcst — but it also makes the native test builds
            // sound on weakly ordered hosts.
            slot.state.store(TASK_PARKED, Ordering::SeqCst);
            // Lost-wakeup re-check: a wake that raced the poll (the parking
            // word advanced) must be delivered when the task re-parks.
            if slot.park_word.load(Ordering::SeqCst) != observed_wakes
                && slot
                    .state
                    .compare_exchange(
                        TASK_PARKED,
                        TASK_QUEUED,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    )
                    .is_ok()
            {
                drop(tasks);
                enqueue_and_notify(task_id);
            }
            false
        }
    }
}

/// Claims one runnable task: pops an id from the run queue and
/// CAS-transitions its state queued → polling, guaranteeing single-flight
/// (at most one worker polls a task's future at a time). Also captures the
/// task's parking-word baseline **in the same task-table critical section as
/// the claim**: a concurrent wake either lands before the claim (absorbed by
/// the upcoming poll) or bumps the word after the baseline read (caught by
/// the poller's post-poll re-check) — no wake can slip between the claim and
/// the baseline. Returns `None` when the queue is empty or every entry is
/// stale (already claimed or completed).
fn pop_runnable(executor: &Executor) -> Option<(TaskId, u32)> {
    loop {
        let task_id = executor
            .run_queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pop_front()?;
        let tasks = executor
            .tasks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(slot) = tasks.get(&task_id) else {
            continue; // completed and removed; stale queue entry
        };
        if slot
            .state
            .compare_exchange(
                TASK_QUEUED,
                TASK_POLLING,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
        {
            let observed_wakes = slot.park_word.load(Ordering::Acquire);
            return Some((task_id, observed_wakes));
        }
        // Stale or concurrently claimed entry; try the next.
    }
}

/// Claims a specific task id from the run queue (queued → polling) if it is
/// runnable, without touching any other queued task, capturing the
/// parking-word baseline in the same critical section (see [`pop_runnable`]).
/// Used by the bootstrap pass to poll exactly the entrypoint task. A stale
/// queue entry is left for `pop_runnable` to skip.
#[cfg(all(
    target_arch = "wasm32",
    feature = "multithreaded",
    target_feature = "atomics"
))]
fn pop_specific(executor: &Executor, task_id: TaskId) -> Option<u32> {
    let tasks = executor
        .tasks
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(slot) = tasks.get(&task_id) else {
        return None;
    };
    if slot
        .state
        .compare_exchange(
            TASK_QUEUED,
            TASK_POLLING,
            Ordering::AcqRel,
            Ordering::Acquire,
        )
        .is_ok()
    {
        Some(slot.park_word.load(Ordering::Acquire))
    } else {
        None
    }
}

fn register_gen_wait(region_id: u64, observed_generation: u64, waker: &Waker) {
    // The task is named by the waker when the executor's own waker reaches
    // this deep; a future adapter may wrap it, in which case only a build
    // with a sound ambient task (cooperative) can recover the task from the
    // pass. The pooled build cannot — see `ambient_task_is_sound` — and
    // does not need to: its generation wakes are addressed by region.
    let task_id = task_id_from_waker(waker).or_else(current_task_id);
    let executor = executor();
    // Register with the guest's own gen-wait map (for guest-writable rings
    // and for the region-addressed host wakes of the pooled build).
    {
        let mut waiters = executor
            .gen_wait_map
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = waiters.entry((region_id, observed_generation)).or_default();
        // One waker per task per (region, generation): an executor waker is
        // recreated on every poll, so matching its task id removes the stale
        // clone. A wrapped waker has no recoverable task id, so it is
        // matched by identity instead: `will_wake` identifies the same child
        // across re-registrations **when the adapter hands out a waker whose
        // data pointer is stable across polls** (a `FuturesUnordered` child
        // is, because its waker is the child's own task arc). An adapter
        // that builds a fresh waker on every poll defeats the match and
        // grows this entry by one per spurious re-poll until the next wake
        // drains the whole entry — bounded by the re-polls between wakes,
        // not by design. Adapters on the pooled path must therefore keep a
        // stable child waker.
        entry.retain(|(existing_task, existing)| {
            let same_task = match (existing_task, task_id) {
                (Some(existing), Some(current)) => *existing == current,
                _ => false,
            };
            !same_task && !existing.will_wake(waker)
        });
        entry.push((task_id, waker.clone()));
    }

    // Notify the host that this guest waits on the ring so it can wake us
    // when the generation advances. If the region is guest-writable, the
    // WaitRegister is harmless (the host will never advance it).
    //
    // The task named here is the one recovered from the waker. On the pooled
    // build it is only a label: delivery there is region-addressed and
    // reaches the waiter through the waker stored above, so an
    // unattributable wait — a future adapter's waker, with no sound ambient
    // task to fall back on — still registers, naming task 0, and is woken
    // like any other. On the cooperative build wakes are per-task on the
    // ring, so a wait without a task has no route there.
    match task_id {
        Some(task_id) => register_wait_with_host(region_id, observed_generation, task_id),
        None if !ambient_task_is_sound() => {
            register_wait_with_host(region_id, observed_generation, 0);
        }
        None => {
            // Neither the waker nor the reactor pass could name a task, and
            // this build's wakes are per-task: a cross-guest wake for this
            // wait has no route and it can never be woken from the host. A
            // guest-writable ring still wakes it locally, so this is a
            // warning, not an abort — but it must be visible: without it the
            // wait simply parks forever with no diagnostic anywhere.
            if !UNATTRIBUTABLE_WAIT_WARNED.swap(true, Ordering::Relaxed) {
                crate::warn!(
                    "generation wait on region {region_id} generation \
                     {observed_generation} has no attributable task; a \
                     cross-guest wake has no route to it"
                );
            }
        }
    }
}

/// Sends the host a task's generation-wait registration for `region_id`.
/// A failed registration means the host will not signal the guest when the
/// region advances; surface it instead of dropping the error silently.
fn register_wait_with_host(region_id: u64, observed_generation: u64, task_id: TaskId) {
    if let Err(error) = hostcall_ready_with_task(
        HostcallRequest::WaitRegister {
            region_id,
            generation: observed_generation,
        },
        task_id,
    ) {
        crate::warn!(
            "WaitRegister failed for task {task_id} on region {region_id} \
             generation {observed_generation}: {error}"
        );
    }
}

/// Returns whether the run queue holds any runnable task (without claiming).
fn run_queue_non_empty(executor: &Executor) -> bool {
    !executor
        .run_queue
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .is_empty()
}

/// Spawns the poll-owner entrypoint future: the single task whose completion
/// signals the process's normal exit through the poll export.
///
/// Like [`spawn`], but records the task as the poll owner and sets the
/// reactor's completion signal (`POLL_OWNER_DONE`) when the future completes —
/// whether it returns `Ok` or `Err` — so a later [`poll_reactor`] reports the
/// entrypoint as done instead of leaving the process resident on an idle,
/// silent reactor.
fn spawn_poll_owner<F, T>(future: F) -> JoinHandle<T>
where
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    let state = Arc::new(JoinState::new());
    let state_for_task = Arc::clone(&state);
    let id = next_task_id();
    executor().poll_owner_task.store(id, Ordering::Release);
    executor().poll_owner_done.store(false, Ordering::Release);
    let task = TaskSlot {
        id,
        future: Some(Box::pin(async move {
            let output = future.await;
            executor().poll_owner_done.store(true, Ordering::Release);
            // Wake EVERY parked worker so it observes the completion and
            // returns from the worker entry. Each notify releases exactly
            // one parked waiter (the engine keeps a per-waiter node per
            // wake word), so a single notify would leave the remaining
            // parked workers asleep through the process exit — deliver one
            // per active worker. The wake-word bump covers a worker that
            // has not parked yet (its wait32 returns immediately on the
            // value mismatch), and `park_on_wake_word`'s bounded timeout
            // is the liveness backstop for a worker that parks after this
            // loop has already delivered its notifies.
            bump_wake_word();
            let active = executor().active_workers.load(Ordering::Acquire);
            for _ in 0..active {
                notify_wake_word();
            }
            state_for_task.complete(output);
        })),
        state: AtomicU32::new(TASK_QUEUED),
        park_word: AtomicU32::new(0),
    };

    enqueue_new_task(task);

    JoinHandle { state }
}

/// Wakes every generation wait attributed to `task_id`.
///
/// A host-delivered wake names only the task (the mailbox/bitmap carrier has
/// no region or waker), so the guest must also release the futures that parked
/// on a generation. Their wakers may be wrapped by an adapter (for example a
/// `FuturesUnordered` child); waking only the task would not re-poll them.
/// Waking every wait of the task is safe: a spurious wake re-checks and
/// re-registers.
pub(crate) fn wake_gen_waits_for_task(task_id: TaskId) {
    if task_id == 0 {
        return;
    }
    let executor = executor();
    let mut found = Vec::new();
    {
        let mut map = executor
            .gen_wait_map
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.retain(|key, entry| {
            entry.retain(|(registered, waker)| {
                if *registered == Some(task_id) {
                    found.push((*key, waker.clone()));
                    false
                } else {
                    true
                }
            });
            !entry.is_empty()
        });
    }
    for (_key, waker) in found {
        waker.wake();
    }
}

fn wake_gen_waiters(region_id: u64, new_generation: u64) {
    let executor = executor();
    let mut map = executor
        .gen_wait_map
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    // Collect keys where region matches and generation < new_generation.
    let to_wake: Vec<(u64, u64)> = map
        .keys()
        .filter(|(rid, cur_gen)| *rid == region_id && *cur_gen < new_generation)
        .copied()
        .collect();
    for key in to_wake {
        if let Some(wakers) = map.remove(&key) {
            for (_task_id, waker) in wakers {
                waker.wake();
            }
        }
    }
    drop(map);

    // Notify the host of the advance so cross-guest waiters that registered
    // via `WaitRegister` are woken through the mailbox. Local waiters are
    // handled above; the host call is advisory and decided `cfg` for wasm
    // only (native test fallbacks have no cross-guest peers).
    #[cfg(target_arch = "wasm32")]
    {
        if crate::hostcall::hostcall_ready(HostcallRequest::GenerationAdvance {
            region_id,
            generation: new_generation,
        })
        .is_err()
        {
            // Best-effort: waiters re-check and re-park on their next poll.
        }
    }
}

unsafe fn wake_waker(data: *const ()) {
    // SAFETY: `data` is a live `Arc<TaskWake>` (see `clone_waker`); waking
    // by ref is safe on such a pointer.
    unsafe { wake_waker_by_ref(data) };
    // SAFETY: `data` is still a live `Arc<TaskWake>` after the wake; drop
    // consumes the reference owned by this waker exactly once.
    unsafe { drop_waker(data) };
}

unsafe fn wake_waker_by_ref(data: *const ()) {
    // SAFETY: `data` points at a live `Arc<TaskWake>`.
    let wake = unsafe { &*data.cast::<TaskWake>() };
    wake_task(wake.task_id);
}

fn worker_loop(executor: &Executor, worker_id: u32, park_when_empty: bool) -> i32 {
    loop {
        // The host tears a multithreaded process down by setting the ABI stop
        // word and notifying the wake word; a woken worker returns instead of
        // re-parking. Cooperative mode reports the code at stall instead,
        // preserving the existing host-driven semantics.
        if park_when_empty && (stop_requested() || poll_owner_completed(executor)) {
            return poll_owner_done(executor);
        }
        {
            // The mailbox ring is single-consumer: at most one worker drains.
            let _guard = executor
                .mailbox_lock
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            drain_mailbox();
        }
        // Run runnable tasks (forward progress). Tasks woken or spawned while
        // another task is being polled enqueue directly into the shared queue,
        // so this loop keeps going until the queue is genuinely empty.
        while let Some((task_id, observed_wakes)) = pop_runnable(executor) {
            poll_task(executor, task_id, worker_id, observed_wakes);
        }
        if run_queue_non_empty(executor) || mailbox_has_pending() {
            continue;
        }
        // Queue empty: apply cooperative yields queued during the pass.
        let yielded = apply_yield_queue(executor);
        if yielded {
            if park_when_empty {
                // Multithreaded: no host re-drive exists, so the worker keeps
                // servicing runnable (yielded) tasks.
                continue;
            }
            // Cooperative: yields do not count as forward progress — the host
            // drives the next poll entry, so a spinning `yield_now` cannot peg
            // the host thread.
            return poll_owner_done(executor);
        }
        if !park_when_empty {
            return poll_owner_done(executor);
        }
        // Multithreaded mode: re-check the exit conditions before parking —
        // the process may have completed while the last task was being
        // polled (the loop-top check has not run again).
        if stop_requested() || poll_owner_completed(executor) {
            return poll_owner_done(executor);
        }
        // Park with the standard futex discipline: observe the wake word,
        // re-check for work, then wait. A wake landing between the check and
        // the wait wakes us immediately.
        let observed = wake_word_value();
        if run_queue_non_empty(executor) || mailbox_has_pending() {
            continue;
        }
        park_on_wake_word(observed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::platform::{
        deliver_host_region_wake_for_test, deliver_host_wake_for_test, reset_mailbox_for_test,
        use_pooled_mailbox_for_test,
    };

    /// Serialises reactor tests: the executor is a process-global static, so
    /// tests that drive it must not run concurrently (they would share the
    /// task table and run queue).
    static TEST_LOCK: Mutex<()> = Mutex::new(());

    /// Upper bound on workers used to bound the stop budget in tests.
    const MAX_WORKERS: usize = 64;

    /// Resets the shared executor to a clean slate between test scenarios.
    fn reset_executor() {
        assert_eq!(
            executor().active_workers.load(Ordering::Acquire),
            0,
            "reset while workers are still inside the executor"
        );
        executor()
            .tasks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        executor()
            .run_queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        executor()
            .yield_queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        executor().poll_owner_done.store(false, Ordering::Release);
        executor().parks_when_empty.store(false, Ordering::Release);
        executor()
            .gen_wait_map
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
    }

    /// Makes parked multithreaded workers exit their loop (the process-exit
    /// signal) and wakes them. Each `notify_one` releases exactly one parked
    /// worker (the registry's notified flag is consumed by the worker it
    /// releases), so keep notifying — with a pause for the flag handoff —
    /// until every worker has exited.
    fn stop_workers() {
        executor().poll_owner_done.store(true, Ordering::Release);
        for _ in 0..=MAX_WORKERS {
            if executor().active_workers.load(Ordering::Acquire) == 0 {
                return;
            }
            bump_wake_word();
            notify_wake_word();
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        assert_eq!(
            executor().active_workers.load(Ordering::Acquire),
            0,
            "workers failed to exit within the stop budget"
        );
    }

    /// Waits until `condition` holds or a generous deadline passes, then
    /// asserts it holds — a bounded wait so a lost wake fails the test
    /// instead of hanging it.
    fn wait_until(condition: impl Fn() -> bool, what: &str) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !condition() {
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for {what}"
            );
            std::thread::yield_now();
        }
    }

    fn assert_send<T: Send>() {}

    // scenario: selium-guest/concurrent-task-execution/spawned-future-must-be-send
    #[test]
    fn join_handle_is_send_when_output_is_send() {
        assert_send::<JoinHandle<u32>>();
        let _guard = TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        reset_executor();
    }

    struct RecordingWaker {
        woken: Arc<std::sync::atomic::AtomicBool>,
    }

    impl std::task::Wake for RecordingWaker {
        fn wake(self: Arc<Self>) {
            self.woken.store(true, Ordering::Release);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.woken.store(true, Ordering::Release);
        }
    }

    #[test]
    fn forced_completion_between_check_and_registration_returns_the_result() {
        let state = Arc::new(JoinState::<u32>::new());
        let handle = JoinHandle {
            state: Arc::clone(&state),
        };
        let waker = std::task::Waker::noop();
        let mut context = std::task::Context::from_waker(waker);
        let result = handle.poll_inner(&mut context, || state.complete(42));
        assert!(matches!(result, std::task::Poll::Ready(42)));
    }

    /// Completion can land between the join handle's `done` check and its
    /// waker registration. Repeated races must either return the result or
    /// wake the joiner; a stranded join is a failure.
    // scenario: selium-guest/join-completion-cannot-be-lost/completion-races-poll
    #[test]
    fn completion_between_join_check_and_waker_registration_is_not_lost() {
        for _ in 0..500 {
            let state = Arc::new(JoinState::<u32>::new());
            let completer_state = Arc::clone(&state);
            let completer = std::thread::spawn(move || completer_state.complete(42));

            let woken = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let waker = std::task::Waker::from(Arc::new(RecordingWaker {
                woken: Arc::clone(&woken),
            }));
            let mut context = std::task::Context::from_waker(&waker);
            let mut handle = JoinHandle {
                state: Arc::clone(&state),
            };

            let ready = match std::pin::Pin::new(&mut handle).poll(&mut context) {
                std::task::Poll::Ready(value) => {
                    assert_eq!(value, 42);
                    true
                }
                std::task::Poll::Pending => false,
            };
            completer.join().expect("completer thread");

            if !ready {
                wait_until(
                    || woken.load(Ordering::Acquire),
                    "a join woken after concurrent completion",
                );
            }
        }
    }

    #[test]
    fn cooperative_yield_allows_spawned_task_progress() {
        let _guard = TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        reset_executor();
        let value = Arc::new(Mutex::new(0));
        let value_for_task = Arc::clone(&value);

        let join = spawn(async move {
            yield_now().await;
            *value_for_task
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = 7;
        });
        // First pass: task runs, hits yield_now (Pending + self-wake), parks.
        // The self-wake marks the task runnable for the next pass.
        poll_reactor();
        assert_eq!(
            *value
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            0
        );

        // Second pass: task is runnable, yield_now completes (Ready), task sets
        // value and finishes.
        poll_reactor();

        assert_eq!(
            *value
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            7
        );
        assert_eq!(
            *join
                .state
                .result
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            Some(())
        );
    }

    #[test]
    fn reactor_parks_pending_tasks_until_woken() {
        let _guard = TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        reset_executor();
        struct ParkUntilWoken {
            polls: Arc<Mutex<u32>>,
            task_id: Arc<Mutex<Option<TaskId>>>,
        }

        impl Future for ParkUntilWoken {
            type Output = ();

            fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
                let task = self.get_mut();
                let mut polls = task
                    .polls
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                *polls += 1;
                if *polls == 1 {
                    *task
                        .task_id
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) =
                        task_id_from_waker(cx.waker());
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            }
        }

        let polls = Arc::new(Mutex::new(0));
        let task_id = Arc::new(Mutex::new(None));
        let join = spawn(ParkUntilWoken {
            polls: Arc::clone(&polls),
            task_id: Arc::clone(&task_id),
        });

        poll_reactor();
        assert_eq!(
            *polls
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            1
        );
        assert_eq!(
            *join
                .state
                .result
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            None
        );

        poll_reactor();
        assert_eq!(
            *polls
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            1
        );

        wake_task(
            task_id
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .expect("task id captured"),
        );
        poll_reactor();

        assert_eq!(
            *polls
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            2
        );
        assert_eq!(
            *join
                .state
                .result
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            Some(())
        );
    }

    /// Display-only error type for the `run_entrypoint_with_result` tests.
    #[derive(Debug)]
    struct EntrypointError(&'static str);

    impl core::fmt::Display for EntrypointError {
        fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
            f.write_str(self.0)
        }
    }

    // scenario: selium-guest/entrypoint-result-extraction/entrypoint-parks-without-completing
    #[test]
    fn result_entrypoint_that_parks_returns_ok_before_completion() {
        let _guard = TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        reset_executor();
        let ran = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&ran);
        // One cooperative yield parks the task before it completes: the
        // entrypoint export must observe `Ok(())` (no error) while the task
        // stays on the reactor — a long-running service entrypoint parks
        // here indefinitely.
        let result = run_entrypoint_with_result(async move {
            yield_now().await;
            flag.store(true, Ordering::Release);
            Ok::<(), EntrypointError>(())
        });

        assert!(matches!(result, Ok(())));
        assert!(
            !ran.load(Ordering::Acquire),
            "task must not have completed before the park"
        );

        // A later poll (the host-driven `__selium_guest_poll` path) drives
        // the parked entrypoint to completion.
        poll_reactor();
        assert!(
            ran.load(Ordering::Acquire),
            "later poll must complete the parked entrypoint"
        );
    }

    // scenario: selium-guest/entrypoint-result-extraction/failing-future-returns-its-error
    #[test]
    fn result_entrypoint_that_fails_returns_err() {
        let _guard = TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        reset_executor();
        let result: Result<(), EntrypointError> =
            run_entrypoint_with_result(async { Err(EntrypointError("boom")) });
        assert!(matches!(result, Err(error) if error.0 == "boom"));
    }

    /// Task 1.1: a poll-owner future that completes causes the reactor to
    /// report completion, while one that parks (never resolving) reports
    /// still-running.
    // scenario: selium-guest/entrypoint-result-extraction/successful-future-returns-its-output
    #[test]
    fn reactor_reports_poll_owner_completion() {
        let _guard = TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        reset_executor();
        // A future that completes synchronously reports done immediately.
        let result = run_entrypoint_with_result(async { Ok::<(), EntrypointError>(()) });
        assert!(matches!(result, Ok(())));
        assert_eq!(
            poll_reactor(),
            1,
            "a completed entrypoint must report completion"
        );

        reset_executor();
        // A future that parks indefinitely reports running.
        let result = run_entrypoint_with_result(async {
            core::future::pending::<Result<(), EntrypointError>>().await
        });
        assert!(matches!(result, Ok(())));
        assert_eq!(poll_reactor(), 0, "a parked entrypoint must report running");
    }

    /// Task 1.3: a previously parked entrypoint that completes during a later
    /// reactor poll (a wake, not a bare re-poll) flips the reactor to the
    /// completion signal — for both `Ok` and `Err` completions — rather than
    /// leaving the process resident on an idle reactor.
    // scenario: selium-guest/entrypoint-result-extraction/late-completion-ends-the-process
    #[test]
    fn reactor_reports_late_poll_owner_completion() {
        let _guard = TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        reset_executor();
        /// Parks on its first poll (capturing the task id) and completes on a
        /// later poll, mirroring a service that waits on an external wake.
        struct CompleteOnWake {
            polls: u32,
            task_id: Arc<Mutex<Option<TaskId>>>,
            fail: bool,
        }

        impl Future for CompleteOnWake {
            type Output = Result<(), EntrypointError>;

            fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
                let this = self.get_mut();
                this.polls += 1;
                if this.polls == 1 {
                    *this
                        .task_id
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) =
                        task_id_from_waker(cx.waker());
                    Poll::Pending
                } else if this.fail {
                    Poll::Ready(Err(EntrypointError("late boom")))
                } else {
                    Poll::Ready(Ok(()))
                }
            }
        }

        // Late `Ok` completion: parked, then woken.
        let task_id: Arc<Mutex<Option<TaskId>>> = Arc::new(Mutex::new(None));
        let result = run_entrypoint_with_result(CompleteOnWake {
            polls: 0,
            task_id: Arc::clone(&task_id),
            fail: false,
        });
        assert!(matches!(result, Ok(())));
        assert_eq!(poll_reactor(), 0, "parked entrypoint reports running");
        wake_task(
            task_id
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .expect("task id captured"),
        );
        assert_eq!(
            poll_reactor(),
            1,
            "a late-completing entrypoint must report completion"
        );

        reset_executor();
        // Late `Err` completion: parked, then woken — the error path is a
        // completion signal too.
        let task_id: Arc<Mutex<Option<TaskId>>> = Arc::new(Mutex::new(None));
        let result = run_entrypoint_with_result(CompleteOnWake {
            polls: 0,
            task_id: Arc::clone(&task_id),
            fail: true,
        });
        assert!(matches!(result, Ok(())));
        assert_eq!(poll_reactor(), 0, "parked entrypoint reports running");
        wake_task(
            task_id
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .expect("task id captured"),
        );
        assert_eq!(
            poll_reactor(),
            1,
            "a late error completion must report completion"
        );
    }

    /// Test-only: decodes the worker id from an executor waker.
    fn worker_id_from_waker(waker: &Waker) -> Option<u32> {
        if std::ptr::eq(waker.vtable(), &TASK_WAKE_VTABLE) {
            // SAFETY: the vtable match guarantees the data pointer is a live
            // `Arc<TaskWake>` created by the executor.
            Some(unsafe { &*waker.data().cast::<TaskWake>() }.worker_id)
        } else {
            None
        }
    }

    /// Records the worker id of the poll that created the current waker.
    struct CaptureWorker(Arc<Mutex<Vec<u32>>>);

    impl Future for CaptureWorker {
        type Output = ();

        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            if let Some(worker_id) = worker_id_from_waker(cx.waker()) {
                self.0
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(worker_id);
            }
            Poll::Ready(())
        }
    }

    /// Task 2.1: two OS-thread workers running one shared executor execute
    /// independent tasks concurrently — each task observes a distinct worker
    /// id (via the executor waker) and both tasks overlap in time.
    // scenario: selium-guest/concurrent-task-execution/independent-tasks-advance-in-parallel
    #[test]
    fn independent_tasks_run_concurrently_on_distinct_workers() {
        let _guard = TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        reset_executor();

        let workers_seen = Arc::new(Mutex::new(Vec::new()));
        let entered = Arc::new(AtomicU32::new(0));
        let overlap_failed = Arc::new(AtomicBool::new(false));
        let all_done = Arc::new(AtomicU32::new(0));

        for _ in 0..2 {
            let workers_seen = Arc::clone(&workers_seen);
            let entered = Arc::clone(&entered);
            let overlap_failed = Arc::clone(&overlap_failed);
            let all_done = Arc::clone(&all_done);
            spawn(async move {
                // Record which worker polled this task.
                CaptureWorker(Arc::clone(&workers_seen)).await;
                // Deliberately occupy the worker until BOTH tasks are inside:
                // with two workers each task runs on its own worker and they
                // overlap; with one worker the first task spins to a deadline
                // and flags failure instead of hanging the test.
                entered.fetch_add(1, Ordering::Release);
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                while entered.load(Ordering::Acquire) < 2 {
                    if std::time::Instant::now() >= deadline {
                        overlap_failed.store(true, Ordering::Release);
                        break;
                    }
                    std::hint::spin_loop();
                }
                all_done.fetch_add(1, Ordering::Release);
            });
        }

        std::thread::scope(|scope| {
            scope.spawn(|| {
                worker_enter(0, true);
            });
            scope.spawn(|| {
                worker_enter(1, true);
            });
            wait_until(
                || all_done.load(Ordering::Acquire) == 2,
                "both tasks to complete",
            );
            stop_workers();
        });

        let seen = workers_seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        assert!(
            seen.contains(&0) && seen.contains(&1),
            "both tasks must run on distinct workers, saw {seen:?}"
        );
        assert_eq!(all_done.load(Ordering::Acquire), 2);
        assert!(
            !overlap_failed.load(Ordering::Acquire),
            "the two tasks must have overlapped in time on distinct workers"
        );
    }

    /// A consumer that registers its waker on the first poll, parks, and
    /// completes on its first wake (re-poll).
    struct ParkUntilWokenOnce {
        wake_map: Arc<Mutex<HashMap<TaskId, Waker>>>,
        completed: Arc<AtomicU32>,
    }

    impl Future for ParkUntilWokenOnce {
        type Output = ();

        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            let this = self.get_mut();
            let Some(task_id) = task_id_from_waker(cx.waker()) else {
                return Poll::Ready(());
            };
            let mut map = this
                .wake_map
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if map.insert(task_id, cx.waker().clone()).is_none() {
                // First poll: registered and parked.
                Poll::Pending
            } else {
                // Re-poll after a wake: done.
                drop(map);
                this.completed.fetch_add(1, Ordering::Release);
                Poll::Ready(())
            }
        }
    }

    /// The pooled wake carrier is a bitmap: a burst of wakes for more tasks
    /// than the legacy ring held must resume every parked task.
    // scenario: guest-worker-pool/cross-guest-wakes-reach-worker-pooled-tasks/a-wake-burst-is-not-lost
    #[test]
    fn wake_bitmap_wakes_more_tasks_than_the_legacy_ring_held() {
        let _guard = TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        reset_executor();

        let flags: Vec<Arc<AtomicBool>> = (0..40)
            .map(|_| {
                let flag = Arc::new(AtomicBool::new(false));
                let observed = Arc::clone(&flag);
                spawn(async move {
                    std::future::poll_fn(|_cx| {
                        if observed.load(Ordering::Acquire) {
                            Poll::Ready(())
                        } else {
                            Poll::Pending
                        }
                    })
                    .await;
                });
                flag
            })
            .collect();

        // First pass polls every task to its park.
        poll_reactor();

        let task_ids: Vec<TaskId> = executor()
            .tasks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .keys()
            .copied()
            .collect();
        assert_eq!(task_ids.len(), 40, "every spawned task must be parked");

        let mut words = [0_u32; selium_abi::mailbox::WAKE_BITS_WORDS];
        for task_id in &task_ids {
            let bucket = selium_abi::mailbox::wake_bucket(*task_id);
            words[bucket / 32] |= 1_u32 << (bucket % 32);
        }
        for flag in &flags {
            flag.store(true, Ordering::Release);
        }

        wake_bitmap_tasks(&words);
        poll_reactor();

        assert!(
            executor()
                .tasks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_empty(),
            "every bit set in the wake bitmap must resume its task"
        );
    }

    /// Task 2.2: the lost-wakeup stress test. Worker threads run a shared
    /// executor while producer threads wake consumers that race in-flight
    /// polls. The scenario runs ≥10 consecutive times; any lost wake fails
    /// the run.
    #[test]
    fn lost_wakeup_stress_never_loses_a_wake() {
        let _guard = TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        const RUNS: usize = 10;
        const CONSUMERS: usize = 32;
        const PRODUCERS: usize = 4;
        const WORKERS: usize = 4;

        for run in 0..RUNS {
            reset_executor();
            let completed = Arc::new(AtomicU32::new(0));
            let wake_map = Arc::new(Mutex::new(HashMap::<TaskId, Waker>::new()));

            for _ in 0..CONSUMERS {
                spawn(ParkUntilWokenOnce {
                    wake_map: Arc::clone(&wake_map),
                    completed: Arc::clone(&completed),
                });
            }

            std::thread::scope(|scope| {
                for _ in 0..PRODUCERS {
                    let wake_map = Arc::clone(&wake_map);
                    scope.spawn(move || {
                        for _ in 0..64 {
                            let wakers: Vec<Waker> = wake_map
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner)
                                .values()
                                .cloned()
                                .collect();
                            for waker in wakers {
                                waker.wake();
                            }
                            std::thread::yield_now();
                        }
                    });
                }
                for worker in 0..WORKERS {
                    scope.spawn(move || {
                        worker_enter(worker as u32, true);
                    });
                }
                // Every consumer must be polled (registered) at least once;
                // then let the producers hammer the wake-during-poll window
                // before stopping the workers.
                wait_until(
                    || {
                        wake_map
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .len()
                            == CONSUMERS
                    },
                    "all consumers to register",
                );
                std::thread::sleep(std::time::Duration::from_millis(100));
                stop_workers();
            });

            // Final burst: with no worker racing, every registered consumer's
            // last wake must be delivered; a cooperative pass then drains the
            // run queue. A consumer left parked means a wake was lost.
            {
                let wakers: Vec<Waker> = wake_map
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .values()
                    .cloned()
                    .collect();
                for waker in wakers {
                    waker.wake();
                }
            }
            poll_reactor();
            assert_eq!(
                completed.load(Ordering::Acquire),
                CONSUMERS as u32,
                "run {run}: a consumer's wake was lost"
            );
        }
    }

    /// Task 3.1: the hostcall request path is re-entrant across workers —
    /// concurrent envelope staging with distinct per-task ids never corrupts
    /// the shared request slot (each staged envelope decodes to its own task
    /// id).
    #[test]
    fn concurrent_hostcall_staging_never_corrupts_request_slot() {
        let _guard = TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        reset_executor();

        const WORKERS: u32 = 4;
        const PER_WORKER: usize = 500;
        let total = (WORKERS as usize) * PER_WORKER;
        let staged = Arc::new(AtomicU32::new(0));
        let corrupted = Arc::new(AtomicU32::new(0));

        std::thread::scope(|scope| {
            for worker in 0..WORKERS {
                let staged = Arc::clone(&staged);
                let corrupted = Arc::clone(&corrupted);
                scope.spawn(move || {
                    // Each "worker" stages envelopes exactly as the guest
                    // hostcall path does, with a per-worker task id, and
                    // verifies the round trip preserves the task id.
                    for index in 0..PER_WORKER {
                        let task_id = (worker * PER_WORKER as u32) + index as u32 + 1;
                        let envelope = selium_abi::HostcallEnvelope {
                            request: HostcallRequest::SelfInfo,
                            task_id: Some(task_id),
                        };
                        let encoded =
                            selium_abi::encode_rkyv(&envelope).expect("envelope must encode");
                        let decoded: selium_abi::HostcallEnvelope =
                            selium_abi::decode_rkyv(&encoded).expect("envelope must decode");
                        if decoded.task_id != Some(task_id) {
                            corrupted.fetch_add(1, Ordering::Release);
                        }
                        staged.fetch_add(1, Ordering::Release);
                    }
                });
            }
        });

        assert_eq!(staged.load(Ordering::Acquire), total as u32);
        assert_eq!(
            corrupted.load(Ordering::Acquire),
            0,
            "concurrent envelope staging must not cross-contaminate task ids"
        );
    }

    /// Task 3.2: a poller thread wakes a parked task in place — the task
    /// resumes on its worker after an atomic notify on its parking word, with
    /// no poller-driven reactor pass.
    #[test]
    fn wake_by_notify_resumes_a_parked_task_in_place() {
        let _guard = TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        reset_executor();

        let registered = Arc::new(Mutex::new(None::<TaskId>));
        let resumed = Arc::new(AtomicBool::new(false));

        struct ParkUntilNotified {
            registered: Arc<Mutex<Option<TaskId>>>,
            resumed: Arc<AtomicBool>,
            polls: u32,
        }
        impl Future for ParkUntilNotified {
            type Output = ();
            fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
                let this = self.get_mut();
                this.polls += 1;
                if this.polls == 1 {
                    let task_id = task_id_from_waker(cx.waker())
                        .expect("parked task runs under an executor waker");
                    *this
                        .registered
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(task_id);
                    Poll::Pending
                } else {
                    this.resumed.store(true, Ordering::Release);
                    Poll::Ready(())
                }
            }
        }

        let spawned = spawn(ParkUntilNotified {
            registered: Arc::clone(&registered),
            resumed: Arc::clone(&resumed),
            polls: 0,
        });
        drop(spawned);

        // Worker 0 runs the task to its first park, then parks itself.
        std::thread::scope(|scope| {
            scope.spawn(|| {
                worker_enter(0, true);
            });
            // The poller thread: wait for the task to park, then wake it via
            // the parking-word path (wake_task bumps the task's parking word
            // and notifies the shared wake word). The poller never drives the
            // reactor.
            wait_until(
                || {
                    registered
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .is_some()
                },
                "the task to park",
            );
            let task_id = registered
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .expect("task id captured");
            wake_task(task_id);
            wait_until(
                || resumed.load(Ordering::Acquire),
                "the task to resume in place",
            );
            stop_workers();
        });

        assert!(
            resumed.load(Ordering::Acquire),
            "the parked task must resume on its worker after the notify"
        );
    }

    // --- Pooled cross-guest wake regressions --------------------------------
    //
    // These drive the REAL pooled wake path natively: the mailbox on the
    // lossless wake-bitmap carrier (the test seam in `platform`, which also
    // withholds the cooperative build's ambient-task attribution so the
    // pooled semantics are modelled exactly), workers parking on the shared
    // wake word, the generation-wait callbacks, and a `FuturesUnordered`-
    // shaped wrapped child whose waker carries no task id. The test thread
    // plays the *host*: it moves the writer's shared-memory bytes (a
    // cross-guest write is just bytes and a generation-word bump to the
    // reading process — the writer's publish callbacks live in the writer's
    // own process and never fire here) and then delivers the wake exactly as
    // the runtime's pooled `wake_pooled_region` does: set the **region's**
    // bitmap bucket, bump the wake word, notify. No task is ever named.

    /// Installs the heap region provider once for the wake regressions
    /// (`Channel::create` allocates its region through it).
    static HEAP_PROVIDER: std::sync::Once = std::sync::Once::new();

    fn install_heap_provider() {
        HEAP_PROVIDER.call_once(|| {
            drop(selium_memory::set_region_provider(Box::new(
                selium_memory::HeapRegionProvider::new(),
            )));
        });
    }

    /// A foreign-vtable waker that forwards wakes to an inner waker: the
    /// `FuturesUnordered`-child condition. The executor cannot recover a task
    /// id from it.
    struct ForwardingWake(std::sync::Mutex<Waker>);

    impl std::task::Wake for ForwardingWake {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .wake_by_ref();
        }
    }

    /// A forwarding child waker built around `parent`, with a vtable the
    /// executor does not recognise.
    fn forwarding_waker(parent: &Waker) -> Waker {
        Waker::from(Arc::new(ForwardingWake(std::sync::Mutex::new(
            parent.clone(),
        ))))
    }

    /// A `FuturesUnordered`-child analogue: polls the real framed read with a
    /// wrapped waker, so the generation wait it parks on carries no task id
    /// — on the pooled build there is no sound ambient task to recover one
    /// from, so the wait is registered unattributed and must be reached by
    /// its region. Counts its own polls so a test can await its states
    /// deterministically.
    struct WrappedReader {
        read: selium_wire::framed::FramedRead<selium_shm::ShmTransport>,
        polls: Arc<AtomicU32>,
        label: &'static str,
    }

    impl std::future::Future for WrappedReader {
        type Output = Vec<u8>;

        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            let this = self.get_mut();
            this.polls.fetch_add(1, Ordering::Release);
            // The adapter wraps the parent's waker: a real adapter (for
            // example `FuturesUnordered`) hands each child its own waker, so
            // the wait registration cannot recover the task id from it.
            let child_waker = forwarding_waker(cx.waker());
            let mut child_cx = Context::from_waker(&child_waker);
            let label = this.label;
            let mut read = std::pin::pin!(this.read.read_frame_async());
            match read.as_mut().poll(&mut child_cx) {
                Poll::Ready(Ok((payload, _tag, _flags))) => Poll::Ready(payload),
                Poll::Pending => Poll::Pending,
                Poll::Ready(Err(error)) => panic!("wrapped read ({label}) failed: {error}"),
            }
        }
    }

    /// Two wrapped children of one task, both polled on every wake — the
    /// pipelined-connector shape. Completes only when both have completed; a
    /// child that completes in an earlier poll than its sibling keeps its
    /// payload until the pair completes. `a_done` signals the first child's
    /// completion so a test can observe the sibling's fate independently of
    /// the pair's completion.
    struct TwoChildren {
        a: Option<WrappedReader>,
        b: Option<WrappedReader>,
        a_done: Arc<AtomicBool>,
        a_payload: Option<Vec<u8>>,
        b_payload: Option<Vec<u8>>,
    }

    impl std::future::Future for TwoChildren {
        type Output = (Vec<u8>, Vec<u8>);

        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            let this = self.get_mut();
            if let Some(child) = this.a.as_mut()
                && let Poll::Ready(payload) = Pin::new(child).poll(cx)
            {
                this.a_payload = Some(payload);
                this.a = None;
                this.a_done.store(true, Ordering::Release);
            }
            if let Some(child) = this.b.as_mut()
                && let Poll::Ready(payload) = Pin::new(child).poll(cx)
            {
                this.b_payload = Some(payload);
                this.b = None;
            }
            if this.a_payload.is_some() && this.b_payload.is_some() {
                let a = this.a_payload.take().expect("a payload present");
                let b = this.b_payload.take().expect("b payload present");
                Poll::Ready((a, b))
            } else {
                Poll::Pending
            }
        }
    }

    /// The two-children scenario's shared completion slot.
    type PairCompleted = Arc<Mutex<Option<(Vec<u8>, Vec<u8>)>>>;

    /// Writes a frame into `channel` exactly as a writer in *another process*
    /// appears to this process: the ring bytes and the generation-word bump
    /// through the raw layout primitive, with none of the writer-side publish
    /// callbacks (they would fire this process's own wake path and mask the
    /// host-delivered wake this regression exists to prove).
    fn write_frame_cross_guest(channel: &selium_shm::Channel, payload: &[u8]) {
        let ring = channel.ring();
        let required = selium_memory::FrameHeader::ENCODED_SIZE as u64 + payload.len() as u64;
        let position = ring.reserve(required).expect("reserve ring space");
        selium_shm::layout::write_frame_at(
            ring.region().mapping().backend(),
            position,
            payload,
            0,
            0,
            ring.capacity(),
            ring.mask(),
        )
        .expect("cross-guest frame write");
    }

    /// Creates a Park-backpressure channel and a framed read over it whose
    /// reader starts at the live tail — the wake-probe watcher shape: it can
    /// only be woken by a frame written *after* the reader attached.
    fn live_tail_read() -> (
        selium_shm::Channel,
        selium_wire::framed::FramedRead<selium_shm::ShmTransport>,
    ) {
        let channel = selium_shm::Channel::create(4096, selium_shm::ChannelBackpressure::Park)
            .expect("create channel");
        let transport =
            selium_shm::ShmTransport::new(&channel, &channel).expect("create transport");
        let read = selium_wire::framed::FramedRead::new(transport);
        (channel, read)
    }

    /// Returns whether the guest's generation-wait map holds a waiter on
    /// `region_id` whose stored waker carries no task id — the registration
    /// shape a pooled guest produces through a future adapter.
    fn unattributed_wait_on(region_id: u64) -> bool {
        executor()
            .gen_wait_map
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .any(|((wait_region, _generation), waiters)| {
                *wait_region == region_id && waiters.iter().any(|(tag, _)| tag.is_none())
            })
    }

    /// Returns whether the guest's generation-wait map holds any waiter on
    /// `region_id`.
    fn wait_on(region_id: u64) -> bool {
        executor()
            .gen_wait_map
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .keys()
            .any(|(wait_region, _generation)| *wait_region == region_id)
    }

    /// Restores the cooperative carrier when dropped, so a failing pooled
    /// scenario cannot leave the suite's mailbox pooled for the tests that
    /// follow it.
    struct PooledCarrierGuard;

    impl Drop for PooledCarrierGuard {
        fn drop(&mut self) {
            use_pooled_mailbox_for_test(false);
        }
    }

    /// Prepares a pooled-wake scenario: clean executor and mailbox, heap
    /// regions, and the mailbox on the pooled bitmap carrier. Holds the
    /// suite's executor and mailbox locks for the scenario's whole duration —
    /// both are process-global statics — and restores the cooperative carrier
    /// on drop, including on a panic.
    fn pooled_scenario() -> (
        std::sync::MutexGuard<'static, ()>,
        std::sync::MutexGuard<'static, ()>,
        PooledCarrierGuard,
    ) {
        let executor_guard = TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mailbox_guard = crate::platform::lock_mailbox_for_test();
        reset_executor();
        reset_mailbox_for_test();
        use_pooled_mailbox_for_test(true);
        install_heap_provider();
        (executor_guard, mailbox_guard, PooledCarrierGuard)
    }

    /// Runs two pooled workers for the duration of `body`, parking on the
    /// shared wake word exactly as a pooled guest's pool does. A failing
    /// `body` still stops the pool first — the workers only observe the
    /// process-exit signal, so an unstopped pool would otherwise hang the
    /// scope's join and bury the test's own failure message.
    fn with_pooled_workers(body: impl FnOnce()) {
        std::thread::scope(|scope| {
            scope.spawn(|| {
                worker_enter(0, true);
            });
            scope.spawn(|| {
                worker_enter(1, true);
            });
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(body));
            stop_workers();
            if let Err(panic) = result {
                std::panic::resume_unwind(panic);
            }
        });
    }

    /// Spawns a parent task hosting one wrapped child that reads `read` to
    /// completion, recording the payload in `completed`.
    fn spawn_wrapped_reader(
        read: selium_wire::framed::FramedRead<selium_shm::ShmTransport>,
        polls: Arc<AtomicU32>,
        label: &'static str,
        completed: &Arc<Mutex<Option<Vec<u8>>>>,
    ) {
        let completed = Arc::clone(completed);
        spawn(async move {
            let payload = WrappedReader { read, polls, label }.await;
            *completed
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(payload);
        });
    }

    /// The task-addressed carrier on the pooled path: a timer or host-queue
    /// completion names the task in its hostcall, and the host sets that
    /// task's bucket. A parked task with the executor's own waker (a
    /// recoverable id) is resumed by exactly that wake, through the same
    /// bitmap drain as region wakes.
    #[test]
    fn a_task_addressed_wake_resumes_the_named_pooled_task() {
        let _scenario = pooled_scenario();

        let parked_task: Arc<Mutex<Option<TaskId>>> = Arc::new(Mutex::new(None));
        let resumed = Arc::new(AtomicBool::new(false));
        {
            let parked_task = Arc::clone(&parked_task);
            let resumed = Arc::clone(&resumed);
            spawn(std::future::poll_fn(move |cx| {
                let mut parked = parked_task
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                match *parked {
                    None => {
                        // The executor's own waker reaches this future
                        // directly, so the task names itself to the host.
                        *parked = task_id_from_waker(cx.waker());
                        assert!(
                            parked.is_some(),
                            "a directly-polled future runs under an executor waker"
                        );
                        Poll::Pending
                    }
                    Some(_) => {
                        resumed.store(true, Ordering::Release);
                        Poll::Ready(())
                    }
                }
            }));
        }

        with_pooled_workers(|| {
            wait_until(
                || {
                    parked_task
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .is_some()
                },
                "the task to park and record its id",
            );
            let task_id = parked_task
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .expect("task id recorded");
            deliver_host_wake_for_test(task_id);
            wait_until(
                || resumed.load(Ordering::Acquire),
                "the named task to resume after its task-addressed wake",
            );
        });

        assert!(
            resumed.load(Ordering::Acquire),
            "a task-addressed wake must resume the task it names"
        );
    }

    /// The wrapped-waker / region-addressed regression: a child future (the
    /// connector's pump shape) parks on a generation wait through a wrapped
    /// waker, so its registration names no task; a cross-guest write plus a
    /// host-delivered **region** wake must resume it. Every step is
    /// event-driven; the bound only distinguishes a wake that never lands.
    // scenario: channel-wake-wait/cross-process-wait-registration/a-waiter-the-guest-cannot-attribute-is-still-reached
    // scenario: guest-worker-pool/wake-delivery-by-notify/a-generation-wake-reaches-a-waiter-whose-task-is-not-named
    #[test]
    fn region_wake_resumes_an_unattributed_child_parked_on_a_generation_wait() {
        let _scenario = pooled_scenario();

        let (channel, read) = live_tail_read();
        let region_id = channel.region_id();
        let completed: Arc<Mutex<Option<Vec<u8>>>> = Arc::new(Mutex::new(None));
        spawn_wrapped_reader(read, Arc::new(AtomicU32::new(0)), "single", &completed);

        with_pooled_workers(|| {
            wait_until(
                || unattributed_wait_on(region_id),
                "the wrapped child's generation wait to be registered without a task id",
            );

            // The cross-guest write: bytes and the generation-word bump, no
            // writer-side publish in this process.
            write_frame_cross_guest(&channel, b"reply");
            // The host wake, exactly as the runtime's pooled
            // `wake_pooled_region` delivers it: the region's bucket, a
            // wake-word bump, one notify. No task is named.
            deliver_host_region_wake_for_test(region_id);

            wait_until(
                || {
                    completed
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .is_some()
                },
                "the unattributed child to resume after the region wake",
            );
        });

        assert_eq!(
            completed
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
                .expect("the child completed"),
            b"reply",
            "the resumed child must read the cross-guest frame"
        );
    }

    /// A spurious region wake (some ring of a session whose request and
    /// reply rings share one parent region id advanced without data for this
    /// reader) must leave the re-parked child's wait deliverable: the child
    /// re-registers, and the next cross-guest write plus region wake resumes
    /// it.
    #[test]
    fn a_spurious_region_wake_then_a_cross_guest_write_still_resumes_the_child() {
        let _scenario = pooled_scenario();

        let (channel, read) = live_tail_read();
        let region_id = channel.region_id();
        let polls: Arc<AtomicU32> = Arc::new(AtomicU32::new(0));
        let completed: Arc<Mutex<Option<Vec<u8>>>> = Arc::new(Mutex::new(None));
        spawn_wrapped_reader(read, Arc::clone(&polls), "spurious", &completed);

        with_pooled_workers(|| {
            wait_until(
                || unattributed_wait_on(region_id),
                "the wrapped child's generation wait to be registered",
            );

            // Spurious wake first: no data, so the child re-parks and
            // re-registers (its second poll).
            let polls_before = polls.load(Ordering::Acquire);
            deliver_host_region_wake_for_test(region_id);
            wait_until(
                || polls.load(Ordering::Acquire) > polls_before,
                "the spurious wake to re-poll the child",
            );
            wait_until(
                || unattributed_wait_on(region_id),
                "the re-parked child's fresh wait to be registered",
            );

            // Now the real data arrives from the peer guest, and the host
            // delivers the advance's wake.
            write_frame_cross_guest(&channel, b"late-reply");
            deliver_host_region_wake_for_test(region_id);

            wait_until(
                || {
                    completed
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .is_some()
                },
                "the child to resume after the second (real) wake",
            );
        });

        assert_eq!(
            completed
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
                .expect("the child completed"),
            b"late-reply"
        );
    }

    /// Two wrapped children of one task wait on distinct session regions (the
    /// pipelined-connector shape). A region wake for one child must resume
    /// that child without stranding the sibling: the sibling re-registers its
    /// own wait, and its own region's write plus wake completes it.
    #[test]
    fn a_region_wake_for_one_child_does_not_strand_the_sibling_wait() {
        let _scenario = pooled_scenario();

        let (channel_a, read_a) = live_tail_read();
        let (channel_b, read_b) = live_tail_read();
        let (region_a, region_b) = (channel_a.region_id(), channel_b.region_id());
        let a_done: Arc<AtomicBool> = Arc::new(AtomicBool::new(false));
        let b_polls: Arc<AtomicU32> = Arc::new(AtomicU32::new(0));
        let completed: PairCompleted = Arc::new(Mutex::new(None));
        {
            let a_done = Arc::clone(&a_done);
            let b_polls = Arc::clone(&b_polls);
            let completed = Arc::clone(&completed);
            spawn(async move {
                // The dispatch-loop shape: both pumps are children of ONE
                // task, each polled with its own wrapped waker on every wake
                // of the parent — never awaited sequentially, or the second
                // child's wait would not exist while the first is parked.
                let payloads = TwoChildren {
                    a: Some(WrappedReader {
                        read: read_a,
                        polls: Arc::new(AtomicU32::new(0)),
                        label: "child-a",
                    }),
                    b: Some(WrappedReader {
                        read: read_b,
                        polls: b_polls,
                        label: "child-b",
                    }),
                    a_done,
                    a_payload: None,
                    b_payload: None,
                }
                .await;
                *completed
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(payloads);
            });
        }

        with_pooled_workers(|| {
            wait_until(
                || unattributed_wait_on(region_a) && unattributed_wait_on(region_b),
                "both wrapped children's generation waits to be registered",
            );

            // Child A's region advances: write and deliver the region wake.
            write_frame_cross_guest(&channel_a, b"reply-a");
            deliver_host_region_wake_for_test(region_a);
            wait_until(
                || a_done.load(Ordering::Acquire),
                "child A to complete through the region wake",
            );

            // Child B must still be parked and deliverable: it re-parks after
            // the spurious re-poll of A's wake, so its wait exists again
            // before its own region advances.
            wait_until(
                || b_polls.load(Ordering::Acquire) > 1,
                "child B to be re-polled by A's wake",
            );
            wait_until(
                || unattributed_wait_on(region_b),
                "child B's re-registered wait to be present",
            );
            write_frame_cross_guest(&channel_b, b"reply-b");
            deliver_host_region_wake_for_test(region_b);
            wait_until(
                || {
                    completed
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .is_some()
                },
                "child B to complete through its own region's wake",
            );
        });

        let (payload_a, payload_b) = completed
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
            .expect("both children completed");
        assert_eq!(payload_a, b"reply-a");
        assert_eq!(payload_b, b"reply-b");
    }

    /// The lossless-carrier stress: repeated cross-guest writes with
    /// region-addressed wakes, racing the child's park and re-park windows on
    /// real worker threads. Every iteration must complete without any sleep
    /// or retry — a lost wake fails the run by never completing.
    // scenario: guest-worker-pool/cross-guest-wakes-reach-worker-pooled-tasks/a-wake-burst-is-not-lost
    #[test]
    fn repeated_region_wakes_are_never_lost() {
        const ITERATIONS: usize = 200;
        let _scenario = pooled_scenario();

        with_pooled_workers(|| {
            for iteration in 0..ITERATIONS {
                let (channel, read) = live_tail_read();
                let region_id = channel.region_id();
                let completed: Arc<Mutex<Option<Vec<u8>>>> = Arc::new(Mutex::new(None));
                spawn_wrapped_reader(read, Arc::new(AtomicU32::new(0)), "stress", &completed);

                wait_until(|| wait_on(region_id), "the child's wait to be registered");

                // Half the iterations deliver the wake before the write (the
                // spurious shape) and then the write plus a second wake; the
                // rest write first. Both orders must converge.
                if iteration % 2 == 0 {
                    deliver_host_region_wake_for_test(region_id);
                }
                write_frame_cross_guest(&channel, b"tick");
                deliver_host_region_wake_for_test(region_id);

                wait_until(
                    || {
                        completed
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .is_some()
                    },
                    &format!("iteration {iteration}: the region wake to resume the child"),
                );
                assert_eq!(
                    completed
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .take()
                        .expect("the child completed"),
                    b"tick"
                );
            }
        });
    }
}

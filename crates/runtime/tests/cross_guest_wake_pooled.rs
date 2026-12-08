//! Pooled cross-guest wake delivery (`guest-worker-pool`).
//!
//! The pooled twin of `cross_guest_wake`: both probe roles are built on the
//! nightly atomics path (the harness derives the recipe from the fixture's
//! manifest opt-in), so the runtime executes them on dedicated worker pools
//! and every wake travels the real pooled chain — the lossless wake bitmap,
//! the shared-wake-word park, `memory.atomic.notify`, and the host's
//! `WaitRegister`/`GenerationAdvance` routing.
//!
//! The watcher variants pin the two waker shapes a pooled task parks under:
//!
//! - the plain watcher registers its generation wait with the executor's own
//!   waker (a recoverable task id), and
//! - the wrapped watcher registers through a foreign-vtable adapter waker
//!   (the `FuturesUnordered`-child condition), so its wait names no task and
//!   is resumed by a host wake addressed to its **region** — the wrapped-
//!   waker path the pooled connector's `FuturesUnordered` forwards depend on
//!   (the pooled build deliberately keeps no per-worker ambient task to
//!   recover the id from), and
//! - the busy wrapped watcher registers the same way while a sibling task is
//!   polled on another worker and then completes — the exact condition that
//!   made any task attribution racy, pinned so it can never be relied on
//!   again.
//!
//! The remaining wake sources each have a pooled lane here: the host timer
//! thread, a host-queue handoff between two pooled guests, kernel socket
//! readiness (with the outbound drain proven to run while the guest makes no
//! further hostcall at all), and stop delivery to a pool parked with no wake
//! source.
//!
//! The scheduling-isolation lane drives a pooled guest through one long
//! reactor pass and proves the pass runs on the guest's own worker: three
//! other pooled guests' wakes land while it is still in progress. The pass
//! ends when the test opens a gate the fixture polls, so its length follows
//! the test's observations rather than a spin count: no assertion here
//! compares the guest's CPU speed with the host's wake latency, and a loaded
//! host lengthens the pass instead of failing the lane.
//!
//! The consumer is never polled by the test: the only thing that can produce
//! the `woke` log line is a wake delivered by the runtime to a pooled worker.
//!
//! `#[ignore]`d by default because they require the nightly atomics
//! toolchain and the pooled probe guests built for `wasm32-unknown-unknown`
//! (the harness builds them itself):
//!
//! ```sh
//! cargo test -p selium-runtime --test cross_guest_wake_pooled -- --ignored
//! ```

use std::io::{Read as _, Write as _};
use std::time::{Duration, Instant};

use selium_abi::{Capability, CapabilityGrant, ResourceClass, ResourceSelector};
use selium_runtime::{Runtime, SystemGuestArg, SystemGuestDescriptor};

mod common;

/// The publisher role's integer entrypoint argument.
const MODE_PUBLISHER: u64 = 0;
/// The plain watcher role's integer entrypoint argument: parks on a framed
/// read with the executor's own waker.
const MODE_WATCHER: u64 = 1;
/// The wrapped watcher role's integer entrypoint argument: parks the same
/// read behind a foreign-vtable adapter waker.
const MODE_WRAPPED_WATCHER: u64 = 4;
/// The busy wrapped watcher role's integer entrypoint argument: the wrapped
/// read registered while a sibling task is polled on another worker, which
/// then completes before the frames the watcher converges on.
const MODE_WRAPPED_WATCHER_BUSY: u64 = 5;
/// The timer role's integer entrypoint argument.
const MODE_TIMER: u64 = 6;
/// The host-queue listener role's integer entrypoint argument.
const MODE_QUEUE_LISTENER: u64 = 7;
/// The host-queue sender role's integer entrypoint argument.
const MODE_QUEUE_SENDER: u64 = 8;
/// The TCP echo role's integer entrypoint argument.
const MODE_TCP_ECHO: u64 = 9;
/// The parker role's integer entrypoint argument.
const MODE_PARKER: u64 = 10;
/// The busy echo role's integer entrypoint argument.
const MODE_BUSY_ECHO: u64 = 11;
/// The streaming wrapped-watcher role's integer entrypoint argument.
const MODE_WRAPPED_WATCHER_STREAM: u64 = 12;
/// Liveness backstop only: the publisher's cadence is 100 ms, so a converged
/// wake arrives in well under a second. The bound distinguishes a wake that
/// never lands from one that merely arrives slowly on a loaded runner.
const CONVERGENCE_BOUND: Duration = Duration::from_secs(10);
/// Liveness backstop for the socket lanes: a loopback connect, the kernel
/// poller's relay, and the guest's reply are all sub-second on an idle host.
const SOCKET_BOUND: Duration = Duration::from_secs(20);
/// The echo role's fixed-size request.
const ECHO_REQUEST: [u8; 4] = *b"ping";
/// Margin over the runtime's own worst-case stop budget for teardown
/// bookkeeping (reaping, region reclamation) once the pool has joined.
const STOP_TEARDOWN_MARGIN: Duration = Duration::from_secs(5);
/// The busy echo role's gate channel capacity, matching the fixture.
const GATE_CAPACITY: u64 = 4096;

/// Task: a pooled watcher parked on another pooled guest's channel converges
/// on a frame published by that guest, with no host re-poll: the wake rides
/// the pooled bitmap carrier end to end on real AOT artifacts.
#[test]
#[ignore = "requires the pooled wake-probe guests built on the nightly atomics path"]
fn pooled_cross_guest_write_wakes_a_parked_watcher() {
    pooled_wake_convergence(MODE_WATCHER);
}

/// Task: the wrapped-watcher variant of the same exchange — the watcher's
/// generation wait is registered through a foreign-vtable adapter waker, so
/// it names no task and delivery depends on the host addressing the wake to
/// the watcher's **region**. This is the `FuturesUnordered`-child shape the
/// pooled connector's forwards park under.
#[test]
#[ignore = "requires the pooled wake-probe guests built on the nightly atomics path"]
fn pooled_cross_guest_write_wakes_a_wrapped_watcher() {
    pooled_wake_convergence(MODE_WRAPPED_WATCHER);
}

/// Task: the wrapped watcher registers while a sibling task is polled on
/// another worker, which then completes. The pooled build reads no
/// "task being polled" ambient (on every engine revision before `e751615`
/// that cell was shared across the pool, so the attribution would have
/// named the sibling) — and a task-addressed wake naming a task that is
/// gone parks the real waiter forever. Generation wakes are
/// region-addressed; the watcher must converge regardless of what else the
/// pool was polling when it registered.
#[test]
#[ignore = "requires the pooled wake-probe guests built on the nightly atomics path"]
fn pooled_cross_guest_write_wakes_a_wrapped_watcher_registered_during_a_concurrent_poll() {
    pooled_wake_convergence(MODE_WRAPPED_WATCHER_BUSY);
}

/// Task: a pooled task parked on a host-driven deadline is resumed by the
/// timer thread's wake — the pooled carrier, with no host re-poll.
#[test]
#[ignore = "requires the pooled wake-probe guests built on the nightly atomics path"]
fn pooled_timer_deadline_wakes_a_parked_task() {
    let runtime = Runtime::default();
    let process_id = spawn_probe(&runtime, MODE_TIMER, "");
    assert!(
        runtime.multithreaded_worker_count(process_id).is_some(),
        "the timer probe must execute on a worker pool"
    );
    wait_for_log(
        &runtime,
        process_id,
        "wake-probe-mt: timer fired",
        CONVERGENCE_BOUND,
    );
    drop(runtime.stop_process(process_id));
}

/// Task: a host-queue handoff from one pooled guest wakes the pooled receiver
/// parked on `recv` — the kernel/queue wake path under workers.
#[test]
#[ignore = "requires the pooled wake-probe guests built on the nightly atomics path"]
fn pooled_host_queue_handoff_wakes_a_parked_receiver() {
    let runtime = Runtime::default();
    let listener = spawn_probe(&runtime, MODE_QUEUE_LISTENER, "");
    let shared_id = parse_queue_id(&runtime, listener, CONVERGENCE_BOUND);
    let sender = spawn_probe(&runtime, MODE_QUEUE_SENDER, &shared_id.to_string());
    for (name, process_id) in [("listener", listener), ("sender", sender)] {
        assert!(
            runtime.multithreaded_worker_count(process_id).is_some(),
            "the {name} probe must execute on a worker pool"
        );
    }
    wait_for_log(
        &runtime,
        listener,
        "wake-probe-mt: queue woke",
        CONVERGENCE_BOUND,
    );
    drop(runtime.stop_process(listener));
    drop(runtime.stop_process(sender));
}

/// Task: kernel socket readiness wakes a pooled accept and a pooled read, and
/// the guest's reply reaches the client although the handler **never makes
/// another hostcall** — it parks for good once the reply is flushed — so the
/// outbound drain was woken by the guest's own ring notify, not by a
/// hostcall-transition kick (none follows the flush). No wall-clock margin
/// is involved: a drain that only ran on a later transition would keep the
/// reply until the client's liveness backstop expired.
#[test]
#[ignore = "requires the pooled wake-probe guests built on the nightly atomics path"]
fn pooled_socket_readiness_wakes_the_guest_and_the_outbound_drain_needs_no_hostcall() {
    let runtime = Runtime::default();
    let echo = spawn_probe(&runtime, MODE_TCP_ECHO, "");
    assert!(
        runtime.multithreaded_worker_count(echo).is_some(),
        "the echo probe must execute on a worker pool"
    );
    wait_for_log(
        &runtime,
        echo,
        "wake-probe-mt: tcp bound",
        CONVERGENCE_BOUND,
    );

    let addrs = runtime.kernel().network().tcp_listener_addrs();
    assert!(!addrs.is_empty(), "no listener address registered");
    let mut client = std::net::TcpStream::connect(addrs[0]).expect("connect to guest");
    client
        .set_read_timeout(Some(SOCKET_BOUND))
        .expect("set read timeout");
    client.write_all(&ECHO_REQUEST).expect("write request");

    // The read must succeed well before the listener's parked receive
    // re-arms (its driven deadline is 30 s): a drainer that only ran on the
    // re-arm's hostcall transition would miss this bound and be caught.
    let mut response = [0_u8; ECHO_REQUEST.len()];
    client.read_exact(&mut response).expect("read echo");
    assert_eq!(
        response, ECHO_REQUEST,
        "the pooled guest must echo the request byte for byte"
    );

    // The guest records its write only after the flush, which the host
    // drainer may relay to the client first: the byte-for-byte reply above
    // is the evidence that the write happened, so this is awaited rather
    // than assumed to be visible the instant the client's read returns.
    wait_for_log(&runtime, echo, "wake-probe-mt: echo wrote", SOCKET_BOUND);
    drop(runtime.stop_process(echo));
}

/// Task: a pooled guest's long reactor pass does not occupy the kernel
/// poller thread. While the busy guest is inside its pass, three other pooled
/// guests' wakes must land: a host timer deadline, a cross-guest channel
/// write, and kernel socket readiness for a second listener. Socket wakes are
/// carried by the poller thread itself, so a pass executed inline on it — the
/// cooperative reactor's behaviour — would hold the second echo's reply until
/// the pass ended.
///
/// The assertion is ordering, and it is load-independent. The pass runs until
/// this test opens the guest's gate, so it cannot end early on a fast host:
/// it is still in progress when the wakes land (asserted from the guest's own
/// records before the gate is opened), and it would still be in progress if
/// they never landed — in which case the waits below fail at their liveness
/// backstops while the guest keeps spinning. A pass on the poller thread
/// fails the same way: the echo it holds back arrives only after the pass,
/// which here means after the gate, which the test opens last of all.
///
/// Every wake source is resident and periodic before the pass begins, so the
/// window the pass opens contains only wake delivery — no guest spawn or AOT
/// compile is racing it. The timer and channel counts are baselined when the
/// pass starts; the next firing of each must land before the gate opens.
// scenario: guest-worker-pool/system-guests-execute-on-the-worker-pool/connector-wake-does-not-monopolise-the-poller-thread
#[test]
#[ignore = "requires the pooled wake-probe guests built on the nightly atomics path"]
fn pooled_long_reactor_pass_does_not_monopolise_the_poller_thread() {
    let runtime = Runtime::default();

    // The busy guest binds first, so the single registered address is its
    // own; the second echo's address is the one added after it binds.
    let busy = spawn_probe(&runtime, MODE_BUSY_ECHO, "");
    let gate_region = parse_gate_region(&runtime, busy, CONVERGENCE_BOUND);
    // The gate is opened (one frame into the guest's gate channel) through
    // this writer once every measured wake has landed. It is attached ahead
    // of the pass so opening it is a single ring write.
    let gate = open_gate_writer(&runtime, gate_region);
    wait_for_log(
        &runtime,
        busy,
        "wake-probe-mt: tcp bound",
        CONVERGENCE_BOUND,
    );
    let before = listener_addrs(&runtime);
    let echo = spawn_probe(&runtime, MODE_TCP_ECHO, "");
    wait_for_log(
        &runtime,
        echo,
        "wake-probe-mt: tcp bound",
        CONVERGENCE_BOUND,
    );
    let busy_addr = before
        .first()
        .copied()
        .expect("the busy guest registered a listener");
    let echo_addr = listener_addrs(&runtime)
        .into_iter()
        .find(|address| !before.contains(address))
        .expect("the echo guest registered a second listener");

    // The timer and channel sources, resident and firing before the pass.
    let timer = spawn_probe(&runtime, MODE_TIMER, "");
    wait_for_log(
        &runtime,
        timer,
        "wake-probe-mt: timer fired",
        CONVERGENCE_BOUND,
    );
    let publisher = spawn_probe(&runtime, MODE_PUBLISHER, "");
    let region_id = parse_channel_region(&runtime, publisher, CONVERGENCE_BOUND);
    let watcher = spawn_probe(
        &runtime,
        MODE_WRAPPED_WATCHER_STREAM,
        &region_id.to_string(),
    );
    wait_for_log(&runtime, watcher, "wake-probe-mt: woke", CONVERGENCE_BOUND);
    for (name, process_id) in [
        ("busy", busy),
        ("echo", echo),
        ("timer", timer),
        ("publisher", publisher),
        ("watcher", watcher),
    ] {
        assert!(
            runtime.multithreaded_worker_count(process_id).is_some(),
            "the {name} probe must execute on a worker pool"
        );
    }

    // Enter the long pass: the guest reports it from inside the poll that
    // performs the work.
    let mut busy_client = std::net::TcpStream::connect(busy_addr).expect("connect to busy guest");
    busy_client
        .set_read_timeout(Some(CONVERGENCE_BOUND))
        .expect("set busy read timeout");
    busy_client
        .write_all(&ECHO_REQUEST)
        .expect("write busy request");
    wait_for_log(
        &runtime,
        busy,
        "wake-probe-mt: busy pass started",
        CONVERGENCE_BOUND,
    );
    let pass_started = Instant::now();
    let timer_baseline = count_log(&runtime, timer, "wake-probe-mt: timer fired");
    let watcher_baseline = count_log(&runtime, watcher, "wake-probe-mt: woke");

    // Socket readiness for the second guest: the kernel poller accepts the
    // connection and relays the bytes while the busy pass runs.
    let mut echo_client = std::net::TcpStream::connect(echo_addr).expect("connect to echo guest");
    echo_client
        .set_read_timeout(Some(CONVERGENCE_BOUND))
        .expect("set echo read timeout");
    echo_client
        .write_all(&ECHO_REQUEST)
        .expect("write echo request");
    let mut echoed = [0_u8; ECHO_REQUEST.len()];
    echo_client
        .read_exact(&mut echoed)
        .expect("the second echo must answer while the busy pass runs");
    assert_eq!(echoed, ECHO_REQUEST, "the second echo is byte for byte");
    let echo_landed = pass_started.elapsed();

    // The host timer thread's next deadline.
    wait_for_count(
        &runtime,
        timer,
        "wake-probe-mt: timer fired",
        timer_baseline,
        CONVERGENCE_BOUND,
    );
    let timer_landed = pass_started.elapsed();

    // The next cross-guest channel write.
    wait_for_count(
        &runtime,
        watcher,
        "wake-probe-mt: woke",
        watcher_baseline,
        CONVERGENCE_BOUND,
    );
    let watcher_landed = pass_started.elapsed();

    // Every wake landed while the pass was still in progress: the guest has
    // not recorded the pass ending, and it cannot until the gate opens.
    let landed = observe_logs(&runtime, busy);
    assert!(
        !landed
            .iter()
            .any(|message| message.contains("wake-probe-mt: busy pass done")),
        "the pass ended before every wake landed, so it was too short to \
         prove anything (socket at {echo_landed:?}, timer at \
         {timer_landed:?}, channel at {watcher_landed:?} into the pass): \
         {landed:?}"
    );

    // Open the gate: the pass ends, and the busy guest answers.
    gate.write_frame(b"release", 0, 0)
        .expect("open the busy guest's gate");
    let mut busy_echoed = [0_u8; ECHO_REQUEST.len()];
    busy_client
        .read_exact(&mut busy_echoed)
        .expect("the busy guest answers once the gate opens");
    assert_eq!(busy_echoed, ECHO_REQUEST);
    wait_for_log(
        &runtime,
        busy,
        "wake-probe-mt: busy pass done",
        CONVERGENCE_BOUND,
    );

    for process_id in [busy, echo, timer, publisher, watcher] {
        drop(runtime.stop_process(process_id));
    }
}

/// Attaches to the busy echo role's gate channel and opens a writer over it.
/// One frame on this writer advances the channel's generation, which is what
/// the fixture's pass polls between slices of busy-work.
fn open_gate_writer(runtime: &Runtime, gate_region: u64) -> selium_shm::layout::RingWriter {
    let backend: std::sync::Arc<dyn selium_memory::MappingBackend> = std::sync::Arc::new(
        runtime
            .kernel()
            .memory()
            .attach_backend(gate_region)
            .expect("attach the busy guest's gate channel"),
    );
    selium_shm::layout::RingWriter::open(backend, GATE_CAPACITY).expect("open the gate writer")
}

/// Waits for the busy echo role to announce its gate channel, returning the
/// region id.
#[expect(clippy::panic, reason = "test helper")]
fn parse_gate_region(runtime: &Runtime, process_id: u64, timeout: Duration) -> u64 {
    let start = Instant::now();
    let mut seen = Vec::new();
    while start.elapsed() < timeout {
        for message in observe_logs(runtime, process_id) {
            if let Some(region_id) = message
                .strip_prefix("wake-probe-mt: gate ")
                .and_then(|rest| rest.trim().parse::<u64>().ok())
            {
                return region_id;
            }
            seen.push(message);
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("timed out waiting for the busy guest's gate announcement; got {seen:?}");
}

/// Returns how many of the guest's mirrored log records contain `needle`.
fn count_log(runtime: &Runtime, process_id: u64, needle: &str) -> usize {
    observe_logs(runtime, process_id)
        .iter()
        .filter(|message| message.contains(needle))
        .count()
}

/// Waits until the guest holds more than `baseline` records containing
/// `needle`: the next landing of a periodic source after a baseline was taken.
fn wait_for_count(
    runtime: &Runtime,
    process_id: u64,
    needle: &str,
    baseline: usize,
    timeout: Duration,
) {
    let start = Instant::now();
    loop {
        if count_log(runtime, process_id, needle) > baseline {
            return;
        }
        assert!(
            start.elapsed() < timeout,
            "timed out waiting for the next {needle:?} past {baseline} from process \
             {process_id}; logs: {:?}; activity: {:#?}",
            observe_logs(runtime, process_id),
            runtime.activity_log()
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Returns every loopback address the kernel poller currently serves.
fn listener_addrs(runtime: &Runtime) -> Vec<std::net::SocketAddr> {
    runtime.kernel().network().tcp_listener_addrs()
}

/// Task: stop delivery reaches every worker of a pool parked with no wake
/// source, and the pool joins without a wedge.
#[test]
#[ignore = "requires the pooled wake-probe guests built on the nightly atomics path"]
fn pooled_stop_reaches_a_pool_parked_with_no_wake_source() {
    let runtime = Runtime::default();
    let parker = spawn_probe(&runtime, MODE_PARKER, "");
    assert!(
        runtime.multithreaded_worker_count(parker).is_some(),
        "the parker probe must execute on a worker pool"
    );
    wait_for_log(&runtime, parker, "wake-probe-mt: parked", CONVERGENCE_BOUND);

    // The bound is the runtime's own worst-case stop budget plus teardown
    // bookkeeping: a pool provisioned under scheduling delay may take the
    // extended budget to join, and that is a clean stop, not a slow one.
    let stop_bound = runtime.pool_stop_budget_ceiling() + STOP_TEARDOWN_MARGIN;
    let started = Instant::now();
    runtime.stop_process(parker).expect("stop the parked pool");
    assert!(
        started.elapsed() < stop_bound,
        "stop delivery must reach every parked worker inside the stop budget"
    );
    assert!(
        !runtime.is_guest_resident(parker),
        "the stopped pool must be reclaimed"
    );
    assert!(
        !runtime
            .activity_log()
            .iter()
            .any(|event| { event.process_id == Some(parker) && event.message.contains("wedged") }),
        "a pool parked on the shared wake word must stop cleanly: {:?}",
        runtime.activity_log()
    );
}

/// Waits until `needle` appears in the guest's mirrored log, returning every
/// message held; on timeout the panic names the owing guest and its logs.
fn wait_for_log(
    runtime: &Runtime,
    process_id: u64,
    needle: &str,
    timeout: Duration,
) -> Vec<String> {
    let start = Instant::now();
    loop {
        let logs = observe_logs(runtime, process_id);
        if logs.iter().any(|message| message.contains(needle)) {
            return logs;
        }
        assert!(
            start.elapsed() < timeout,
            "timed out waiting for {needle:?} from process {process_id}; logs: {logs:?}; \
             activity: {:#?}",
            runtime.activity_log()
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Waits for the queue listener to announce its shared id.
#[expect(clippy::panic, reason = "test helper")]
fn parse_queue_id(runtime: &Runtime, process_id: u64, timeout: Duration) -> u64 {
    let start = Instant::now();
    let mut seen = Vec::new();
    while start.elapsed() < timeout {
        for message in observe_logs(runtime, process_id) {
            if let Some(shared_id) = message
                .strip_prefix("wake-probe-mt: queue listening ")
                .and_then(|rest| rest.trim().parse::<u64>().ok())
            {
                return shared_id;
            }
            seen.push(message);
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("timed out waiting for the queue announcement; got {seen:?}");
}

/// Runs one publisher/watcher exchange with both roles pooled, asserting
/// along the way that the runtime really provisioned worker pools for them
/// (the pooled carrier is otherwise untested: a cooperative fallback would
/// pass the exchange through the host's re-poll).
fn pooled_wake_convergence(watcher_mode: u64) {
    let runtime = Runtime::default();

    let publisher_id = spawn_probe(&runtime, MODE_PUBLISHER, "");
    let region_id = parse_channel_region(&runtime, publisher_id, CONVERGENCE_BOUND);

    // The consumer's blocking reader starts at the live tail, so it parks on
    // an empty tail and its wake can only come from a publish that happens
    // *after* it attached.
    let watcher_id = spawn_probe(&runtime, watcher_mode, &region_id.to_string());

    // Both roles must actually be pooled: the exchange proves the pooled
    // carrier only if no cooperative re-poll can be delivering the wake.
    for (name, process_id) in [("publisher", publisher_id), ("watcher", watcher_id)] {
        assert!(
            runtime.multithreaded_worker_count(process_id).is_some(),
            "the {name} probe must execute on a worker pool"
        );
    }

    // The watcher starts at the live tail and has no other wake source. Its
    // own `woke` record is therefore behavioural evidence of this publish;
    // the bound only distinguishes a missing wake.
    let deadline = Instant::now() + CONVERGENCE_BOUND;
    loop {
        let logs = common::observe_logs(&runtime, watcher_id);
        if logs
            .iter()
            .any(|message| message.contains("wake-probe-mt: woke"))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the pooled watcher never converged; publisher logs: {:?}; \
             watcher logs: {:?}; activity: {:#?}",
            common::observe_logs(&runtime, publisher_id),
            logs,
            runtime.activity_log()
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    runtime.stop_process(publisher_id).expect("stop publisher");
    // The watcher's entrypoint returns after its frame, so its pool exits and
    // the runtime reaps it on its own; an already-exited watcher is the
    // expected outcome of convergence, not a failure to clean up.
    drop(runtime.stop_process(watcher_id));
}

/// Drains the guest's log mirror and returns the decoded messages.
fn observe_logs(runtime: &Runtime, process_id: u64) -> Vec<String> {
    common::observe_logs(runtime, process_id)
}

/// Waits for the publisher to announce its channel, returning the region id.
#[expect(clippy::panic, reason = "test helper")]
fn parse_channel_region(runtime: &Runtime, process_id: u64, timeout: Duration) -> u64 {
    let start = Instant::now();
    let mut seen = Vec::new();
    while start.elapsed() < timeout {
        for message in observe_logs(runtime, process_id) {
            if let Some(region_id) = message
                .strip_prefix("wake-probe-mt: channel ")
                .and_then(|rest| rest.trim().parse::<u64>().ok())
            {
                return region_id;
            }
            seen.push(message);
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("timed out waiting for the publisher's channel announcement; got {seen:?}");
}

fn probe_descriptor(mode: u64, region_id: &str) -> SystemGuestDescriptor {
    SystemGuestDescriptor {
        name: format!("wake-probe-mt-{mode}"),
        module_id: format!("wake-probe-mt-{mode}-module"),
        module_bytes: common::read_guest_wasm("selium-wake-probe-mt", "selium_wake_probe_mt.wasm"),
        entrypoint: "wake_probe_mt".to_string(),
        arguments: vec![
            SystemGuestArg::Integer(mode),
            SystemGuestArg::Pointer(region_id.as_bytes().to_vec()),
        ],
        grants: grants_for(mode),
        tenant: None,
        discovery_service: false,
        readiness_milestones: Vec::new(),
        handlers: Vec::new(),
    }
}

/// The grants a probe role needs. Every role maps shared memory; the queue
/// roles need the host-queue capability, and the socket role needs the network
/// listener/stream classes plus the bind-created host queue.
fn grants_for(mode: u64) -> Vec<CapabilityGrant> {
    let mut grants = vec![CapabilityGrant::new(
        Capability::SharedMemory,
        vec![ResourceSelector::ResourceClass(ResourceClass::SharedRegion)],
    )];
    match mode {
        MODE_QUEUE_LISTENER | MODE_QUEUE_SENDER => grants.push(CapabilityGrant::new(
            Capability::HostQueue,
            vec![ResourceSelector::ResourceClass(ResourceClass::HostQueue)],
        )),
        MODE_TCP_ECHO | MODE_BUSY_ECHO => {
            // Selectors within one grant are ANDed, so listener and stream
            // access need separate grants.
            grants.push(CapabilityGrant::new(
                Capability::Network,
                vec![ResourceSelector::ResourceClass(ResourceClass::TcpListener)],
            ));
            grants.push(CapabilityGrant::new(
                Capability::Network,
                vec![ResourceSelector::ResourceClass(ResourceClass::TcpStream)],
            ));
            grants.push(CapabilityGrant::new(
                Capability::HostQueue,
                vec![ResourceSelector::ResourceClass(ResourceClass::HostQueue)],
            ));
        }
        _ => {}
    }
    grants
}

/// Spawns the probe guest in `mode`, failing loudly with the activity log
/// (which carries the guest's own log records) when the entrypoint errors.
#[expect(
    clippy::panic,
    reason = "test helper: a failed entrypoint is a test failure"
)]
fn spawn_probe(runtime: &Runtime, mode: u64, region_id: &str) -> u64 {
    let descriptor = probe_descriptor(mode, region_id);
    match runtime.spawn_system_guest(descriptor) {
        Ok(bootstrapped) => bootstrapped.process_id,
        Err(error) => panic!(
            "spawn probe guest: {error}; activity: {:#?}",
            runtime.activity_log()
        ),
    }
}

// --- Spec traceability (scripts/check-traceability.sh) -------------------
// These tests are the evidence for the `guest-worker-pool` delta scenarios.
// One scenario may be claimed by several tests; the annotation lives next
// to the evidence.

//! Pooled cross-guest wake probe fixture guest.
//!
//! The pooled twin of `selium-wake-probe`: same roles, built on the atomics
//! path so the module exports the worker entry and the runtime provisions a
//! worker pool. Used by the `selium-runtime` `cross_guest_wake_pooled`
//! integration test to verify the pooled wake chain end to end on real
//! artifacts: the lossless wake-bitmap carrier, the shared-wake-word park,
//! and — for [`MODE_WRAPPED_WATCHER`] — a future adapter's wrapped waker,
//! whose generation wait names no task and is resumed by a host wake
//! addressed to the **region** that advanced.
//!
//! Roles, selected by the integer entrypoint argument:
//!
//! - [`MODE_PUBLISHER`] creates a channel, announces its region id, then
//!   publishes one frame per interval forever.
//! - [`MODE_WATCHER`] attaches to an announced region id and parks on a
//!   framed read. Its reader starts at the live tail, so it can only be
//!   woken by a frame published *after* it attached.
//! - [`MODE_WRAPPED_WATCHER`] parks the same read behind a foreign-vtable
//!   waker that forwards wakes to the task's own waker — the
//!   `FuturesUnordered`-child shape whose wait registration cannot recover
//!   the task id from the waker, so the wake that resumes it must be
//!   addressed to its region rather than to a task.
//! - [`MODE_WRAPPED_WATCHER_STREAM`] is the wrapped watcher without the
//!   one-frame exit: it reports every frame, so a test can tell a wake that
//!   landed inside a measured window from the ones before it.
//! - [`MODE_WRAPPED_WATCHER_BUSY`] does the same while a sibling task is
//!   polled on another worker and then completes: the condition under which
//!   any per-worker "task being polled" attribution would be racy, which is
//!   why generation wakes never depend on task identity.
//! - [`MODE_TIMER`] parks on a host-driven deadline, reports every time the
//!   timer thread's wake resumes it, and re-arms forever.
//! - [`MODE_QUEUE_LISTENER`] creates a host connection queue, announces it,
//!   and parks on `recv`; [`MODE_QUEUE_SENDER`] attaches to the announced
//!   queue and sends one value — the host-queue handoff wake.
//! - [`MODE_TCP_ECHO`] binds an ephemeral loopback listener and echoes one
//!   fixed-size request per connection; the handler then parks for good with
//!   no further hostcall, so the reply must reach the client without any
//!   later guest→host transition to kick the outbound drain.
//! - [`MODE_PARKER`] parks forever with no wake source, for stop delivery.
//! - [`MODE_BUSY_ECHO`] answers one request per connection only after a long
//!   synchronous reactor pass: no `await` and no hostcall for the whole
//!   pass, so the work occupies one of the guest's own workers. The pass ends
//!   when the test opens a **gate** (a frame written into a channel this role
//!   announces), which the pass polls with a plain shared-memory load — so
//!   its length follows the test's observations instead of a spin count, and
//!   a loaded host stretches it rather than inverting the ordering under
//!   test.

use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, Waker},
};

use anyhow::{Context as _, bail};
use selium_guest::{
    AttachDeclarationScope, Instant, ResourceClass, ResourceListener, ResourceSender, TcpListener,
    Timer, declare_attachable_by_resolution, entrypoint, info, process_id,
    record_resolved_resource_for, spawn, warn,
};
use selium_shm::{Channel, ChannelBackpressure, ShmTransport};
use selium_wire::framed::{FramedRead, FramedWrite};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

/// Ring data capacity for the probe channel.
const CHANNEL_CAPACITY: u64 = 4096;
/// The publisher role: create the channel and publish frames.
const MODE_PUBLISHER: u64 = 0;
/// The watcher role: attach to the publisher's channel and park on a read.
const MODE_WATCHER: u64 = 1;
/// The wrapped-watcher role: park the read behind a foreign-vtable waker.
const MODE_WRAPPED_WATCHER: u64 = 4;
/// The busy wrapped-watcher role: the same wrapped read, registered while a
/// sibling task is being polled on another worker, which then completes
/// before the first frame is published.
///
/// This is the condition that broke task attribution on the pooled build:
/// on every engine revision before the pinned `e751615` a
/// `__tls_base`-relative thread-local was shared across worker invocations,
/// so a "task being polled" slot read as an ambient fallback reported the
/// sibling — and once the sibling was gone, a task-addressed wake named a
/// dead task and the watcher parked forever. Generation wakes are
/// region-addressed now; this mode proves that on real artifacts.
const MODE_WRAPPED_WATCHER_BUSY: u64 = 5;
/// The timer role: park on a host-driven deadline, report, and re-arm.
const MODE_TIMER: u64 = 6;
/// The host-queue listener role: create a connection queue, announce it, and
/// park on `recv`.
const MODE_QUEUE_LISTENER: u64 = 7;
/// The host-queue sender role: attach to an announced queue and send.
const MODE_QUEUE_SENDER: u64 = 8;
/// The TCP echo role: bind an ephemeral loopback listener, echo one request
/// per connection, then park without a further hostcall.
const MODE_TCP_ECHO: u64 = 9;
/// The parker role: park forever with no wake source.
const MODE_PARKER: u64 = 10;
/// The busy echo role: answer one request per connection after a long
/// synchronous pass inside the handler's poll.
const MODE_BUSY_ECHO: u64 = 11;
/// The streaming wrapped-watcher role: the wrapped read in a loop, reporting
/// every frame.
const MODE_WRAPPED_WATCHER_STREAM: u64 = 12;
/// Delay the timer role arms before parking on its deadline.
const TIMER_DELAY: std::time::Duration = std::time::Duration::from_millis(200);
/// Request size the echo role answers, byte for byte.
const ECHO_LEN: usize = 4;
/// Busy-work the busy echo role performs between two looks at its gate. A
/// slice, not the pass: the pass runs slices until the test opens the gate,
/// so this only sets how soon the pass notices (tens of milliseconds).
const BUSY_PASS_SLICE: u64 = 50_000_000;
/// Ring data capacity of the busy echo role's gate channel. The test opens a
/// `RingWriter` over the same region with the same capacity.
const GATE_CAPACITY: u64 = 4096;
/// Publish cadence of the publisher role.
const PUBLISH_INTERVAL_NANOS: u64 = 100_000_000;
/// Busy-work iterations the sibling runs per yield: long enough for a
/// concurrent registration on another worker to overlap its polls.
const SIBLING_SPIN: u64 = 200_000;
/// Rounds the sibling spins for before it completes. The publisher's first
/// frame lands within one cadence of the watcher attaching, so the sibling
/// is still alive while the watcher registers (its whole point) and has
/// completed well before the frame the watcher is waiting on arrives after
/// its re-park — the watcher only converges on a frame published *after* it
/// registered, and it re-registers on every spurious re-poll.
const SIBLING_ROUNDS: u64 = 60;
/// Busy-work the watcher performs in its first poll before registering: it
/// widens the window in which the sibling's polls on another worker
/// interleave with the watcher's own.
const WATCHER_SPIN: u64 = 400_000;

/// Burns `iterations` of busy-work. Deliberately non-optimisable so the
/// sibling occupies its worker across the watcher's registration.
fn spin(iterations: u64) {
    let mut sink = 0_u64;
    for index in 0..iterations {
        sink = sink.wrapping_add(index.rotate_left((index & 7) as u32));
    }
    std::hint::black_box(&sink);
}

/// A foreign-vtable waker that forwards wakes to an inner waker: the
/// `FuturesUnordered`-child condition. The executor cannot recover a task
/// id from it, so a generation wait registered under it is unattributed and
/// is reached by the region-addressed host wake through the stored waker.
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

/// A future that polls the inner framed read with a **wrapped** waker: the
/// registration the read parks on carries the wrapped waker, never the
/// executor's own. With `spin_first`, the first poll performs busy-work
/// before registering, so a sibling task's polls on another worker overlap
/// the registration (see [`MODE_WRAPPED_WATCHER_BUSY`]).
struct WrappedRead {
    read: FramedRead<ShmTransport>,
    spin_first: bool,
}

impl std::future::Future for WrappedRead {
    type Output = anyhow::Result<Vec<u8>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if this.spin_first {
            this.spin_first = false;
            spin(WATCHER_SPIN);
        }
        let child_waker = Waker::from(Arc::new(ForwardingWake(std::sync::Mutex::new(
            cx.waker().clone(),
        ))));
        let mut child_cx = Context::from_waker(&child_waker);
        let mut read = std::pin::pin!(this.read.read_frame_async());
        match read.as_mut().poll(&mut child_cx) {
            Poll::Ready(Ok((payload, _tag, _flags))) => Poll::Ready(Ok(payload)),
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(error)) => {
                Poll::Ready(Err(anyhow::anyhow!("wrapped read failed: {error}")))
            }
        }
    }
}

/// Creates a channel, announces its region id, and declares it attachable so
/// a watcher peer can record a resolve and attach — a peer attach is
/// authorised, not privileged.
fn announced_channel() -> anyhow::Result<Channel> {
    let channel = Channel::create(CHANNEL_CAPACITY, ChannelBackpressure::Park)
        .context("wake-probe-mt: create")?;
    let region_id = channel.region_id();
    info!("wake-probe-mt: channel {region_id}");
    declare_attachable_by_resolution(
        ResourceClass::SharedRegion,
        region_id,
        AttachDeclarationScope::Any,
    )
    .context("wake-probe-mt: declare attachable")?;
    Ok(channel)
}

/// Creates the channel, announces its region id, and publishes forever.
async fn publisher() -> anyhow::Result<()> {
    let channel = announced_channel()?;
    let transport = ShmTransport::new(&channel, &channel).context("wake-probe-mt: transport")?;
    let mut write = FramedWrite::new(transport);
    let mut sequence: u32 = 0;
    loop {
        let payload = format!("tick-{sequence}");
        write
            .write_frame_with_flags_async(payload.as_bytes(), sequence, 0)
            .await
            .context("wake-probe-mt: publish")?;
        // One log line per publish: the test uses these as the publisher's
        // liveness signal and to time the consumer's wake against the
        // publish that caused it.
        info!("wake-probe-mt: tick {sequence}");
        sequence = sequence.wrapping_add(1);

        let now = Instant::now().context("wake-probe-mt: clock")?;
        let deadline = now
            .checked_add(std::time::Duration::from_nanos(PUBLISH_INTERVAL_NANOS))
            .unwrap_or(Instant::MAX);
        Timer::new(deadline).await?;
    }
}

/// Parks on a host-driven deadline and reports every time the timer thread's
/// wake resumes the task, re-arming forever. Periodic on purpose: a test that
/// measures a window takes a baseline count when the window opens and waits
/// for the next firing, so no arming has to race the window.
async fn timer_role() -> anyhow::Result<()> {
    let mut firing = 0_u64;
    loop {
        let now = Instant::now().context("wake-probe-mt: clock")?;
        let deadline = now
            .checked_add(TIMER_DELAY)
            .context("wake-probe-mt: deadline")?;
        info!("wake-probe-mt: timer armed");
        Timer::new(deadline).await?;
        info!("wake-probe-mt: timer fired {firing}");
        firing = firing.wrapping_add(1);
    }
}

/// Creates a host connection queue, declares it attachable so a peer sender
/// is admitted, announces its shared id, and parks until a handoff arrives.
async fn queue_listener_role() -> anyhow::Result<()> {
    let listener = ResourceListener::create().context("wake-probe-mt: listener create")?;
    let shared_id = listener.descriptor().shared_id;
    declare_attachable_by_resolution(
        ResourceClass::HostQueue,
        shared_id,
        AttachDeclarationScope::Any,
    )
    .context("wake-probe-mt: declare queue attachable")?;
    info!("wake-probe-mt: queue listening {shared_id}");
    let connection = listener.recv().await.context("wake-probe-mt: queue recv")?;
    info!("wake-probe-mt: queue woke {}", connection.client_process_id);
    Ok(())
}

/// Attaches to an announced queue (`"<shared_id>"`) and sends one value.
async fn queue_sender_role(argument: &str) -> anyhow::Result<()> {
    let shared_id = argument
        .parse::<u64>()
        .context("wake-probe-mt: queue id is not a u64")?;
    record_resolved_resource_for(ResourceClass::HostQueue, shared_id, process_id())
        .context("wake-probe-mt: record queue resolve")?;
    let sender = ResourceSender::attach(shared_id).context("wake-probe-mt: queue attach")?;
    sender.send(1).await.context("wake-probe-mt: queue send")?;
    info!("wake-probe-mt: queue sent");
    Ok(())
}

/// Binds an ephemeral loopback listener and echoes one fixed-size request per
/// connection. Once the reply is flushed the handler parks for good: it makes
/// no further hostcall, so nothing after the flush can kick the host's
/// outbound drain. The reply must therefore be carried by the guest's own
/// ring notify alone.
async fn tcp_echo_role() -> anyhow::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").context("wake-probe-mt: tcp bind")?;
    info!("wake-probe-mt: tcp bound");
    loop {
        let mut stream = match listener.accept().await {
            Ok(stream) => stream,
            Err(error) => {
                warn!("wake-probe-mt: accept failed: {error}");
                continue;
            }
        };
        info!("wake-probe-mt: tcp accepted");
        spawn(async move {
            let mut request = [0_u8; ECHO_LEN];
            if let Err(error) = stream.read_exact(&mut request).await {
                warn!("wake-probe-mt: read failed: {error}");
                return;
            }
            if let Err(error) = stream.write_all(&request).await {
                warn!("wake-probe-mt: write failed: {error}");
                return;
            }
            if let Err(error) = stream.flush().await {
                warn!("wake-probe-mt: flush failed: {error}");
                return;
            }
            info!("wake-probe-mt: echo wrote");
            // No hostcall from here on: only stop delivery ends this task.
            std::future::pending::<()>().await;
        });
    }
}

/// Answers one fixed-size request per connection, but only after a long
/// synchronous pass: the handler reads the request, reports that the pass is
/// starting, and then runs busy-work without an `await` or a hostcall before
/// it writes the reply. On a worker pool the pass occupies one of the
/// guest's own workers; executed inline on the kernel poller thread it would
/// hold every other guest's socket wake until it ended.
///
/// The pass ends when the test opens the gate — writes a frame into the
/// channel announced as `wake-probe-mt: gate <region>` — which this role
/// notices by polling the channel's generation word between slices of
/// busy-work (a shared-memory load, not a hostcall). The pass therefore
/// lasts exactly as long as the test needs to land the wakes it measures,
/// whatever the host's load; the stop word is polled the same way so a
/// teardown never waits out its budget on a spinning worker. Connections are
/// served one at a time: the lane that drives this role connects once.
async fn busy_echo_role() -> anyhow::Result<()> {
    let gate = Channel::create(GATE_CAPACITY, ChannelBackpressure::Park)
        .context("wake-probe-mt: gate create")?;
    info!("wake-probe-mt: gate {}", gate.region_id());
    let gate_generation = gate
        .ring()
        .region()
        .load_generation()
        .context("wake-probe-mt: gate generation")?;
    let gate_open = move || {
        gate.ring()
            .region()
            .load_generation()
            .map(|generation| generation != gate_generation)
            .unwrap_or(true)
    };

    let listener = TcpListener::bind("127.0.0.1:0").context("wake-probe-mt: busy bind")?;
    info!("wake-probe-mt: tcp bound");
    loop {
        let mut stream = match listener.accept().await {
            Ok(stream) => stream,
            Err(error) => {
                warn!("wake-probe-mt: busy accept failed: {error}");
                continue;
            }
        };
        let mut request = [0_u8; ECHO_LEN];
        if let Err(error) = stream.read_exact(&mut request).await {
            warn!("wake-probe-mt: busy read failed: {error}");
            continue;
        }
        // Logged from inside the same poll that performs the pass: once this
        // record is visible the pass has begun.
        info!("wake-probe-mt: busy pass started");
        while !gate_open() && !selium_guest::stop_requested() {
            spin(BUSY_PASS_SLICE);
        }
        info!("wake-probe-mt: busy pass done");
        if let Err(error) = stream.write_all(&request).await {
            warn!("wake-probe-mt: busy write failed: {error}");
            continue;
        }
        if let Err(error) = stream.flush().await {
            warn!("wake-probe-mt: busy flush failed: {error}");
            continue;
        }
        info!("wake-probe-mt: busy echo wrote");
    }
}

/// Parks forever with no wake source: only stop delivery can end it.
async fn parker_role() -> anyhow::Result<()> {
    info!("wake-probe-mt: parked");
    std::future::pending::<()>().await;
    Ok(())
}

#[entrypoint]
async fn wake_probe_mt(mode: u64, region: (u64, u64)) -> anyhow::Result<()> {
    drop(selium_guest::log::init());
    match mode {
        MODE_PUBLISHER => publisher().await,
        MODE_TIMER => timer_role().await,
        MODE_QUEUE_LISTENER => queue_listener_role().await,
        MODE_QUEUE_SENDER => {
            // SAFETY: the runtime wrote these bytes into this guest's linear
            // memory for this entrypoint invocation.
            let argument = unsafe { selium_guest::args::str(region.0, region.1) }
                .context("wake-probe-mt: queue id argument")?;
            queue_sender_role(argument).await
        }
        MODE_TCP_ECHO => tcp_echo_role().await,
        MODE_BUSY_ECHO => busy_echo_role().await,
        MODE_PARKER => parker_role().await,
        MODE_WRAPPED_WATCHER_STREAM => {
            // SAFETY: the runtime wrote these bytes into this guest's linear
            // memory for this entrypoint invocation.
            let region_id = unsafe { selium_guest::args::str(region.0, region.1) }
                .context("wake-probe-mt: region id argument")?
                .parse::<u64>()
                .context("wake-probe-mt: region id is not a u64")?;
            watcher_stream(region_id).await
        }
        MODE_WATCHER | MODE_WRAPPED_WATCHER | MODE_WRAPPED_WATCHER_BUSY => {
            // SAFETY: the runtime wrote these bytes into this guest's linear
            // memory for this entrypoint invocation.
            let region_id = unsafe { selium_guest::args::str(region.0, region.1) }
                .context("wake-probe-mt: region id argument")?
                .parse::<u64>()
                .context("wake-probe-mt: region id is not a u64")?;
            if mode == MODE_WRAPPED_WATCHER_BUSY {
                // A sibling occupies another worker with its own polls while
                // the watcher registers, then completes — leaving whatever
                // task id a shared "task being polled" slot last held gone
                // by the time the frames the watcher converges on arrive.
                let sibling = spawn(async move {
                    for _ in 0..SIBLING_ROUNDS {
                        spin(SIBLING_SPIN);
                        selium_guest::yield_now().await;
                    }
                });
                watcher(region_id, true, true).await?;
                sibling.await;
                Ok(())
            } else {
                watcher(region_id, mode == MODE_WRAPPED_WATCHER, false).await
            }
        }
        other => bail!("wake-probe-mt: unknown mode {other}"),
    }
}

/// Attaches to `region_id` and reports every frame, each read parked behind
/// a foreign-vtable waker: a periodic cross-guest wake source whose landings
/// a test can count inside a measured window.
async fn watcher_stream(region_id: u64) -> anyhow::Result<()> {
    record_resolved_resource_for(ResourceClass::SharedRegion, region_id, process_id())
        .context("wake-probe-mt: record resolve")?;
    let channel = Channel::attach(region_id).context("wake-probe-mt: attach")?;
    let transport = ShmTransport::new(&channel, &channel).context("wake-probe-mt: transport")?;
    let read = FramedRead::new(transport);
    info!("wake-probe-mt: watching");
    let mut received = 0_u64;
    // Pinned once and polled by reference: each landing is one more poll of
    // the same wrapped read, so every frame is parked behind the same
    // foreign-vtable waker shape.
    let mut read = std::pin::pin!(WrappedRead {
        read,
        spin_first: false,
    });
    loop {
        let payload = read.as_mut().await?;
        info!(
            "wake-probe-mt: woke {received} {}",
            String::from_utf8_lossy(&payload).trim()
        );
        received = received.wrapping_add(1);
    }
}

/// Attaches to `region_id` and parks until a frame arrives, then logs it.
///
/// With `wrapped`, the read is driven behind a foreign-vtable waker so the
/// generation wait it parks on carries no task id — the wrapped-adapter
/// condition the pooled wake path must survive without any ambient-task
/// attribution. With `busy`, the first poll also performs busy-work before
/// registering (see [`MODE_WRAPPED_WATCHER_BUSY`]).
async fn watcher(region_id: u64, wrapped: bool, busy: bool) -> anyhow::Result<()> {
    record_resolved_resource_for(ResourceClass::SharedRegion, region_id, process_id())
        .context("wake-probe-mt: record resolve")?;
    let channel = Channel::attach(region_id).context("wake-probe-mt: attach")?;
    let transport = ShmTransport::new(&channel, &channel).context("wake-probe-mt: transport")?;
    let read = FramedRead::new(transport);
    info!("wake-probe-mt: watching");

    let payload = if wrapped {
        WrappedRead {
            read,
            spin_first: busy,
        }
        .await?
    } else {
        let mut read = read;
        read.read_frame_async()
            .await
            .map(|(payload, _tag, _flags)| payload)
            .context("wake-probe-mt: read frame")?
    };
    info!(
        "wake-probe-mt: woke {}",
        String::from_utf8_lossy(&payload).trim()
    );
    Ok(())
}

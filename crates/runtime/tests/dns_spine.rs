//! DNS resolution spine test.
//!
//! Deploys the real `selium-discovery`, `selium-connector-dns`, and
//! `selium-dns-demo` WASM guests against a loopback fake DNS resolver and
//! asserts the resolution data path end-to-end: the connector creates its own
//! listener and self-registers the `dns/resolve` route (under its
//! host-issued route claim), and the demo guest resolves `example.test`
//! through discovery (lookup `dns/resolve` → typed `DnsQuery` → UDP/53 →
//! typed `DnsResponse`) and then connects to the resolved literal.
//!
//! `#[ignore]`d by default because it requires the guests built for
//! `wasm32-unknown-unknown` first:
//!
//! ```sh
//! cargo build --release --target wasm32-unknown-unknown -p selium-discovery -p selium-connector-dns -p selium-dns-demo
//! cargo test -p selium-runtime --test dns_spine -- --ignored
//! ```

use std::time::{Duration, Instant};

use selium_abi::{Capability, CapabilityGrant, ResourceClass, ResourceSelector};
use selium_runtime::{
    ReadinessMilestoneDeclaration, ReadinessTrigger, Runtime, RuntimeConfig, SystemGuestArg,
    SystemGuestDescriptor,
};

mod common;

fn connector_descriptor(module_bytes: Vec<u8>, resolver: String) -> SystemGuestDescriptor {
    SystemGuestDescriptor {
        name: "dns-connector".to_string(),
        module_id: "dns-connector-module".to_string(),
        module_bytes,
        entrypoint: "dns_connector".to_string(),
        // Only the resolver pointer argument: bootstrap prepends the discovery
        // handle for this Context-first entrypoint.
        arguments: vec![SystemGuestArg::Pointer(resolver.into_bytes())],
        grants: vec![
            CapabilityGrant::new(
                Capability::Network,
                vec![ResourceSelector::ResourceClass(ResourceClass::UdpSocket)],
            ),
            CapabilityGrant::new(
                Capability::SharedMemory,
                vec![ResourceSelector::ResourceClass(ResourceClass::SharedRegion)],
            ),
            CapabilityGrant::new(
                Capability::HostQueue,
                vec![ResourceSelector::ResourceClass(ResourceClass::HostQueue)],
            ),
            // Self-registration in the root namespace requires the capability.
            CapabilityGrant::new(
                Capability::RouteClaim,
                vec![ResourceSelector::Uri("sel:///dns/resolve".to_string())],
            ),
        ],
        tenant: None,
        discovery_service: false,
        // The connector's UDP bind is its host-visible startup step: a
        // connector that exits before it (a bad resolver argument) fails
        // bootstrap by name instead of being reported resident.
        readiness_milestones: vec![ReadinessMilestoneDeclaration::startup(
            "listener-bound",
            ReadinessTrigger::ListenerBound,
        )],
        handlers: Vec::new(),
    }
}

fn connector_wasm() -> Vec<u8> {
    read_wasm("selium-connector-dns", "selium_connector_dns.wasm")
}

fn demo_descriptor(module_bytes: Vec<u8>, connect: String) -> SystemGuestDescriptor {
    SystemGuestDescriptor {
        name: "dns-demo".to_string(),
        module_id: "dns-demo-module".to_string(),
        module_bytes,
        entrypoint: "resolve_demo".to_string(),
        // Only the connect pointer argument: bootstrap prepends the discovery
        // handle for this Context-first entrypoint.
        arguments: vec![SystemGuestArg::Pointer(connect.into_bytes())],
        grants: vec![
            CapabilityGrant::new(
                Capability::Network,
                vec![ResourceSelector::ResourceClass(ResourceClass::TcpStream)],
            ),
            CapabilityGrant::new(
                Capability::SharedMemory,
                vec![ResourceSelector::ResourceClass(ResourceClass::SharedRegion)],
            ),
            CapabilityGrant::new(
                Capability::HostQueue,
                vec![ResourceSelector::ResourceClass(ResourceClass::HostQueue)],
            ),
        ],
        tenant: None,
        discovery_service: false,
        readiness_milestones: Vec::new(),
        handlers: Vec::new(),
    }
}

fn demo_wasm() -> Vec<u8> {
    read_wasm("selium-dns-demo", "selium_dns_demo.wasm")
}

/// The discovery system guest, exactly as the `discovery` integration test
/// deploys it.
fn discovery_descriptor(module_bytes: Vec<u8>) -> SystemGuestDescriptor {
    SystemGuestDescriptor {
        name: "discovery".to_string(),
        module_id: "discovery-module".to_string(),
        module_bytes,
        entrypoint: "discovery_main".to_string(),
        arguments: Vec::new(), // populated by bootstrap via set_discovery_feed_and_handle
        grants: vec![
            CapabilityGrant::new(
                Capability::SharedMemory,
                vec![ResourceSelector::ResourceClass(ResourceClass::SharedRegion)],
            ),
            CapabilityGrant::new(
                Capability::HostQueue,
                vec![ResourceSelector::ResourceClass(ResourceClass::HostQueue)],
            ),
            // The registry probes capability state and records
            // registrations under a bootstrap-provisioned authority, not a
            // privileged guest identity.
            CapabilityGrant::new(Capability::ProcessProbe, Vec::new()),
            CapabilityGrant::new(
                Capability::RouteClaim,
                vec![ResourceSelector::Uri("sel:///discovery-routes".to_string())],
            ),
            CapabilityGrant::new(
                Capability::RouteClaim,
                vec![ResourceSelector::Uri("sel:///discovery".to_string())],
            ),
        ],
        tenant: None,
        discovery_service: true,
        readiness_milestones: vec![ReadinessMilestoneDeclaration::startup(
            "listener-bound",
            ReadinessTrigger::ListenerBound,
        )],
        handlers: Vec::new(),
    }
}

fn discovery_wasm() -> Vec<u8> {
    read_wasm("selium-discovery", "selium_discovery.wasm")
}

/// Returns every record the process's durable log mirror holds, refreshing
/// the mirror from the channel first.
///
/// The mirror is the oracle, as in every other spine: a record another
/// observer (or the exit-path drain) already consumed stays visible, and a
/// reaped process needs no separate activity-record compensation.
fn observe_logs(runtime: &Runtime, process_id: u64) -> Vec<String> {
    common::observe_logs(runtime, process_id)
}

// The connector's resolve timeout uses the guest `Timer` (a `Sleep` hostcall),
// whose host-side wake is driven by `tokio::spawn`, so the test provides a
// Tokio runtime.
// scenario: guest-networking/tcp-stream-via-shared-memory-ring-buffer/guest-connects-to-remote-tcp-endpoint
// scenario: guest-context/attachability-precedes-route-publication/consumer-attaches-on-first-route-appearance
// scenario: dns-connector/typed-egress-resolution/successful-resolution
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the discovery, connector and demo guests built for wasm32-unknown-unknown"]
async fn guest_resolves_via_connector_then_connects_by_literal() {
    let runtime = Runtime::default();

    let resolver_addr = spawn_fake_dns_resolver();
    // A loopback TCP server the demo connects to after resolving.
    let tcp_addr = spawn_fake_tcp_server();

    let report = runtime
        .bootstrap_system_guests(RuntimeConfig {
            start_discovery: true,
            system_guests: vec![
                discovery_descriptor(discovery_wasm()),
                connector_descriptor(connector_wasm(), format!("udp://{resolver_addr}")),
                demo_descriptor(demo_wasm(), tcp_addr.to_string()),
            ],
            state_dir: None,
        })
        .expect("bootstrap discovery, connector and demo guests");

    let find = |name: &str| {
        report
            .guests
            .iter()
            .find(|guest| guest.name == name)
            .unwrap_or_else(|| panic!("bootstrap report contains guest {name}"))
            .process_id
    };
    // The platform guests execute on worker pools; the demo is a fixture.
    for name in ["discovery", "dns-connector"] {
        assert!(
            runtime.multithreaded_worker_count(find(name)).is_some(),
            "system guest `{name}` must execute on the worker pool, not the cooperative reactor"
        );
    }
    // Bootstrap returns only after both system guests' startup milestones
    // fired, so the lane starts against resident services.
    for service in ["discovery", "dns-connector"] {
        assert!(
            runtime
                .readiness_milestones()
                .iter()
                .any(|reached| reached.service == service && reached.milestone == "listener-bound"),
            "bootstrap must return only after {service}/listener-bound fired"
        );
    }

    // The connector self-registered `dns/resolve` before it was admitted ready.
    let demo = find("dns-demo");
    let connector = find("dns-connector");

    // The demo resolves the name through the connector and then connects to
    // the literal; both surface as guest log markers.
    // Opt-in host-side wake timeline (`RUST_LOG=selium_runtime=debug`);
    // nothing is installed without it.
    if std::env::var_os("RUST_LOG").is_some_and(|value| !value.is_empty()) {
        drop(
            tracing_subscriber::fmt()
                .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
                .try_init(),
        );
    }
    let discovery = find("discovery");
    wait_for_logs(
        &runtime,
        demo,
        &[
            "resolved example.test -> 127.0.0.1",
            "connected to 127.0.0.1",
        ],
        Duration::from_secs(10),
        &[connector, discovery],
    );

    let logs = observe_logs(&runtime, demo);
    assert!(
        !logs.iter().any(|message| message.contains("failed")),
        "demo guest logged an error: {logs:?}"
    );

    let connector_logs = observe_logs(&runtime, connector);
    assert!(
        !connector_logs
            .iter()
            .any(|message| message.contains("failed")),
        "dns-connector guest logged an error: {connector_logs:?}"
    );

    runtime.stop_process(demo).expect("stop demo");
    runtime.stop_process(connector).expect("stop connector");
}

fn read_wasm(crate_name: &str, file_name: &str) -> Vec<u8> {
    // Debug guests are slow enough in the interpreter that their fixed DNS
    // timeouts expire under pack load. Use optimised guests for this
    // end-to-end data-path test; the shared reader still rebuilds them when
    // their inputs change and fails loudly if the build or read fails.
    common::read_guest_wasm(crate_name, file_name)
}

/// A loopback UDP server that answers every A query for `example.test` with
/// `127.0.0.1`, echoing the client's transaction id.
#[expect(
    clippy::panic,
    reason = "test fixture: a failing receive on the fake resolver is a test failure"
)]
fn spawn_fake_dns_resolver() -> std::net::SocketAddr {
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").expect("bind fake resolver");
    // A bounded wait that only re-arms: the resolver must still be listening
    // when the demo's first query arrives, however long bootstrap takes. A
    // pooled spine's bootstrap includes the AOT compilation of its guests —
    // a minute or more on a loaded or debug-profile host — and a resolver
    // that gave up after one wall-clock window had already exited by then,
    // so the query hit a closed port and the demo timed out.
    socket
        .set_read_timeout(Some(Duration::from_secs(20)))
        .expect("resolver timeout");
    let addr = socket.local_addr().expect("resolver addr");

    std::thread::spawn(move || {
        let mut buf = [0u8; 512];
        loop {
            let (len, src) = match socket.recv_from(&mut buf) {
                Ok(received) => received,
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) =>
                {
                    continue;
                }
                Err(error) => panic!("fake resolver receive failed: {error}"),
            };
            let Some(query) = buf.get(..len) else {
                continue;
            };
            if query.len() < 12 {
                continue;
            }
            let (Some(&txid_hi), Some(&txid_lo)) = (query.first(), query.get(1)) else {
                continue;
            };
            let Some(question) = query.get(12..) else {
                continue;
            };

            // Build a response: header (same id, QR|RD|RA, qd=1, an=1) +
            // echoed question + one A record for 127.0.0.1.
            let mut response = Vec::with_capacity(query.len() + 16);
            response.extend_from_slice(&[txid_hi, txid_lo]);
            response.extend_from_slice(&[0x81, 0x80]);
            response.extend_from_slice(&1u16.to_be_bytes()); // qdcount
            response.extend_from_slice(&1u16.to_be_bytes()); // ancount
            response.extend_from_slice(&[0, 0, 0, 0]); // nscount, arcount
            response.extend_from_slice(question); // echo question
            response.extend_from_slice(&[0xC0, 0x0C]); // name compression pointer
            response.extend_from_slice(&1u16.to_be_bytes()); // type A
            response.extend_from_slice(&1u16.to_be_bytes()); // class IN
            response.extend_from_slice(&60u32.to_be_bytes()); // ttl
            response.extend_from_slice(&4u16.to_be_bytes()); // rdlength
            response.extend_from_slice(&[127, 0, 0, 1]); // 127.0.0.1

            drop(socket.send_to(&response, src));
        }
    });

    addr
}

/// A loopback TCP server that accepts a single connection and drops it.
fn spawn_fake_tcp_server() -> std::net::SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind fake tcp server");
    let addr = listener.local_addr().expect("tcp addr");

    std::thread::spawn(move || {
        if let Ok((stream, _)) = listener.accept() {
            drop(stream);
        }
    });

    addr
}

/// A process's pooled mailbox wake state: the wake-bitmap words (any set bit
/// is a host wake staged but not yet drained) and the shared wake word.
type MailboxWakeState = (Vec<u32>, u32);

/// Waits until every needle appears in the process's mirrored log, returning
/// how long that took.
///
/// The demo guest is one-shot and can complete before this wait observes its
/// last lines. The kernel's durable mirror retains them through the
/// exit-path drain and the reap, so a fast completion cannot be mistaken for
/// a stuck guest (the failure this lane once reported under pack load) and no
/// activity-record compensation is needed.
#[expect(
    clippy::panic,
    reason = "test helper; a timed-out wait is a test failure"
)]
fn wait_for_logs(
    runtime: &Runtime,
    process_id: u64,
    needles: &[&str],
    timeout: Duration,
    peers: &[u64],
) -> Duration {
    let start = Instant::now();
    let mut seen = observe_logs(runtime, process_id);
    loop {
        if needles
            .iter()
            .all(|needle| seen.iter().any(|message| message.contains(needle)))
        {
            return start.elapsed();
        }
        if start.elapsed() >= timeout {
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
        seen = observe_logs(runtime, process_id);
    }
    // Evidence for the missing marker: the peers' log mirrors, the host's
    // wait registry (which tasks are parked on which regions), each guest's
    // live hostcall count, and every guest's pooled mailbox state — the
    // same triage view the HTTPS spine dumps on a backstop expiry.
    let peer_logs: Vec<(u64, Vec<String>)> = peers
        .iter()
        .map(|peer| (*peer, observe_logs(runtime, *peer)))
        .collect();
    let wait_registry = runtime.wait_registrations();
    let operations: Vec<(u64, usize)> = peers
        .iter()
        .chain(std::iter::once(&process_id))
        .map(|guest| (*guest, runtime.hostcall_operation_count(*guest)))
        .collect();
    let mailboxes: Vec<(u64, Option<MailboxWakeState>)> = peers
        .iter()
        .chain(std::iter::once(&process_id))
        .map(|guest| (*guest, runtime.pending_wake_state(*guest)))
        .collect();
    let activity: Vec<String> = runtime
        .activity_log()
        .into_iter()
        .map(|event| {
            format!(
                "{:?} pid={:?}: {}",
                event.kind, event.process_id, event.message
            )
        })
        .collect();
    panic!(
        "timed out waiting for {needles:?} in guest log; got {seen:?}; peer logs: \
         {peer_logs:?}; wait registry: {wait_registry:?}; live hostcall operations: \
         {operations:?}; mailbox wake state: {mailboxes:?}; activity: {activity:#?}"
    );
}

// --- Spec traceability (scripts/check-traceability.sh) -------------------

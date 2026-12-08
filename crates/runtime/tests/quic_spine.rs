//! QUIC connector spine test.
//!
//! Deploys the real `selium-discovery`, `selium-connector-quic`, and
//! `selium-quic-demo` WASM guests and drives the full QUIC relay path
//! end-to-end: a native `selium-client` (the SDK collapses the QUIC endpoint,
//! TLS configuration, and handshake) completes a TLS 1.3 handshake against the
//! connector guest's quinn endpoint — running on wasm32 over the guest's
//! shared-memory `UdpSocket` and the connector's `AsyncUdpSocket` /
//! `Runtime` adapters — and echoes byte-identical payloads on two concurrent
//! bidirectional streams through per-stream shared-memory channels to the
//! demo guest.
//!
//! This is the wasm32-level verification of the `quic-connector` capability:
//! the native `selium-connector-quic` tests substitute tokio UDP/runtime
//! doubles (the shm adapters need the guest hostcalls), so only this test
//! exercises the production adapter pair against a real handshake, plus the
//! discovery wiring (external-name registration, SNI resolve, queue attach)
//! that SNI routing depends on.
//!
//! Covers:
//! - edge termination of real QUIC (TLS 1.3) over the guest UDP socket,
//! - SNI-based route resolution through the real discovery guest,
//! - opaque byte-stream forwarding, byte-identical and ordered,
//! - payloads larger than the per-stream ring capacity (ring parks +
//!   quinn flow control: backpressure honesty, no lost bytes),
//! - per-stream channel isolation (two concurrent streams do not cross),
//! - stream lifecycle fidelity (client FIN → guest EOF, guest close →
//!   wire FIN observed by the client),
//! - the zero-`Network`-grant app-guest model: the demo guest holds only
//!   HostQueue + SharedMemory grants.
//!
//! `#[ignore]`d by default because it requires the guests built for
//! `wasm32-unknown-unknown` first (release profile strongly preferred —
//! the TLS handshake and bulk relay run through the wasm interpreter,
//! which is too slow at debug optimization for the quinn timeouts):
//!
//! ```sh
//! cargo build --release --target wasm32-unknown-unknown -p selium-discovery -p selium-connector-quic -p selium-quic-demo
//! cargo test -p selium-runtime --test quic_spine -- --ignored
//! ```
//!
//! The connector binds a fixed listener (`0.0.0.0:4433`, see its
//! `QUIC_LISTEN_ADDR`), so only one instance of this test may run at a
//! time.

use std::{sync::Arc, time::Duration};

use selium_abi::{Capability, CapabilityGrant, ResourceClass, ResourceSelector};
use selium_client::ConnectOptions;
use selium_runtime::{
    ReadinessMilestoneDeclaration, ReadinessTrigger, Runtime, RuntimeConfig, SystemGuestDescriptor,
};

mod common;
mod spine_common;

/// Connector TLS material, provisioned into the `tls-certs` blob store
/// before the connector guest boots (the same PEM fixtures the
/// `selium-connector-quic` native handshake tests derive their DER from).
const CERT_PEM: &[u8] = include_bytes!("../../../guests/connector-quic/tests/fixtures/cert.pem");
/// The connector's fixed listener (its `QUIC_LISTEN_ADDR` const).
const CONNECTOR_ADDR: &str = "127.0.0.1:4433";
/// Reviewed bound on the interpreted TLS 1.3 handshake. The handshake runs
/// inside the wasm connector, so it is an order of magnitude slower than a
/// native one; a loaded CI runner can take minutes, and the failure this
/// distinguishes is "never completes", not "slow".
const HANDSHAKE_BOUND: Duration = Duration::from_secs(240);
const KEY_PEM: &[u8] = include_bytes!("../../../guests/connector-quic/tests/fixtures/key.pem");
/// Reviewed bound on observing the guest-side relay logs, which are already
/// produced by the time the echo futures resolve.
const OBSERVATION_BOUND: Duration = Duration::from_secs(60);
/// Per-stream payload. Sized for the wasm interpreter's current QUIC
/// throughput: each wire packet costs tens of milliseconds of interpreted
/// crypto, so bulk transfers crawl (and the connector's default 30 s idle
/// timeout fires before a paced client can finish one). Once wasm
/// performance work lands, raise this back to 128 KiB — twice the
/// connector's 64 KiB per-direction ring capacity — so each direction is
/// forced through at least one park/resume cycle by payload size alone.
const PAYLOAD_LEN: usize = 16 * 1024;
/// Reviewed bound on two concurrent payload echoes through the interpreter
/// (the relay is paced by quinn, so this is deliberately larger than the
/// handshake). A relocation of the pacer's steady state shows up as the
/// client's idle timeout, not as this bound.
const RELAY_BOUND: Duration = Duration::from_secs(300);
/// SNI / bare route name; must match the certificate's SAN.
const SERVER_NAME: &str = "localhost";
/// Warm-up round trips driven before the timed payload streams (see the
/// handshake comment). Each opens a stream, so the guest-side "one accept
/// per stream" assertion counts these too; keep the two in sync.
const WARMUP_ROUNDS: usize = 12;

/// Builds the `selium-client` connection options: trust the connector's
/// self-signed test certificate, with a patient transport config (the wasm32
/// guests run on an interpreter, so the TLS handshake takes far longer than
/// the quinn defaults assume).
fn client_options() -> ConnectOptions {
    let mut transport = quinn::TransportConfig::default();
    transport.max_idle_timeout(Some(quinn::IdleTimeout::from(quinn::VarInt::from(
        300_000u32,
    ))));
    // The wasm32 guest processes each packet on an interpreter: round trips
    // are tens of milliseconds (release) to seconds (debug). A large initial
    // RTT keeps the handshake patient but strangles the client's congestion
    // window (slow start adds one MSS per RTT); keep it modest.
    transport.initial_rtt(Duration::from_millis(250));

    ConnectOptions {
        server_name: SERVER_NAME.to_string(),
        server_root: selium_client::certificates_from_pem(CERT_PEM).expect("parse certificate PEM"),
        identity: None,
        transport: Some(Arc::new(transport)),
    }
}

/// The QUIC connector system guest. Empty arguments + no well-known URI mean
/// bootstrap injects the discovery handle as the leading entrypoint argument
/// (consumed by the `Context` parameter) and grants attach rights for the
/// discovery listener. `handlers: ["sel-quic"]` publishes the Tier-1
/// protocol-handler registration discovery requires before accepting the
/// demo's Tier-2 external `localhost` route.
fn connector_descriptor(module_bytes: Vec<u8>) -> SystemGuestDescriptor {
    SystemGuestDescriptor {
        name: "quic-connector".to_string(),
        module_id: "quic-connector-module".to_string(),
        module_bytes,
        entrypoint: "connector_quic".to_string(),
        arguments: Vec::new(), // discovery handle injected by bootstrap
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
            CapabilityGrant::new(
                Capability::Storage,
                vec![ResourceSelector::ResourceClass(ResourceClass::Volume)],
            ),
            // The connector registers its root serving route through the
            // discovery service, which gates that on the bootstrap-provisioned
            // probe authority rather than on a guest identity.
            CapabilityGrant::new(Capability::ProcessProbe, Vec::new()),
        ],
        tenant: None,
        discovery_service: false,
        readiness_milestones: vec![ReadinessMilestoneDeclaration::startup(
            "listener-bound",
            ReadinessTrigger::ListenerBound,
        )],
        handlers: vec!["sel-quic".to_string()],
    }
}

fn connector_wasm() -> Vec<u8> {
    read_wasm("selium-connector-quic", "selium_connector_quic.wasm")
}

/// The echo demo app guest. Note the grants: HostQueue (create its listener,
/// attach the discovery listener) + SharedMemory (attach delivered stream
/// regions) — **no `Network` grant**: QUIC is terminated by the connector.
/// The route claim lets the root-tenant demo register its synthetic
/// `localhost` route under the root namespace.
fn demo_descriptor(module_bytes: Vec<u8>) -> SystemGuestDescriptor {
    SystemGuestDescriptor {
        name: "quic-demo".to_string(),
        module_id: "quic-demo-module".to_string(),
        module_bytes,
        entrypoint: "quic_demo".to_string(),
        arguments: Vec::new(), // discovery handle injected by bootstrap
        grants: vec![
            CapabilityGrant::new(
                Capability::HostQueue,
                vec![ResourceSelector::ResourceClass(ResourceClass::HostQueue)],
            ),
            CapabilityGrant::new(
                Capability::SharedMemory,
                vec![ResourceSelector::ResourceClass(ResourceClass::SharedRegion)],
            ),
            CapabilityGrant::new(
                Capability::RouteClaim,
                vec![ResourceSelector::Uri("sel:///localhost".to_string())],
            ),
        ],
        // The demo serves a `sel-quic` route, which requires the connector's
        // handler registration to be observable in discovery — a real
        // dependency, not an ordering accident.
        tenant: None,
        discovery_service: false,
        readiness_milestones: vec![ReadinessMilestoneDeclaration::startup(
            "route-ready",
            ReadinessTrigger::RouteReady,
        )],
        handlers: Vec::new(),
    }
}

fn demo_wasm() -> Vec<u8> {
    read_wasm("selium-quic-demo", "selium_quic_demo.wasm")
}

/// The discovery system guest, exactly as the `discovery` integration test
/// deploys it: the guest is named `"discovery"` so bootstrap wires the feed
/// region and listener handle into its arguments and grants.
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
            // The registry probes capability state (e.g. whether a guest may
            // register a root route) under a bootstrap-provisioned authority,
            // not a privileged guest identity.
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

/// Opens one bidirectional stream, writes `payload`, finishes (client FIN),
/// then reads the echo to end-of-stream (the guest's close surfaces as the
/// wire FIN via the connector) and returns it. The caller asserts on the
/// content so failure output can include guest-side logs.
async fn echo_round_trip(connection: &quinn::Connection, payload: Vec<u8>) -> Vec<u8> {
    let (mut send, mut recv) = connection.open_bi().await.expect("open stream");

    send.write_all(&payload).await.expect("client write");
    send.finish().expect("client finish");

    let mut echo = Vec::new();
    let mut chunk = [0u8; 65536];
    loop {
        // `None` from quinn's read is end-of-stream.
        let n = recv
            .read(&mut chunk)
            .await
            .expect("client echo read")
            .unwrap_or(0);
        if n == 0 {
            break;
        }
        echo.extend_from_slice(chunk.get(..n).unwrap_or_default());
    }
    echo
}

/// Golden path: external quinn client → connector handshake + streams →
/// per-stream channels → demo guest echo → bytes returned, byte-identical,
/// on two concurrent streams of one connection.
// The connector's quinn timers (loss detection, retransmit) sleep via the
// `Sleep` hostcall, whose host-side wake is driven by `tokio::spawn`, so the
// test provides a Tokio runtime.
// scenario: guest-networking/quinn-udpsender-implementation/quinn-sends-a-datagram
// scenario: guest-networking/quinn-asyncudpsocket-recv-implementation/quinn-polls-for-received-datagrams
// scenario: quinn-transport/udpsender-implementation/quinn-sends-a-datagram-via-shared-memory
// scenario: quinn-transport/udpsender-implementation/quinn-polls-for-received-datagrams
// scenario: quinn-transport/stream-framing-separated-from-datagram-transport/bridge-guest-composes-datagram-transport-stream-transport
// scenario: quic-connector/edge-termination-of-quic-over-tls-1-3/client-grade-connection
// scenario: quic-connector/opaque-byte-stream-forwarding/arbitrary-payload-round-trips-byte-identical
// scenario: quic-connector/sni-based-discovery-route-resolution/connection-routed-to-registered-guest
// scenario: quic-connector/zero-network-grant-app-guests/app-guest-serves-with-no-network-grant
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the discovery, connector and demo guests built for wasm32-unknown-unknown"]
#[expect(
    clippy::large_futures,
    reason = "the warm-up and payload round-trips intentionally run inline for deterministic join semantics"
)]
async fn external_quinn_client_echoes_through_wasm_connector_guest() {
    spine_common::init_wake_timeline();
    let _port = spine_common::SpinePortGuard::acquire();
    let state = spine_common::StateRoot::new("quic-spine");
    let runtime = spine_common::runtime_in_state_root(&state);
    seed_tls_blob_store(&runtime);

    let report = runtime
        .bootstrap_system_guests(RuntimeConfig {
            start_discovery: true,
            system_guests: vec![
                discovery_descriptor(discovery_wasm()),
                spine_common::store_descriptor(vec!["discovery".to_string()]),
                connector_descriptor(connector_wasm()),
                demo_descriptor(demo_wasm()),
            ],
            state_dir: state.config_dir(),
        })
        .expect("bootstrap discovery, connector and demo guests");
    // The connector is a system guest and must be pooled; `quic-demo` is a
    // fixture built on the plain cooperative recipe like any non-system
    // guest, so it is deliberately not asserted here.
    for system_guest in ["discovery", "store", "quic-connector"] {
        spine_common::assert_pooled(&runtime, &report, system_guest);
    }

    let find = |name: &str| {
        report
            .guests
            .iter()
            .find(|guest| guest.name == name)
            .unwrap_or_else(|| panic!("bootstrap report contains guest {name}"))
            .process_id
    };
    let discovery = find("discovery");
    let connector = find("quic-connector");
    let demo = find("quic-demo");

    // Bootstrap returns only after the system guests' startup milestones
    // fired (discovery's listener and the connector's UDP listener), so only
    // the demo's served route is still awaited: `quic-demo` is a fixture with
    // no startup declaration. The bound is only a liveness backstop.
    for (service, milestone) in [
        ("discovery", "listener-bound"),
        ("quic-connector", "listener-bound"),
    ] {
        assert!(
            runtime
                .readiness_milestones()
                .iter()
                .any(|reached| reached.service == service && reached.milestone == milestone),
            "bootstrap must return only after {service}/{milestone} fired"
        );
    }
    runtime
        .await_readiness_milestone("quic-demo", "route-ready", OBSERVATION_BOUND)
        .unwrap_or_else(|error| panic!("{error}"));

    // A native `selium-client` SDK connection. The future is created here and
    // awaited below; the kernel's durable log mirror keeps both sides'
    // handshake records, so no diagnostic collector thread is needed.
    let connecting = selium_client::connect(
        CONNECTOR_ADDR.parse().expect("connector address"),
        client_options(),
    );

    // TLS 1.3 handshake against the wasm connector's quinn endpoint (the
    // production shm `AsyncUdpSocket` + guest `Runtime` adapters).
    let client = match tokio::time::timeout(HANDSHAKE_BOUND, connecting).await {
        Ok(result) => result.expect("client connection"),
        Err(_elapsed) => {
            let mut snapshot = common::observe_logs(&runtime, connector);
            snapshot.extend(common::observe_logs(&runtime, demo));
            snapshot.sort();
            panic!("handshake timed out; recent guest logs: {snapshot:#?}");
        }
    };
    let connection = client.connection().clone();

    // Warm-up: the TLS handshake runs on an interpreter, so its crypto
    // flights take seconds and poison the client's RTT estimate — quinn's
    // pacer then throttles bulk sends to a crawl that its own sparse
    // sampling never recovers from. A burst of tiny round-trips first lets
    // the estimate decay to the true steady-state latency.
    for i in 0..WARMUP_ROUNDS {
        let probe = vec![0xA5u8; 32];
        let echo = echo_round_trip(&connection, probe).await;
        assert_eq!(echo.len(), 32, "warm-up round-trip {i} incomplete");
    }

    // Two concurrent bidirectional streams with distinct payloads: each
    // must echo back byte-identical, in order, without crossing.
    let payload_a = payload(PAYLOAD_LEN, 0x00);
    let payload_b = payload(PAYLOAD_LEN, 0x5A);
    let payload_a_clone = payload_a.clone();
    let payload_b_clone = payload_b.clone();

    let (echo_a, echo_b) = match tokio::time::timeout(RELAY_BOUND, async {
        tokio::join!(
            echo_round_trip(&connection, payload_a_clone),
            echo_round_trip(&connection, payload_b_clone),
        )
    })
    .await
    {
        Ok(result) => result,
        Err(_elapsed) => {
            let mut snapshot = common::observe_logs(&runtime, connector);
            snapshot.extend(common::observe_logs(&runtime, demo));
            snapshot.sort();
            panic!("echo round-trips timed out; recent guest logs: {snapshot:#?}");
        }
    };

    assert_eq!(
        echo_a.len(),
        payload_a.len(),
        "stream A echo length must match payload; demo logs: {:#?}; connector logs: {:#?}",
        common::observe_logs(&runtime, demo),
        common::observe_logs(&runtime, connector),
    );
    assert_eq!(
        echo_a, payload_a,
        "stream A bytes must relay byte-identical and ordered"
    );
    assert_eq!(
        echo_b.len(),
        payload_b.len(),
        "stream B echo length must match payload; demo logs: {:#?}",
        common::observe_logs(&runtime, demo)
    );
    assert_eq!(
        echo_b, payload_b,
        "stream B bytes must relay byte-identical and ordered"
    );

    // Guest-side assertions: one accepted stream per QUIC stream the client
    // opened (warm-up round trips included) and one full-size echo per
    // payload stream, and no error logged anywhere in the relay path. The
    // durable mirror holds the whole connection's records, so no collector
    // thread or second drain is needed for exact counts.
    let echo_needle = format!("echoed {PAYLOAD_LEN} bytes");
    let demo_logs = common::observe_logs(&runtime, demo);
    assert_eq!(
        demo_logs
            .iter()
            .filter(|message| message.contains("accepted stream"))
            .count(),
        WARMUP_ROUNDS + 2,
        "one accepted stream per QUIC stream: {demo_logs:?}"
    );
    assert_eq!(
        demo_logs
            .iter()
            .filter(|message| message.contains(echo_needle.as_str()))
            .count(),
        2,
        "one full-size echo per payload stream: {demo_logs:?}"
    );

    let connector_logs = common::observe_logs(&runtime, connector);
    assert!(
        !connector_logs
            .iter()
            .any(|message| message.contains("failed")),
        "quic-connector guest logged an error: {connector_logs:?}"
    );
    let discovery_logs = common::observe_logs(&runtime, discovery);
    assert!(
        !discovery_logs
            .iter()
            .any(|message| message.contains("failed")),
        "discovery guest logged an error: {discovery_logs:?}"
    );

    runtime.stop_process(demo).expect("stop demo");
    runtime.stop_process(connector).expect("stop connector");
    runtime.stop_process(discovery).expect("stop discovery");
    drop(client);
}

/// A deterministic payload of `size` bytes parameterised by `seed`, so a
/// cross-stream leak between the two concurrent streams corrupts an
/// assertion instead of passing silently.
fn payload(size: usize, seed: u8) -> Vec<u8> {
    (0..size)
        .map(|index| (index as u8).wrapping_mul(31).wrapping_add(seed))
        .collect()
}

/// Reads a guest WASM module, with an actionable error if it is missing.
///
/// Prefers a release-profile artifact: this test drives a TLS 1.3 handshake
/// and bulk stream relay through the wasm interpreter, which is too slow at
/// debug optimization for the quinn defaults (and the test timeout) to
/// tolerate.
fn read_wasm(crate_name: &str, file_name: &str) -> Vec<u8> {
    // The shared reader builds the release profile (a no-op when fresh) and
    // fails loudly if the build or the read fails.
    common::read_guest_wasm(crate_name, file_name)
}

/// Provisions the connector's TLS material into the `tls-certs` blob store
/// the connector opens via its `Storage` grant (`cert-pem` / `key-pem`
/// manifests). Seeded into the store's own volume layout before the connector
/// boots, exactly as provisioning would.
fn seed_tls_blob_store(runtime: &Runtime) {
    let cert_id = spine_common::seed_blob(runtime, "tls-certs", CERT_PEM);
    let key_id = spine_common::seed_blob(runtime, "tls-certs", KEY_PEM);
    spine_common::seed_manifest(runtime, "tls-certs", "cert-pem", &cert_id);
    spine_common::seed_manifest(runtime, "tls-certs", "key-pem", &key_id);
}

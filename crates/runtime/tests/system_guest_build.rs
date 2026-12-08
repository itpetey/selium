//! The platform's system guests must opt into multithreaded execution.
//!
//! `selium-guest`'s worker export is gated on both the `multithreaded` cargo
//! feature and the atomics target, so this manifest entry is the single
//! declarative switch shared by `scripts/build-all.sh` (which adds the atomics
//! target and link flags), the wasm test harness (which chooses the build
//! recipe), and the guest crate (which emits the worker export). A guest that
//! loses it would be built as a cooperative module and silently fall back to
//! the single-worker reactor, so the suite asserts every manifest carries it.

mod common;

/// The platform's system guests: the worker pool's intended population.
const SYSTEM_GUESTS: &[&str] = &[
    "selium-accountant",
    "selium-bridge",
    "selium-bridge-channel",
    "selium-connector-dns",
    "selium-connector-http",
    "selium-connector-quic",
    "selium-control-plane",
    "selium-discovery",
    "selium-http-demo",
    "selium-identity",
    "selium-store",
];

#[test]
fn every_system_guest_opts_into_multithreaded_execution() {
    for guest in SYSTEM_GUESTS {
        assert!(
            common::guest_opts_into_multithreaded(guest),
            "{guest} must enable selium-guest's `multithreaded` feature in \
             guests/{}/Cargo.toml",
            guest.strip_prefix("selium-").unwrap_or(guest)
        );
    }
}

/// The nightly that builds the atomics guests is the latest release, never a
/// dated pin.
///
/// Every atomics lane — CI's gate, soak and publish jobs, and the local
/// container gate and its `test.sh` — compiles the demo fixtures and the
/// eleven pooled system guests with `-Zbuild-std` on the moving `nightly`
/// channel. That is deliberate: the platform's own guests are compiled by
/// each new compiler, so a compiler regression surfaces in the gate instead
/// of arriving later, behind a pin that would have hidden it. Only Rust
/// stable is dated. This guard reads the scripts and workflows so a dated
/// default cannot return unnoticed; `SELIUM_NIGHTLY_TOOLCHAIN` may still
/// name a dated toolchain for one run, to reproduce a failure.
// scenario: verification-gate/nightly-builds-track-the-latest-compiler/every-atomics-lane-uses-the-moving-nightly
// scenario: verification-gate/nightly-builds-track-the-latest-compiler/a-dated-nightly-for-the-guest-build-is-rejected
#[test]
fn the_atomics_guest_toolchain_is_the_latest_nightly_not_a_pin() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    const DEFAULT_MARKER: &str = "SELIUM_NIGHTLY_TOOLCHAIN:-";

    for script in ["scripts/gate.sh", "scripts/test.sh", "scripts/build-all.sh"] {
        let text = std::fs::read_to_string(root.join(script))
            .unwrap_or_else(|error| panic!("read {script}: {error}"));
        let defaults: Vec<&str> = text
            .lines()
            .filter_map(|line| line.split_once(DEFAULT_MARKER))
            .map(|(_, rest)| rest.split(['}', '"']).next().unwrap_or_default())
            .collect();
        assert!(
            !defaults.is_empty(),
            "{script} no longer reads {DEFAULT_MARKER}; move this guard with it"
        );
        for default in defaults {
            assert_eq!(
                default, "nightly",
                "{script} must default the atomics guests' toolchain to the moving \
                 `nightly` channel, not `{default}`: the newest compiler building the \
                 platform's guests is the regression test against compiler changes"
            );
        }
        let dated: Vec<&str> = text
            .lines()
            .filter(|line| line.contains("nightly-20"))
            .collect();
        assert!(
            dated.is_empty(),
            "{script} names a dated nightly; a pin hides the compiler regressions \
             the guest build exists to catch:\n{}",
            dated.join("\n")
        );
    }

    for workflow in [".github/workflows/ci.yml", ".github/workflows/publish.yml"] {
        let text = std::fs::read_to_string(root.join(workflow))
            .unwrap_or_else(|error| panic!("read {workflow}: {error}"));
        let nightly_steps: Vec<&str> = text
            .lines()
            .filter(|line| line.trim_start().starts_with("toolchain: nightly"))
            .collect();
        assert!(
            !nightly_steps.is_empty(),
            "{workflow} must install a nightly for the atomics guests"
        );
        for step in nightly_steps {
            assert_eq!(
                step.trim(),
                "toolchain: nightly",
                "{workflow} pins the nightly that builds the atomics guests"
            );
        }
    }

    // The wasm test harness derives the same recipe: its default toolchain
    // is the moving channel too.
    let harness = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/common/mod.rs"),
    )
    .expect("read the wasm test harness");
    assert!(
        harness.contains(r#"const DEFAULT_NIGHTLY: &str = "nightly";"#),
        "the wasm test harness must default the atomics recipe to the moving `nightly`"
    );
}

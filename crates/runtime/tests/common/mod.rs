//! Shared helpers for the wasm-guest integration tests.
//!
//! The spine-style tests load `wasm32-unknown-unknown` guest modules from the
//! target directory. Guest wasm is **not mixed-version safe** against the
//! runtime: the guest ABI uses rkyv enums whose variant indices shift whenever
//! a variant is inserted, so a wasm module built against older sources
//! produces silent, incomprehensible failures at runtime (a guest whose
//! hostcalls decode as the wrong variants — readiness timeouts, traps, or
//! parked entrypoints) instead of a build error.
//!
//! [`read_guest_wasm`] and [`read_guest_wasm_debug`] therefore delegate
//! freshness to cargo — the only source of truth for "does this artifact
//! match its sources today". Before reading a module they run
//! `cargo build --target wasm32-unknown-unknown -p <guest>` for the requested
//! profile, which re-emits the wasm exactly when its inputs have changed and
//! no-ops when it is already current. This is a content- and
//! configuration-based check (source files, manifests, features, flags, rustc
//! version, target), so it neither false-positives on cosmetic edits nor
//! false-negatives on real ABI changes — unlike the previous mtime heuristic,
//! which compared the artifact's modification time against the newest file in
//! the dependency tree and could not tell a re-touch from a real change.

// Each integration test binary compiles this module independently and uses
// only the readers its guests need; per-binary, some readers are dead code.
#![allow(
    dead_code,
    reason = "shared test-support module compiled per test binary; readers are used across binaries"
)]

use std::{
    path::{Path, PathBuf},
    process::Command,
    sync::Mutex,
    time::{Duration, Instant},
};

use selium_runtime::Runtime;
use selium_service::FlatMsg as _;

/// Serialises this test binary's nested `cargo build` calls; parallel tests
/// within the binary don't thresh the target directory. Across test binaries,
/// cargo's own target-directory lock does the same job.
static BUILD_LOCK: Mutex<()> = Mutex::new(());
/// The target the guest wasm artifacts are built for.
const WASM_TARGET: &str = "wasm32-unknown-unknown";
/// Toolchain for the nightly atomics build, matching `scripts/build-all.sh` so
/// the artifact this harness builds is the artifact the gate builds.
const NIGHTLY_ENV: &str = "SELIUM_NIGHTLY_TOOLCHAIN";
const DEFAULT_NIGHTLY: &str = "nightly";
/// The atomics target and link flags from `scripts/build-all.sh`: a guest
/// exports the worker entry only when its whole dependency graph is compiled
/// with `+atomics` and linked shared. `__stack_pointer` is the wasm-threads
/// shadow-stack export the engine needs to run concurrent invocations, and the
/// `getrandom` cfg replaces the config file's rustflags (RUSTFLAGS overrides
/// `.cargo/config.toml`).
const ATOMICS_RUSTFLAGS: &str = concat!(
    "-C target-feature=+atomics,+bulk-memory,+mutable-globals ",
    "-C link-arg=--shared-memory ",
    "-C link-arg=--max-memory=1073741824 ",
    "-C link-arg=--export=__tls_base ",
    "-C link-arg=--export=__wasm_init_tls ",
    "-C link-arg=--export=__tls_size ",
    "-C link-arg=--export=__tls_align ",
    "-C link-arg=--export=__stack_pointer ",
    "--cfg getrandom_backend=\"custom\"",
);

#[derive(Clone, Copy)]
enum Profile {
    Debug,
    Release,
}

impl std::fmt::Display for Profile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Profile::Debug => f.write_str("debug"),
            Profile::Release => f.write_str("release"),
        }
    }
}

/// Reads a guest's wasm module, preferring (and building) the release profile.
///
/// Release is the recommended build for the interpreted-wasm spine tests that
/// are too slow at debug optimisation (e.g. the TLS handshake in quic_spine),
/// and building it here also guarantees the artifact is fresh.
pub fn read_guest_wasm(crate_name: &str, wasm_file: &str) -> Vec<u8> {
    build_guest(crate_name, Profile::Release);
    read_artifact(crate_name, "release", wasm_file)
}

/// Reads a guest's wasm module from the debug profile exactly, building it
/// first.
///
/// For tests whose documented build recipe produces a debug artifact; using
/// the release-preferred reader would build and load the wrong profile.
pub fn read_guest_wasm_debug(crate_name: &str, wasm_file: &str) -> Vec<u8> {
    build_guest(crate_name, Profile::Debug);
    read_artifact(crate_name, "debug", wasm_file)
}

/// Ensures the guest is built for `WASM_TARGET` in the requested profile by
/// delegating to cargo. Cargo rebuilds only when the guest's inputs have
/// actually changed; otherwise this is a cheap no-op and the existing artifact
/// is already exactly what current sources produce.
///
/// The recipe follows the guest's manifest: a system guest that opts into
/// `selium-guest/multithreaded` is built on the nightly atomics path (the
/// shipped, worker-pooled shape), while every other guest keeps the plain
/// stable build and the cooperative reactor. Cargo's fingerprint includes the
/// toolchain and RUSTFLAGS, so switching recipes always rebuilds.
#[expect(
    clippy::panic,
    reason = "a missing toolchain or failed guest build is a hard test failure"
)]
fn build_guest(crate_name: &str, profile: Profile) {
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let _guard = BUILD_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);

    let mut command = if guest_opts_into_multithreaded(crate_name) {
        // `CARGO` in a test process is the toolchain's own cargo binary, not
        // the rustup proxy, so `+toolchain` is not understood. Go through
        // rustup explicitly; a missing toolchain/rust-src is a loud setup
        // failure, matching `scripts/build-all.sh`.
        let nightly =
            std::env::var(NIGHTLY_ENV).unwrap_or_else(|_error| DEFAULT_NIGHTLY.to_string());
        let mut command = Command::new("rustup");
        command
            .current_dir(workspace_root())
            .args(["run", &nightly, "cargo", "build"])
            .args(["-Zbuild-std=std,panic_abort"])
            .env("RUSTFLAGS", ATOMICS_RUSTFLAGS)
            .args(["--features", "selium-guest/nightly-wasm-atomics"]);
        command
    } else {
        let mut command = Command::new(cargo);
        command.current_dir(workspace_root()).arg("build");
        command
    };
    command
        .args(["--target", WASM_TARGET])
        .args(["--package", crate_name]);
    if matches!(profile, Profile::Release) {
        command.arg("--release");
    }

    let output = command.output().unwrap_or_else(|error| {
        panic!("failed to run cargo to build the {crate_name} guest: {error}");
    });
    if !output.status.success() {
        panic!(
            "failed to build the {crate_name} guest ({profile}) for {WASM_TARGET}:\n\
             {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
    }
}

/// Returns whether `crate_name` declares `selium-guest`'s `multithreaded`
/// feature in its `guests/<name>/Cargo.toml` (or, for fixture guests,
/// `integration/<name>/Cargo.toml`) manifest.
///
/// The manifest entry is the single opt-in shared with `scripts/build-all.sh`
/// and the runtime's `module_probe`: it selects the atomics build here and the
/// worker export in the guest crate.
pub fn guest_opts_into_multithreaded(crate_name: &str) -> bool {
    let Some(directory) = crate_name.strip_prefix("selium-") else {
        return false;
    };
    let guests_manifest = workspace_root()
        .join("guests")
        .join(directory)
        .join("Cargo.toml");
    let manifest = if guests_manifest.exists() {
        guests_manifest
    } else {
        workspace_root()
            .join("integration")
            .join(directory)
            .join("Cargo.toml")
    };
    let Ok(text) = std::fs::read_to_string(manifest) else {
        return false;
    };
    sdk_dependency(&text)
        .is_some_and(|entry| entry.contains("features") && entry.contains("\"multithreaded\""))
}

/// Returns the manifest's `selium-guest` dependency entry, following a
/// multi-line table. `None` when the guest does not depend on the SDK.
fn sdk_dependency(manifest: &str) -> Option<String> {
    let mut entry = String::new();
    let mut depth = 0_usize;
    let mut collecting = false;
    for line in manifest.lines() {
        if !collecting {
            let key = line.split('=').next().unwrap_or_default().trim();
            if key != "selium-guest" {
                continue;
            }
            collecting = true;
        }
        entry.push_str(line);
        entry.push('\n');
        depth += line.matches('{').count();
        depth = depth.saturating_sub(line.matches('}').count());
        if depth == 0 && entry.contains('=') {
            return Some(entry);
        }
    }
    collecting.then_some(entry)
}

/// Reads the built artifact, panicking (rather than silently mis-testing)
/// when cargo succeeded but the expected wasm file is still absent — a sign
/// the guest does not emit the `cdylib` this test expects.
#[expect(
    clippy::panic,
    reason = "a missing build artifact is a hard test failure"
)]
fn read_artifact(crate_name: &str, profile: &str, wasm_file: &str) -> Vec<u8> {
    let path = target_dir().join(WASM_TARGET).join(profile).join(wasm_file);
    std::fs::read(&path).unwrap_or_else(|error| {
        panic!(
            "{crate_name} guest not found at {} after a successful build: {error}.\
             \nExpected the crate to emit this `cdylib` artifact for {WASM_TARGET}.",
            path.display()
        )
    })
}

fn target_dir() -> PathBuf {
    std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| workspace_root().join("target"))
}

fn workspace_root() -> PathBuf {
    // CARGO_MANIFEST_DIR is <workspace>/crates/runtime.
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// Decodes every record retained by a process's durable log mirror.
///
/// The kernel fills the mirror on its drain/accept path, so this refreshes it
/// first. Records survive ring overwrite and process exit, which makes this
/// oracle independent of any single drain's reader position.
#[expect(
    clippy::expect_used,
    reason = "a log channel carries only LogRecord frames; a malformed record is a test failure"
)]
pub fn observe_logs(runtime: &Runtime, process_id: u64) -> Vec<String> {
    runtime
        .kernel()
        .processes()
        .observe_log_mirror(process_id)
        .iter()
        .map(|frame| {
            selium_service::log::LogRecord::decode(frame)
                .expect("decode log record")
                .message
        })
        .collect()
}

/// Waits until every `(needle, count)` appears at least `count` times in the
/// process's mirrored log, then returns every message the mirror holds.
///
/// This is the single log-wait implementation for the spine and
/// failure-injection suites. It reads the kernel's durable mirror instead of
/// owning a reader position, so a record another observer (or the exit-path
/// drain) already consumed is still visible here, and a reaped process does
/// not need a separate activity-log compensation.
///
/// On timeout the panic names the log records that never arrived and the
/// process id that owed them, alongside the mirrored messages and activity
/// log, so a convergence failure points at the owing service.
#[expect(
    clippy::panic,
    reason = "test helper; a timed-out convergence wait is a test failure"
)]
pub fn wait_for_logs(
    runtime: &Runtime,
    process_id: u64,
    needles: &[(&str, usize)],
    timeout: Duration,
) -> Vec<String> {
    let start = Instant::now();
    loop {
        let seen = observe_logs(runtime, process_id);
        let missing: Vec<&str> = needles
            .iter()
            .filter(|(needle, count)| {
                seen.iter()
                    .filter(|message| message.contains(*needle))
                    .count()
                    < *count
            })
            .map(|(needle, _count)| *needle)
            .collect();
        if missing.is_empty() {
            return seen;
        }
        if start.elapsed() >= timeout {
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
                "timed out waiting for guest log {needles:?} from process {process_id}; \
                 missing {missing:?}; mirrored messages: {seen:?}; activity: {activity:#?}"
            );
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

//! Guard: the SDK keeps no per-worker state in a `thread_local!` that the
//! pooled build could read as per-worker.
//!
//! On every wasmtiny revision before the pinned `e751615` a
//! `__tls_base`-relative thread-local of a pooled guest was one cell shared
//! by the whole worker pool. Reading such a cell as "the task this worker is
//! polling" attributed generation waits to whichever task another worker
//! happened to be polling, and a wake naming a task that had since completed
//! parked the real waiter forever — the intermittent stall this guard exists
//! to prevent from returning. `e751615` gives each worker invocation a
//! private TLS block, but only for a module exporting `__tls_base`,
//! `__wasm_init_tls` and a nonzero `__tls_size`; the SDK keeps no per-worker
//! state in a `thread_local!` regardless, so its correctness never rests on
//! that.
//!
//! Every `thread_local!` in the SDK must therefore declare its policy in a
//! marker line inside the block:
//!
//! - `thread-local-policy: not-wasm32` — the block is not compiled for any
//!   guest module; the invocation must carry a `cfg` excluding
//!   `target_arch = "wasm32"`.
//! - `thread-local-policy: cooperative-only` — the block is compiled for
//!   guests but read only on the cooperative build, whose polls are
//!   serialised; the file must define `ambient_task_is_sound`, the single
//!   gate through which such state may be read, which returns `false` first
//!   on the pooled build (`POOLED_BUILD`) before any test seam is consulted.
//!
//! An unmarked `thread_local!` fails this test, so a new one cannot be
//! introduced without stating — and checking — how it stays sound.

use std::{fs, path::Path};

/// The marker prefix every `thread_local!` block must contain.
const POLICY_MARKER: &str = "thread-local-policy:";

/// Collects every Rust source file under `dir`.
fn rust_sources(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
    let mut entries: Vec<_> = fs::read_dir(dir)
        .expect("read the SDK source directory")
        .map(|entry| entry.expect("directory entry").path())
        .collect();
    entries.sort();
    for path in entries {
        if path.is_dir() {
            rust_sources(&path, out);
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            out.push(path);
        }
    }
}

/// Returns the text from the `thread_local!` invocation on `line` through its
/// matching closing brace.
fn block_text(text: &str, line: usize) -> String {
    let mut depth = 0_usize;
    let mut block = String::new();
    for source_line in text.lines().skip(line) {
        block.push_str(source_line);
        block.push('\n');
        depth += source_line.matches('{').count();
        depth = depth.saturating_sub(source_line.matches('}').count());
        if depth == 0 && block.contains('{') {
            break;
        }
    }
    block
}

/// The attribute lines directly above `line`, nearest first.
fn attributes_above(text: &str, line: usize) -> String {
    let mut attributes = String::new();
    let lines: Vec<&str> = text.lines().collect();
    for source_line in lines.get(..line).unwrap_or_default().iter().rev() {
        let trimmed = source_line.trim_start();
        if trimmed.starts_with("#[") || trimmed.starts_with("//") || trimmed.is_empty() {
            attributes.push_str(source_line);
            attributes.push('\n');
        } else {
            break;
        }
    }
    attributes
}

/// Admits one `thread_local!` block, or explains why it is not admitted.
fn admit(text: &str, line: usize) -> Result<&'static str, String> {
    let block = block_text(text, line);
    let marker = block
        .lines()
        .find_map(|source_line| {
            source_line
                .trim()
                .strip_prefix("// ")
                .and_then(|rest| rest.strip_prefix(POLICY_MARKER))
        })
        .ok_or_else(|| {
            format!(
                "no `{POLICY_MARKER}` marker inside the block; state the policy \
                 (`not-wasm32` or `cooperative-only`) or use a shared static"
            )
        })?;
    let policy = marker.split_whitespace().next().unwrap_or_default();
    match policy {
        "not-wasm32" => {
            let attributes = attributes_above(text, line);
            if attributes.contains("not(target_arch = \"wasm32\")")
                || attributes.contains("not(target_arch = \"wasm32\" )")
            {
                Ok("not compiled for guest modules")
            } else {
                Err(format!(
                    "declares `not-wasm32` but the invocation's attributes do not \
                     exclude `target_arch = \"wasm32\"`: {attributes}"
                ))
            }
        }
        "cooperative-only" => {
            if text.contains("fn ambient_task_is_sound") {
                Ok("read only behind `ambient_task_is_sound`")
            } else {
                Err("declares `cooperative-only` but the file does not define \
                     `ambient_task_is_sound`, the gate such reads must go through"
                    .to_string())
            }
        }
        other => Err(format!(
            "unknown policy `{other}`; admitted policies are `not-wasm32` and \
             `cooperative-only`"
        )),
    }
}

#[test]
fn no_thread_local_is_read_as_per_worker_state_on_the_pooled_build() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut sources = Vec::new();
    rust_sources(&root, &mut sources);
    assert!(!sources.is_empty(), "the SDK sources were not found");

    let mut offenders = Vec::new();
    let mut admitted = 0;
    for path in &sources {
        let text = fs::read_to_string(path).expect("read SDK source");
        for (index, source_line) in text.lines().enumerate() {
            // The macro invocation, not a mention in prose or a doc comment.
            if !source_line.trim_start().starts_with("thread_local!") {
                continue;
            }
            let location = path
                .strip_prefix(&root)
                .expect("source under the SDK root")
                .display();
            match admit(&text, index) {
                Ok(reason) => {
                    admitted += 1;
                    eprintln!("admitted `{location}:{}' — {reason}", index + 1);
                }
                Err(reason) => offenders.push(format!("`{location}:{}`: {reason}", index + 1)),
            }
        }
    }

    assert!(
        offenders.is_empty(),
        "the SDK may not keep per-worker state in a `thread_local!` the pooled \
         build could read as per-worker: before engine revision `e751615` \
         such cells are shared across a pooled guest's workers, and the SDK \
         does not rest on the private blocks `e751615` adds.\n{}",
        offenders.join("\n")
    );
    // The guard must actually be looking: the SDK has exactly the two
    // admitted sites today, and the marker convention is load-bearing.
    assert!(
        admitted >= 2,
        "expected the SDK's admitted thread-locals to be found; found {admitted}"
    );
}

/// Guests must not depend on `parking_lot`.
///
/// `parking_lot` parks a contended lock through a thread-local parker cell,
/// and its wasm parker does not even do that: unless the crate's `nightly`
/// feature is enabled, every wasm build — with or without atomics — gets a
/// parker whose `park` **panics**. On a cooperative guest a lock is never
/// contended across threads, so that never showed; on a pooled guest two
/// workers contend, the loser panics, and the worker fault takes the pool
/// down (the QUIC connector died this way with `Parking not supported on
/// this platform`). Even the atomic parker would wait on a thread-local
/// cell. Guests use std's futex locks instead, which wait on the lock's own
/// address.
///
/// Two views are checked, because the dependency can arrive two ways:
///
/// - **Manifests** — every guest fixture and every SDK crate that links into
///   a guest (`crates/guest` and the crates it re-exports). Any non-comment
///   line naming `parking_lot` fails: a direct dependency, a `dep:` feature,
///   or a `features = [... "parking_lot"]` toggled on another dependency.
///   This names the offending line.
/// - **The resolved closure** — `cargo tree` of `selium-guest` for the wasm
///   target with its pooled features. A dependency that turned the feature on
///   internally (a transitive crate's default features) has no manifest line
///   of ours to point at, so the resolved graph is the authority that
///   nothing in a guest's link closure carries it.
#[test]
fn no_guest_depends_on_parking_lot() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("canonical workspace root");
    let mut offenders = Vec::new();
    for directory in ["guests", "integration"] {
        let mut entries: Vec<_> = fs::read_dir(root.join(directory))
            .expect("read the guest directory")
            .map(|entry| entry.expect("directory entry").path())
            .collect();
        entries.sort();
        for path in entries {
            let manifest = path.join("Cargo.toml");
            if manifest.is_file() {
                scan_manifest(&root, &manifest, &mut offenders);
            }
        }
    }
    for sdk_crate in ["guest", "abi", "memory", "service", "shm", "wire"] {
        let manifest = root.join("crates").join(sdk_crate).join("Cargo.toml");
        scan_manifest(&root, &manifest, &mut offenders);
    }

    assert!(
        offenders.is_empty(),
        "a guest may not depend on `parking_lot`: on wasm its contended-lock \
         path panics (or parks on a thread-local cell). Use std's \
         address-based locks instead.\n{}",
        offenders.join("\n")
    );
}

/// Records every non-comment manifest line that names `parking_lot`.
#[expect(
    clippy::panic,
    reason = "test helper: an unreadable manifest is a test failure"
)]
fn scan_manifest(root: &Path, manifest: &Path, offenders: &mut Vec<String>) {
    let text = fs::read_to_string(manifest)
        .unwrap_or_else(|error| panic!("read {}: {error}", manifest.display()));
    for (index, line) in text.lines().enumerate() {
        let trimmed = line.trim_start();
        if trimmed.starts_with('#') || !trimmed.contains("parking_lot") {
            continue;
        }
        offenders.push(format!(
            "`{}:{}`: {}",
            manifest.strip_prefix(root).unwrap_or(manifest).display(),
            index + 1,
            trimmed
        ));
    }
}

/// The resolved wasm dependency closure of the SDK must not contain
/// `parking_lot`, however it got there (see
/// [`no_guest_depends_on_parking_lot`]).
#[test]
fn no_guest_dependency_closure_contains_parking_lot() {
    let output =
        std::process::Command::new(std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into()))
            .current_dir(
                Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("../..")
                    .canonicalize()
                    .expect("canonical workspace root"),
            )
            .args([
                "tree",
                "--target",
                "wasm32-unknown-unknown",
                "-e",
                "normal",
                "-p",
                "selium-guest",
                "--features",
                "multithreaded,nightly-wasm-atomics",
                "--offline",
                "--locked",
            ])
            .output()
            .expect("run cargo tree for the SDK's wasm closure");
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "cargo tree could not resolve the SDK's wasm closure: {}{}",
        text,
        String::from_utf8_lossy(&output.stderr)
    );
    let carriers: Vec<&str> = text
        .lines()
        .filter(|line| line.contains("parking_lot"))
        .collect();
    assert!(
        carriers.is_empty(),
        "`parking_lot` is in the resolved wasm closure of `selium-guest`; a \
         pooled guest would panic (or park on a thread-local cell) on its \
         first contended lock:\n{}",
        carriers.join("\n")
    );
}

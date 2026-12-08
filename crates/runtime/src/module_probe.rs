//! Guest module policy adapter over the engine's module probe.
//!
//! Fast-path eligibility and multithreaded execution are Selium policy, but
//! the wasm facts they rest on belong to the engine. `wasmtiny::probe` parses
//! and validates the module and reports its memories, imports, exports, custom
//! sections, and whether the code contains an atomic notify; this module turns
//! those facts into the two Selium decisions:
//!
//! 1. **Fast-path capable**: the module declares shared memory (the validator
//!    requires it for atomics) *and* its code contains `memory.atomic.notify`,
//!    so its write path emits host wakes. A shared-memory declaration alone
//!    does not prove the guest notifies; suppressing transition kicks for such
//!    a guest would leave its drainers to the bounded backstop.
//! 2. **Multithreaded**: the module exports [`WORKER_ENTRY_EXPORT`], selecting
//!    a dedicated worker pool instead of the cooperative single-worker
//!    reactor.
//!
//! ABI negotiation policy reads the passive ABI declaration from the module's
//! custom sections. Detection, not configuration: there is no user-facing
//! knob; see the `shared-page-fastpath` and `engine-boundary` capabilities.

/// The worker entry export name a multithreaded guest module must carry.
/// Presence selects multithreaded execution (dedicated worker pool); absence
/// falls back to the single-worker cooperative reactor.
pub const WORKER_ENTRY_EXPORT: &str = "__selium_guest_worker";

/// The passive ABI declaration found in a module's custom sections.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum AbiVersionDeclaration {
    /// No ABI custom section was present.
    #[default]
    Missing,
    /// Exactly one well-formed ABI custom section was present.
    Version(u32),
    /// The ABI section was malformed or duplicated.
    Invalid,
}

/// Selium's classification of a guest module, derived from engine facts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ModuleProbe {
    /// The module declares at least one shared memory.
    pub shared_memory: bool,
    /// The module's code section contains the `memory.atomic.notify` opcode
    /// sequence (`0xFE 0x00`).
    pub atomic_notify: bool,
    /// The module exports the multithreaded worker entry
    /// (`__selium_guest_worker`).
    pub worker_entry: bool,
    /// The module imports the hostcall request boundary and therefore must
    /// negotiate its ABI before instantiation proceeds to guest execution.
    pub uses_hostcalls: bool,
    /// The module's passive ABI version declaration.
    pub abi_version: AbiVersionDeclaration,
}

impl ModuleProbe {
    /// True when a guest built from this module is fast-path capable: it
    /// declares shared memory (validator requirement for atomics) and its
    /// code contains atomic notify opcodes (the write path emits them).
    pub fn fast_path_capable(&self) -> bool {
        self.shared_memory && self.atomic_notify
    }

    /// True when the module is a valid pooled guest: it exports the worker
    /// entry **and** carries the atomics shape the pool's wake path needs
    /// (shared memory and the `memory.atomic.notify` opcode).
    ///
    /// A module that exports the worker entry without that shape is rejected
    /// at spawn rather than run cooperatively: its build selected the pooled
    /// reactor, whose parking path would degrade to a spin without genuine
    /// atomics, so a fallback would pair a pooled guest with the cooperative
    /// mailbox carrier.
    pub fn multithreaded(&self) -> bool {
        self.worker_entry && self.fast_path_capable()
    }
}

/// Probes a wasm module for Selium's classification facts.
///
/// Malformed input yields an all-false result — the safe fallback (portable
/// kick path, cooperative reactor) — rather than an error: a module the engine
/// probe rejects would not have loaded far enough to attach a region or run a
/// worker anyway.
pub fn probe(module: &[u8]) -> ModuleProbe {
    let Ok(facts) = wasmtiny::probe(module) else {
        return ModuleProbe::default();
    };

    ModuleProbe {
        shared_memory: facts.memories.iter().any(|memory| memory.shared),
        atomic_notify: facts.uses_atomic_notify,
        worker_entry: facts
            .exports
            .iter()
            .any(|export| export.name == WORKER_ENTRY_EXPORT),
        uses_hostcalls: facts
            .imports
            .iter()
            .any(|import| import.module == "selium" && import.name == "hostcall_create"),
        abi_version: abi_version_declaration(&facts.custom_sections),
    }
}

/// Reads the Selium ABI declaration from the engine-provided custom sections.
///
/// The declaration payload is exactly one little-endian `u32`; unrelated
/// custom sections are ignored. `Invalid` distinguishes a malformed or
/// duplicated declaration from an absent one.
fn abi_version_declaration(custom_sections: &[wasmtiny::CustomSection]) -> AbiVersionDeclaration {
    let mut declaration = AbiVersionDeclaration::Missing;
    for section in custom_sections
        .iter()
        .filter(|section| section.name == selium_abi::SELIUM_ABI_VERSION_SECTION)
    {
        if declaration != AbiVersionDeclaration::Missing {
            return AbiVersionDeclaration::Invalid;
        }
        declaration = match <[u8; 4]>::try_from(section.payload.as_slice()) {
            Ok(bytes) => AbiVersionDeclaration::Version(u32::from_le_bytes(bytes)),
            Err(_) => AbiVersionDeclaration::Invalid,
        };
    }
    declaration
}

#[cfg(test)]
mod tests {
    use super::*;

    fn probe_wat(wat: &str) -> ModuleProbe {
        probe(&wat::parse_str(wat).expect("compile fixture"))
    }

    fn abi_custom_declaration(version: u32) -> String {
        let name = selium_abi::SELIUM_ABI_VERSION_SECTION;
        let mut payload = String::new();
        for byte in version.to_le_bytes() {
            payload.push_str(&format!("\\{byte:02x}"));
        }
        format!("(@custom \"{name}\" \"{payload}\")")
    }

    // scenario: engine-boundary/engine-owned-module-facts/malformed-module-is-rejected-by-the-engine-probe
    #[test]
    fn rejects_non_module_bytes() {
        let probe = probe(b"not a module");
        assert!(!probe.fast_path_capable());
        assert!(!probe.multithreaded());
    }

    #[test]
    fn abi_version_is_read_from_the_passive_custom_section() {
        let module = format!(
            "(module (memory 1) {})",
            abi_custom_declaration(selium_abi::SELIUM_ABI_VERSION)
        );
        assert_eq!(
            probe_wat(&module).abi_version,
            AbiVersionDeclaration::Version(selium_abi::SELIUM_ABI_VERSION)
        );
    }

    #[test]
    fn malformed_or_duplicate_abi_declarations_are_invalid() {
        let name = selium_abi::SELIUM_ABI_VERSION_SECTION;
        let malformed = format!("(module (memory 1) (@custom \"{name}\" \"\\01\\00\\00\"))");
        assert_eq!(
            probe_wat(&malformed).abi_version,
            AbiVersionDeclaration::Invalid
        );

        let declaration = abi_custom_declaration(selium_abi::SELIUM_ABI_VERSION);
        let duplicated = format!("(module (memory 1) {declaration} {declaration})");
        assert_eq!(
            probe_wat(&duplicated).abi_version,
            AbiVersionDeclaration::Invalid
        );
    }

    #[test]
    fn non_shared_module_without_notify_is_not_capable() {
        let probe = probe_wat("(module (memory 1) (func (export \"run\")))");
        assert!(!probe.shared_memory);
        assert!(!probe.fast_path_capable());
    }

    #[test]
    fn shared_memory_is_detected() {
        let probe = probe_wat("(module (memory 1 2 shared) (func (export \"run\")))");
        assert!(probe.shared_memory);
        assert!(!probe.fast_path_capable(), "notify opcode still required");
    }

    #[test]
    fn atomic_notify_opcode_is_detected() {
        let probe = probe_wat(
            r#"(module
                (memory 1 2 shared)
                (func (export "notify") (param i32) (result i32)
                    (memory.atomic.notify (local.get 0) (i32.const 1))))"#,
        );
        assert!(probe.atomic_notify);
        assert!(probe.shared_memory);
    }

    // scenario: engine-boundary/engine-owned-module-facts/shared-memory-guest-is-classified-from-engine-facts
    #[test]
    fn shared_module_with_notify_is_capable() {
        let probe = probe_wat(
            r#"(module
                (memory 1 2 shared)
                (func (export "notify") (param i32) (result i32)
                    (memory.atomic.notify (local.get 0) (i32.const 1))))"#,
        );
        assert!(probe.fast_path_capable());
    }

    #[test]
    fn hostcall_import_is_detected_exactly() {
        let probe = probe_wat(
            r#"(module
                (import "selium" "hostcall_create" (func (param i32 i32) (result i64)))
                (memory 1))"#,
        );
        assert!(probe.uses_hostcalls);

        let probe = probe_wat(
            r#"(module
                (import "selium" "process_id" (func (result i64)))
                (memory 1))"#,
        );
        assert!(!probe.uses_hostcalls);
    }

    // scenario: engine-boundary/engine-owned-module-facts/selium-policy-stays-in-selium
    #[test]
    fn worker_entry_export_is_detected() {
        let module = format!("(module (memory 1) (func (export \"{WORKER_ENTRY_EXPORT}\")))");
        let probe = probe_wat(&module);
        assert!(probe.worker_entry);
        assert!(
            !probe.multithreaded(),
            "the worker entry alone is not a pooled module: the atomics shape is required"
        );
    }

    #[test]
    fn worker_entry_with_the_atomics_shape_is_pooled() {
        let module = format!(
            r#"(module
                (memory 1 2 shared)
                (func (export "notify") (param i32) (result i32)
                    (memory.atomic.notify (local.get 0) (i32.const 1)))
                (func (export "{WORKER_ENTRY_EXPORT}")))"#
        );
        let probe = probe_wat(&module);
        assert!(probe.worker_entry);
        assert!(probe.fast_path_capable());
        assert!(probe.multithreaded());
    }

    // scenario: guest-worker-pool/cooperative-reactor-is-the-compatibility-path/guest-without-the-worker-entry-stays-cooperative
    #[test]
    fn guest_without_worker_entry_falls_back_to_cooperative() {
        let probe = probe_wat("(module (memory 1) (func (export \"__selium_guest_poll\")))");
        assert!(!probe.worker_entry);
        assert!(!probe.multithreaded());
    }

    #[test]
    fn worker_entry_detection_is_exact() {
        let probe =
            probe_wat("(module (memory 1) (func (export \"__selium_guest_worker_extra\")))");
        assert!(!probe.worker_entry);
    }

    /// Every shipped system-guest artifact must be a pooled module: it exports
    /// the worker entry the runtime probes, declares the shared memory the
    /// atomics require, and contains the atomic notify its wake path emits.
    ///
    /// The artifacts are exactly the release builds `scripts/build-all.sh`
    /// produces; the test harness builds the same recipe.
    #[test]
    #[ignore = "requires the pooled system-guest artifacts from scripts/build-all.sh"]
    fn every_system_guest_artifact_is_a_pooled_module() {
        for artifact in [
            "selium_accountant.wasm",
            "selium_bridge.wasm",
            "selium_bridge_channel.wasm",
            "selium_connector_dns.wasm",
            "selium_connector_http.wasm",
            "selium_connector_quic.wasm",
            "selium_control_plane.wasm",
            "selium_discovery.wasm",
            "selium_http_demo.wasm",
            "selium_identity.wasm",
            "selium_store.wasm",
        ] {
            let path = artifact_dir().join(artifact);
            let bytes = std::fs::read(&path).unwrap_or_else(|error| {
                panic!(
                    "read pooled system-guest artifact {}: {error}",
                    path.display()
                )
            });
            let facts = probe(&bytes);
            assert!(
                facts.worker_entry,
                "{artifact} must export {WORKER_ENTRY_EXPORT}"
            );
            assert!(facts.shared_memory, "{artifact} must declare shared memory");
            assert!(
                facts.atomic_notify,
                "{artifact} must contain memory.atomic.notify"
            );
            assert!(facts.multithreaded());
        }
    }

    fn artifact_dir() -> std::path::PathBuf {
        let root = std::env::var_os("CARGO_TARGET_DIR")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|| {
                std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target")
            });
        root.join("wasm32-unknown-unknown").join("release")
    }
}

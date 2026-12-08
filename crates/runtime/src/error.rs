use selium_abi::{AbiError, AbiErrorCode, Capability, ProcessId};
use thiserror::Error;
use wasmtiny::WasmError;

/// Result type used by the Selium runtime.
pub type Result<T> = std::result::Result<T, Error>;

/// Error returned by runtime operations.
#[derive(Debug, Error)]
pub enum Error {
    #[error("system guest descriptor not found: {0}")]
    /// System guest descriptor was not found.
    DescriptorNotFound(String),
    #[error("unknown process authority: {0}")]
    /// Process authority was not registered.
    UnknownProcessAuthority(ProcessId),
    #[error("invalid grant for capability {0:?}")]
    /// Capability grant is invalid.
    InvalidGrant(Capability),
    #[error("grant for capability {0:?} contains unevaluatable selector: {1}")]
    /// Grant contains a selector the runtime cannot evaluate.
    UnevaluatableSelector(Capability, String),
    #[error("duplicate system guest descriptor: {0}")]
    /// Duplicate system guest name was supplied.
    DuplicateDescriptor(String),
    #[error("invalid entrypoint argument encoding")]
    /// Entrypoint argument bytes are invalid.
    InvalidEntrypointArgument,
    #[error("guest entrypoint returned an error: {0}")]
    /// Guest entrypoint returned a non-zero exit code.
    EntrypointFailed(String),
    #[error(
        "guest {0} exports the worker entry without the shared-memory/atomic-notify \
         shape a worker pool needs; rebuild it on the atomics path"
    )]
    /// The module claims pooled execution but was not built with the atomics
    /// target: it has no shared memory for the wake bitmap and no atomic
    /// notify to release a parked worker, so a pool would poll its wake word
    /// instead of sleeping on it.
    InvalidPooledModule(String),
    #[error(
        "guest {guest} exited before reaching startup milestone {milestone:?} during \
         bootstrap; guest logs: {logs:?}"
    )]
    /// A pooled guest's process exited before its declared startup milestone
    /// fired, so bootstrap cannot report it resident.
    GuestStartupFailed {
        /// Guest name from the descriptor.
        guest: String,
        /// Declared startup milestone that never fired.
        milestone: String,
        /// The guest's own log tail (the diagnosis, e.g. the TLS-material error).
        logs: Vec<String>,
    },
    #[error(
        "guest {guest} did not reach startup milestone {milestone:?} within {waited:?} \
         during bootstrap"
    )]
    /// A pooled guest neither fired its startup milestone nor exited inside the
    /// bootstrap liveness backstop.
    GuestStartupTimedOut {
        /// Guest name from the descriptor.
        guest: String,
        /// Declared startup milestone that never fired.
        milestone: String,
        /// How long bootstrap waited.
        waited: std::time::Duration,
    },
    #[error("guest does not advertise ABI compatibility (host ABI version {host})")]
    /// A hostcall-using legacy module has no valid ABI custom section.
    MissingAbiNegotiation {
        /// Version supported by this host.
        host: u32,
    },
    #[error("host ABI version {host} is incompatible with guest ABI version {guest}")]
    /// The module advertises an unsupported ABI before request dispatch.
    AbiVersionMismatch {
        /// Version supported by this host.
        host: u32,
        /// Version advertised by the guest module.
        guest: u32,
    },
    #[error("kernel error: {0}")]
    /// Kernel operation failed.
    Kernel(#[from] selium_kernel::Error),
    #[error("wasmtiny runtime error: {0}")]
    /// Underlying Wasmtiny operation failed.
    Wasm(String),
    #[error("host operation failed: {0}")]
    /// Host-side operation failed (e.g., discovery RPC).
    Host(String),
    #[error("timer driver failed to start: {0}")]
    /// The runtime's timer driver could not start; guest timers would never
    /// fire, so bootstrap refuses to complete.
    TimerDriverStart(String),
}

pub(crate) fn kernel_error(error: selium_kernel::Error) -> AbiError {
    let code = match error {
        selium_kernel::Error::NotFound(_) => AbiErrorCode::NotFound,
        selium_kernel::Error::Timeout => AbiErrorCode::Timeout,
        // A quota denial is not a permission problem: the caller holds the
        // capability, its tenant's authored ceiling is exhausted. The
        // message names the tenant and resource class (dimension).
        selium_kernel::Error::QuotaExceeded { .. } => AbiErrorCode::QuotaExceeded,
        // A malformed volume name or a filesystem failure is the host's own
        // internal failure, not the caller's mistake.
        selium_kernel::Error::Invalid(_) | selium_kernel::Error::Io(_) => AbiErrorCode::Internal,
        selium_kernel::Error::AlreadyCompleted
        | selium_kernel::Error::ProcessStopped(_)
        | selium_kernel::Error::Wasm(_) => AbiErrorCode::Internal,
    };
    AbiError::new(code, error.to_string())
}

pub(crate) fn map_wasm_error(error: WasmError) -> Error {
    Error::Wasm(error.to_string())
}

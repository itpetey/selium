//! Selium ABI contracts shared by host and guest crates.
//!
//! # Capability Enforcement Matrix
//!
//! Grants are validated against an admission matrix at spawn time. A selector
//! is either **enforced** (evaluated against the runtime-built `ScopeContext`)
//! or **rejected** (the grant fails at spawn with a precise error naming the
//! selector). This prevents the "accept-then-always-deny" trap.
//!
//! | Selector | Status | Scope context field |
//! |---|---|---|
//! | `ResourceClass` | **Enforced** | `resource_class` |
//! | `Locality` | **Enforced** | `locality` |
//! | `ExplicitResource` | **Enforced** | `resource_id` |
//! | `Tenant` | **Enforced** | `tenant` (from process authority) |
//! | `Namespace` | **Enforced** | `tenant` (from process authority) |
//! | `Children` | **Enforced** | requires process-tree access (runtime) |
//! | `Uri` | **Enforced** | `uri` (exact, canonicalised) |
//! | `UriPrefix` | **Enforced*** | `uri` (network endpoints and `sel://`) |
//!
//! \* `UriPrefix` is evaluatable only when the same grant also carries a
//! selector the prefix applies to: a network `ResourceClass` selector
//! (`TcpListener`, `TcpStream`, or `UdpSocket`), or `Volume`. Otherwise the
//! grant is rejected at registration time. For `sel://` URIs the prefix is
//! path-segment aware rather than a plain string prefix.
//!
//! An **empty** selector list means "unrestricted within the capability" and is
//! explicitly accepted. Intersection semantics apply: all selectors in a grant
//! must match for the grant to apply to a given scope context.

pub use capability::*;
pub use codec::*;
pub use constants::*;
pub use error::*;
pub use hostcall::*;
pub use network::*;
pub use process::*;
pub use resource::*;

mod capability;
pub mod client_identity;
mod codec;
mod constants;
mod error;
mod hostcall;
/// Layout constants for the guest wake mailbox shared with the host.
///
/// The mailbox carries host→guest wake signals in one of two carriers,
/// selected by the guest's execution mode:
///
/// - The **ring** (cooperative guests): the host enqueues task ids into the
///   ring and the guest drains it during a reactor poll. Single-producer
///   (host) / single-consumer (guest) by construction. Both sides access the
///   ring words with atomics; the `FLAG_OFFSET` word is an advisory hint only
///   (pending is derived from `head != tail`).
/// - The **wake bitmap** (multithreaded guests): the same 128 bytes are 32
///   words = 1024 buckets, addressed two ways. A *task* wake (a timer or
///   host-queue completion, whose task id the guest named in its hostcall)
///   sets the bucket of `task_id`; a *generation* wake (a peer or the kernel
///   advanced a shared region) sets the bucket of the `region_id` that moved.
///   The guest atomically takes the bitmap on each pass and, for every set
///   bucket, wakes the live tasks that hash to it **and** every generation
///   waiter it holds on a region that hashes to it. Generation wakes are
///   region-addressed because the parked task's identity is not reliably
///   recoverable — a future adapter's waker carries no task id, and a pooled
///   guest has no sound per-worker ambient task — so delivery must not
///   depend on it. A bitmap cannot overflow: repeated wakes coalesce, and a
///   collision only costs a spurious poll. It replaces the ring for a pooled
///   guest because the ring is a bounded queue and a full queue must not drop
///   a wake. See [`wake_bucket`] and [`region_wake_bucket`].
/// - One shared `WAKE_WORD` plus one `u32` parking word per task id. The host
///   bumps and notifies the wake word so a worker parked on it resumes; the
///   parking words are the guest-side mirror of each task's wake counter.
///
/// The host never reads a parking word; it is a guest-side counter mirror.
pub mod mailbox {
    /// Byte offset of the ring head word.
    pub const HEAD_OFFSET: usize = 0;
    /// Byte offset of the wake flag word. Advisory only: the producer sets it
    /// on enqueue and the consumer clears it after draining, but wake-delivery
    /// correctness derives from `head != tail` (the flag set can be lost to a
    /// racing flag clear). Retained for ABI-layout stability.
    pub const FLAG_OFFSET: usize = 4;
    /// Byte offset of the ring tail word.
    pub const TAIL_OFFSET: usize = 8;
    /// Byte offset of the ring capacity word.
    pub const CAPACITY_OFFSET: usize = 12;
    /// Byte offset where ring slots (and, for a pooled guest, the wake bitmap)
    /// begin.
    pub const RING_OFFSET: usize = 16;
    /// Number of task wake slots in the mailbox ring; also the number of
    /// 32-bit words in the pooled wake bitmap.
    pub const CAPACITY: usize = 32;
    /// Size in bytes of each mailbox slot.
    pub const SLOT_SIZE: usize = 4;
    /// Byte offset of the pooled wake bitmap (it reuses the ring bytes).
    pub const WAKE_BITS_OFFSET: usize = RING_OFFSET;
    /// Number of 32-bit words in the pooled wake bitmap.
    pub const WAKE_BITS_WORDS: usize = CAPACITY;
    /// Number of buckets in the pooled wake bitmap (one bit per bucket).
    pub const WAKE_BITS_COUNT: usize = WAKE_BITS_WORDS * 32;
    /// Byte offset of the shared wake word (multithreaded guests). Bumped and
    /// notified whenever any task is woken, so a worker parked on this word
    /// resumes to re-check the run queue and the wake bitmap.
    pub const WAKE_WORD_OFFSET: usize = RING_OFFSET + CAPACITY * SLOT_SIZE;
    /// Byte offset where the per-task parking-word table begins. Each entry is
    /// one `u32` (see [`parking_word_offset`]).
    pub const PARK_WORDS_OFFSET: usize = WAKE_WORD_OFFSET + 4;
    /// Number of per-task parking words. Every task id hashes to a bitmap
    /// bucket, so this table is a guest-side counter mirror, not a wake
    /// carrier; ids at or above this bound have no mirrored word.
    pub const PARK_WORDS_CAPACITY: usize = 1024;
    /// Byte offset of the process-stop word. The host sets it to a nonzero
    /// value and notifies the shared wake word to make multithreaded workers
    /// return from the worker entry (process teardown). Kept after the
    /// parking-word table so the ring/wake-word offsets stay stable.
    pub const STOP_OFFSET: usize = PARK_WORDS_OFFSET + PARK_WORDS_CAPACITY * SLOT_SIZE;
    /// Total mailbox byte length.
    pub const BYTE_LEN: usize = STOP_OFFSET + 4;

    /// Returns `task_id`'s bucket in the pooled wake bitmap.
    pub const fn wake_bucket(task_id: super::TaskId) -> usize {
        task_id as usize % WAKE_BITS_COUNT
    }

    /// Returns `region_id`'s bucket in the pooled wake bitmap.
    ///
    /// A generation advance is addressed to the **region** that moved, not
    /// to a task: the host cannot name the parked task when the guest's wait
    /// was registered through a future adapter's waker, and the pooled guest
    /// deliberately keeps no per-worker ambient task to recover it from. The
    /// guest wakes every generation waiter it holds on any region hashing to
    /// the set bucket, so delivery never depends on task identity. Task-id
    /// and region-id buckets share the bitmap; a collision costs one
    /// spurious re-poll on each side and loses nothing (see [`wake_bucket`]).
    pub const fn region_wake_bucket(region_id: super::SharedResourceId) -> usize {
        (region_id % WAKE_BITS_COUNT as u64) as usize
    }

    /// Returns the offset of `region_id`'s bitmap word.
    pub const fn region_wake_bit_word_offset(region_id: super::SharedResourceId) -> usize {
        WAKE_BITS_OFFSET + (region_wake_bucket(region_id) / 32) * SLOT_SIZE
    }

    /// Returns `region_id`'s mask within its bitmap word.
    pub const fn region_wake_bit_mask(region_id: super::SharedResourceId) -> u32 {
        1_u32 << (region_wake_bucket(region_id) % 32)
    }

    /// Returns the offset of `task_id`'s bitmap word.
    pub const fn wake_bit_word_offset(task_id: super::TaskId) -> usize {
        WAKE_BITS_OFFSET + (wake_bucket(task_id) / 32) * SLOT_SIZE
    }

    /// Returns `task_id`'s mask within its bitmap word.
    pub const fn wake_bit_mask(task_id: super::TaskId) -> u32 {
        1_u32 << (wake_bucket(task_id) % 32)
    }

    /// Returns the offset of bitmap word `index`.
    pub const fn wake_bit_word(index: usize) -> usize {
        WAKE_BITS_OFFSET + index * SLOT_SIZE
    }

    /// Returns the byte offset of `task_id`'s parking word within the mailbox,
    /// or `None` when the task id is beyond [`PARK_WORDS_CAPACITY`].
    ///
    /// The word is the guest-side mirror of the task's wake counter; the guest
    /// bumps it when it wakes the task. The host no longer writes it (the
    /// bitmap is the carrier), so this is observability, not delivery.
    pub const fn parking_word_offset(task_id: super::TaskId) -> Option<usize> {
        let task_id = task_id as usize;
        if task_id < PARK_WORDS_CAPACITY {
            Some(PARK_WORDS_OFFSET + task_id * SLOT_SIZE)
        } else {
            None
        }
    }
}
mod network;
mod process;
mod resource;
pub mod uri;

#[cfg(test)]
mod tests;

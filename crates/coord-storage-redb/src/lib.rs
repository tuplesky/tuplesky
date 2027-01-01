//! redb physical mapping (task-07; design Sections 5.2, 17.1, 17.9-17.11,
//! 17.13).
//!
//! This crate maps the `coord-store-api` contract onto one redb database per
//! domain generation: byte tables per logical collection, one cross-table
//! read transaction as the pinned snapshot, and the unique write
//! transaction committed with `Durability::Immediate` (quick repair off):
//! in two phases, or in one phase with redb's checksums once a journal is
//! underneath (task-d48, Section 17.3.4). Codecs, guards, MVCC, retries
//! and checkpoints stay in common code; nothing here interprets row
//! contents.
//!
//! [`lifecycle`] implements the fail-closed generation lifecycle: explicit
//! creation only, an exclusive root lock, a checksummed manifest and an
//! in-database identity record that must both match the expected origin,
//! domain, replica, incarnation, generation and engine before a database is
//! served. Missing, empty, corrupt or mismatched files are errors, never a
//! cue to create or reinitialize. It also implements the install target of a
//! shared checkpoint (task-50): an [`lifecycle::InactiveGeneration`] is a new
//! `gen-<n>` of this same engine, profile and schema, carrying the node's own
//! identity, that is filled while the previous generation stays selected and
//! becomes the selected one only after its data, directory and manifest are
//! durable. This is the strict single-store reference foundation;
//! journal-first production arrives with task-j03.
#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod engine;
pub mod io_hook;
pub mod lifecycle;
pub mod manifest;
pub mod migrate;
mod paced;

pub use engine::{RedbEngine, RedbReader, RedbView, RedbWrite};
pub use lifecycle::{
    ActivateStep, Generation, InactiveGeneration, OpenError, OpenOptions, RootLock, StoreIdentity,
};
pub use manifest::StoreManifestV1;
pub use migrate::{
    MigrateError, MigrateLimits, Outcome as MigrateOutcome, Row as MigrateRow, SchemaMigration,
    Unchanged, migrate, rewrite_into_new_generation, selected_schema,
};

/// Crate role marker used by the dependency-policy check.
pub const CRATE_ROLE: &str = "production";

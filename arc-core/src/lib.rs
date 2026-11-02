#![allow(
    clippy::cast_precision_loss,
    clippy::implicit_hasher,
    clippy::missing_errors_doc,
    clippy::missing_panics_doc,
    clippy::must_use_candidate,
    clippy::needless_raw_string_hashes,
    clippy::too_many_lines
)]

pub mod archive;
pub mod attachment;
pub mod client;
pub mod compaction;
#[cfg(any(test, feature = "testkit"))]
pub mod compaction_corpus;
pub mod consolidation;
pub mod footprint;
pub mod herdr;
pub mod log;
pub mod memory;
#[cfg(any(test, feature = "testkit"))]
pub mod memory_corpus;
#[cfg(any(test, feature = "testkit"))]
pub mod memory_eval;
pub mod orphan;
pub mod projection;
pub mod provider;
pub mod runtime;
pub mod secrets;
pub mod session;
pub mod store;
#[cfg(any(test, feature = "testkit"))]
pub mod testkit;
pub mod tool;
pub mod trace;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

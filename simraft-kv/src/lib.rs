//! simraft-kv: the key-value state machine for the simraft Raft core.
//!
//! This crate holds the deterministic KV state machine, the canonical
//! command and snapshot payload encodings (docs/ARCHITECTURE.md section
//! 7), and the client session deduplication table (section 10). The
//! core in simraft-core is deliberately KV-agnostic and treats command
//! payloads as opaque bytes; this crate gives them meaning.
//!
//! This crate depends only on `std` and `simraft-core`, and forbids
//! unsafe code.
//!
//! # Example
//!
//! ```
//! use simraft_core::{ClientId, EntryKind, LogEntry, LogIndex, Term};
//! use simraft_kv::{ApplyOutcome, CommandResult, KvOp, KvStateMachine, encode_command};
//!
//! let mut sm = KvStateMachine::with_max_sessions(64);
//! let payload = encode_command(
//!     ClientId(7),
//!     1,
//!     &KvOp::Put { key: b"config/epoch".to_vec(), value: b"42".to_vec() },
//! )?;
//! let entry = LogEntry {
//!     term: Term(1),
//!     kind: EntryKind::Command { client_id: ClientId(7), seq: 1, payload },
//! };
//!
//! assert_eq!(sm.apply(LogIndex(1), &entry)?, ApplyOutcome::Applied { result: CommandResult::Ack });
//! assert_eq!(sm.read(LogIndex(1), b"config/epoch"), Some(Some(b"42".as_slice())));
//! # Ok::<(), simraft_kv::KvError>(())
//! ```

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod command;
pub mod error;
pub mod machine;
pub mod snapshot;

/// The version of the canonical command and snapshot payload schema
/// implemented by this crate (docs/ARCHITECTURE.md section 7).
pub const SCHEMA_VERSION: u16 = 1;

pub use command::{
    CommandResult, KvOp, MAX_PAYLOAD_BYTES, decode_command, decode_result, encode_command,
    encode_result,
};
pub use error::KvError;
pub use machine::{ApplyOutcome, KvStateMachine};
pub use snapshot::{SnapshotParts, decode_snapshot, encode_snapshot};

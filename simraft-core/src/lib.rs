//! simraft-core: a pure sans-I/O Raft consensus state machine.
//!
//! A [`Node`] consumes [`Event`] values and returns [`Action`] values.
//! It reads no clock, opens no socket, touches no disk, spawns no
//! thread, and draws no randomness from the operating system. Drivers
//! (the deterministic simulator in `simraft-sim` and the TCP/file
//! adapter in `simraft-node`) supply time, transport, storage, and
//! seeds, which is what makes the whole cluster reproducible from a
//! single seed.
//!
//! Protocol features: leader election with Pre-Vote, log replication
//! with conflict-term fast backup, monotonic match tracking,
//! persist-before-response ordering, Figure 8 commitment, clock-free
//! linearizable reads via `ReadIndex`, in-flight client deduplication,
//! snapshots with chunked `InstallSnapshot` transfer, and single-server
//! membership changes.
//!
//! This crate depends only on `std` and forbids unsafe code.
//!
//! # Example
//!
//! ```
//! use simraft_core::{Action, ClusterConfig, Config, Event, LogIndex, Node, NodeId, Role};
//!
//! // A lone voter elects itself Leader on election timeout, while withholding
//! // commitment until PersistHardState and PersistEntries are acknowledged (T-02, R-06).
//! let cluster = ClusterConfig::new([NodeId(1)], [])?;
//! let mut node = Node::new(NodeId(1), Config::default(), cluster, 42)?;
//! assert_eq!(node.role(), Role::Follower);
//!
//! let actions = node.step(Event::Tick { now: 1_000_000 });
//! assert_eq!(node.role(), Role::Leader);
//! assert_eq!(node.commit_index(), LogIndex::ZERO);
//! assert!(actions.iter().any(|a| matches!(a, Action::PersistHardState { .. })));
//! # Ok::<(), simraft_core::ConfigError>(())
//! ```

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod action;
pub(crate) mod checkpoint;
pub mod config;
pub mod error;
pub mod event;
pub mod ids;
pub mod log;
pub mod membership;
pub mod message;
pub mod node;
pub mod snapshot;

pub use action::{Action, ClientResult, ConfigResult};
pub use config::{BugProfile, Config};
pub use error::{CheckpointError, ConfigError, ProtocolError, SnapshotError};
pub use event::{Event, HardState, PersistKind};
pub use ids::{ClientId, LogIndex, NodeId, Term, Tick};
pub use log::{EntryKind, Log, LogEntry};
pub use membership::{ClusterConfig, ConfigChange, ConfigState};
pub use message::Message;
pub use node::{Node, NodeStats, PeerStats, Role};
pub use snapshot::SnapshotMeta;

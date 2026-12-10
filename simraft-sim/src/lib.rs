//! simraft-sim: the deterministic simulation harness for simraft-kv.
//!
//! A single-threaded, single-seed simulator drives many simraft-core
//! nodes over a virtual clock, a fault-injecting packet network, and
//! durable-versus-volatile simulated disks, checking the safety
//! oracles from docs/INVARIANTS.md after every tick and verifying
//! recorded client histories with a per-key Wing and Gong
//! linearizability checker (docs/ARCHITECTURE.md section 12).
//!
//! # Example
//!
//! Run one seed through the harness and check its report. The seed
//! alone decides the run, so two runs of seed 912 end with the same
//! state digest.
//!
//! ```
//! use simraft_sim::{Harness, SimConfig, Verdict};
//!
//! let config = SimConfig {
//!     seed: 912,
//!     ..SimConfig::default()
//! };
//! let first = Harness::new(config.clone()).run();
//! let second = Harness::new(config).run();
//!
//! assert!(first.passed());
//! assert_eq!(first.verdict, Verdict::Linearizable);
//! assert_eq!(first.state_digest, second.state_digest);
//! ```
//!
//! The `simraft-sim` binary runs the same harness from the command
//! line. See `examples/README.md` in the repository for a sweep over
//! many seeds and its captured output.
//!
//! This crate forbids unsafe code.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod clock;
pub mod completions;
pub mod disk;
pub mod faults;
pub mod harness;
pub mod history;
pub mod liz;
pub mod oracle;
pub mod report_html;
pub mod rng;
pub mod shrink;
pub mod trace;

/// The section 7.1 frame codec lives in simraft-wire, shared
/// with the simraft-node adapter; it is re-exported here under
/// its original module path.
pub use simraft_wire as wire;

/// The version of the simulator trace format emitted by this crate.
pub const TRACE_FORMAT_VERSION: u16 = 1;

pub use completions::{Shell, completions_script};
pub use faults::{DirectedCut, FaultConfig, ScriptedOp};
pub use harness::{Harness, RunReport, SimConfig};
pub use history::{History, Op, OpRecord, OpResult};
pub use liz::{Checker, Verdict};
pub use oracle::{NodeView, OracleState, OracleViolation};
pub use report_html::{render_trace_html, render_trace_svg};
pub use rng::Rng;
pub use shrink::{ShrinkReport, shrink_failure, shrink_failure_from_report};
pub use trace::{LOG_DIGEST_DOMAIN, STATE_DIGEST_DOMAIN, Trace, digest_hex, domain_digest_hex};
pub use wire::{WireError, decode_frame, encode_frame};

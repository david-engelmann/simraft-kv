//! The seeded fault schedule.
//!
//! Docs/ARCHITECTURE.md sections 12.2 and 12.4: packet drop,
//! duplication and latency faults, directed partitions with tick
//! spans, crash and clock-jump rates for the chaos phase, and
//! scripted operations a scenario can schedule at exact ticks.

use crate::rng::Rng;
use simraft_core::{ConfigChange, LogIndex, NodeId};

/// A directed partition: delivery from `from` to `to` is denied
/// while the tick is in `[start, end)`. The reverse direction is
/// unaffected unless it has its own cut.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DirectedCut {
    /// The sender whose packets are denied.
    pub from: NodeId,
    /// The receiver they never reach.
    pub to: NodeId,
    /// The first denied tick.
    pub start: u64,
    /// The first tick delivered again.
    pub end: u64,
}

impl DirectedCut {
    /// Whether this cut denies delivery at `tick`.
    #[must_use]
    pub fn denies(&self, from: NodeId, to: NodeId, tick: u64) -> bool {
        self.from == from && self.to == to && tick >= self.start && tick < self.end
    }
}

/// An operation a scenario schedules at an exact tick.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScriptedOp {
    /// Ask the current leader to propose this membership change.
    ProposeConfig(ConfigChange),
    /// Ask the current leader to propose its own removal (the
    /// self-removal scenario, invariant M-03).
    RemoveLeader,
    /// Crash this node now (it restarts after the harness's restart
    /// delay with only its durable state).
    Crash(NodeId),
    /// Flip one byte in this node's durable log record for
    /// `index` (post-M4 Lane 2). The record's checksum fails at
    /// the next restore, which truncates the log there
    /// (invariant H-05). No-op when the record is absent.
    CorruptLog {
        /// The node whose durable log is corrupted.
        node: NodeId,
        /// The log index whose record is corrupted.
        index: LogIndex,
    },
    /// Flip one byte in this node's durable snapshot payload
    /// (post-M4 Lane 2). The payload's checksum fails at the
    /// next restore, which rejects the snapshot and replays
    /// the log instead (invariant H-06). No-op when the node
    /// holds no durable snapshot.
    CorruptSnapshot {
        /// The node whose durable snapshot is corrupted.
        node: NodeId,
    },
    /// Jump the virtual clock forward by this many ticks at once.
    JumpClock(u64),
    /// Advance one node's local clock offset relative to global virtual time.
    SkewClock {
        /// The node whose local clock jumps forward.
        node: NodeId,
        /// The additional clock offset in ticks.
        delta: u64,
    },
}

/// The fault knobs of a run. All rates are per mille.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FaultConfig {
    /// Per-packet drop probability during the chaos phase.
    pub drop_per_mille: u64,
    /// Per-packet duplication probability during the chaos phase.
    pub duplicate_per_mille: u64,
    /// Per-packet bit-flip probability during the chaos phase
    /// (post-M4 Lane 2): one seeded bit of the encoded frame is
    /// flipped before delivery, so the receiver's frame checks
    /// (magic, length, CRC-32) reject it (invariant H-04).
    pub corrupt_per_mille: u64,
    /// The latency range a packet's delivery delay is drawn from,
    /// in ticks, during the chaos phase.
    pub latency_min: u64,
    /// The top of the chaos latency range.
    pub latency_max: u64,
    /// Upper bound on fsync completion delay during the chaos phase,
    /// in ticks (`1` means fixed 1-tick fsync without jitter).
    pub fsync_delay_max: u64,
    /// Per-node, per-tick crash probability during the chaos phase.
    pub crash_per_mille: u64,
    /// Per-tick clock jump probability during the chaos phase.
    pub clock_jump_per_mille: u64,
    /// The largest single clock jump, in ticks.
    pub max_clock_jump: u64,
    /// Per-node, per-tick local clock skew probability during the chaos phase.
    pub node_clock_skew_per_mille: u64,
    /// Maximum local clock skew jump applied to a single node, in ticks.
    pub max_node_clock_skew: u64,
    /// Per-crash probability that the crashing node's durable snapshot
    /// suffers a one-byte bit-flip tested on restart (`H-06`).
    pub snapshot_corrupt_on_crash_per_mille: u64,
    /// The directed partitions in force (their spans decide when).
    pub partitions: Vec<DirectedCut>,
}

impl Default for FaultConfig {
    fn default() -> Self {
        Self {
            drop_per_mille: 20,
            duplicate_per_mille: 10,
            corrupt_per_mille: 0,
            latency_min: 1,
            latency_max: 10,
            fsync_delay_max: 1,
            crash_per_mille: 1,
            clock_jump_per_mille: 2,
            max_clock_jump: 5_000,
            node_clock_skew_per_mille: 0,
            max_node_clock_skew: 0,
            snapshot_corrupt_on_crash_per_mille: 0,
            partitions: Vec::new(),
        }
    }
}

impl FaultConfig {
    /// A fault-free configuration: no drops, no duplicates, fixed
    /// minimal latency, no crashes, no jumps, no partitions.
    #[must_use]
    pub const fn none() -> Self {
        Self {
            drop_per_mille: 0,
            duplicate_per_mille: 0,
            corrupt_per_mille: 0,
            latency_min: 1,
            latency_max: 1,
            fsync_delay_max: 1,
            crash_per_mille: 0,
            clock_jump_per_mille: 0,
            max_clock_jump: 0,
            node_clock_skew_per_mille: 0,
            max_node_clock_skew: 0,
            snapshot_corrupt_on_crash_per_mille: 0,
            partitions: Vec::new(),
        }
    }

    /// A deterministic multi-fault chaos profile derived from `seed`.
    ///
    /// Combines packet drops, duplicates, variable reordering latency,
    /// minor wire-frame bit-flip corruption, node crashes, clock jumps,
    /// and intermittent asymmetric/chain/isolation partitions strictly
    /// inside `[0, chaos_ticks)`.
    #[must_use]
    pub fn chaos(seed: u64, node_count: usize, chaos_ticks: u64) -> Self {
        let mut rng = Rng::new(seed ^ 0xC4A0_5EC4_A05E_0001);
        let mut partitions = Vec::new();
        let n = u64::try_from(node_count).unwrap_or(0);
        if n >= 2 && chaos_ticks >= 1_200 {
            let usable_end = chaos_ticks.saturating_sub(200);
            let mut cursor = 200_u64 + rng.next_below(250);
            for _ in 0..2 {
                if cursor + 400 >= usable_end {
                    break;
                }
                // Spans stay within [350, 900] ticks: a partition's
                // divergence must remain re-convergeable inside the
                // heal phase. The 450..1600 distribution tried in
                // December 2026 broke convergence and leader
                // completeness on the weekly sweep (seeds 11435,
                // 25777, 31459, 57044, 74566, 98251, pinned in
                // regression_chaos_convergence.rs).
                let max_span = (usable_end - cursor).min(900);
                let span = rng.range_inclusive(350.min(max_span), max_span);
                let end = cursor + span;
                let a = 1 + rng.next_below(n);
                let mut b = 1 + rng.next_below(n - 1);
                if b >= a {
                    b += 1;
                }
                match rng.next_below(3) {
                    0 => {
                        // Asymmetric one-way cut: A cannot reach B, B can reach A.
                        partitions.push(DirectedCut {
                            from: NodeId(a),
                            to: NodeId(b),
                            start: cursor,
                            end,
                        });
                    }
                    1 if n >= 3 => {
                        // Chain partition: A and B cannot reach each other directly,
                        // while intermediate nodes still bridge them.
                        partitions.push(DirectedCut {
                            from: NodeId(a),
                            to: NodeId(b),
                            start: cursor,
                            end,
                        });
                        partitions.push(DirectedCut {
                            from: NodeId(b),
                            to: NodeId(a),
                            start: cursor,
                            end,
                        });
                    }
                    _ => {
                        // Full isolation of node A from every peer.
                        for peer in 1..=n {
                            if peer != a {
                                partitions.push(DirectedCut {
                                    from: NodeId(a),
                                    to: NodeId(peer),
                                    start: cursor,
                                    end,
                                });
                                partitions.push(DirectedCut {
                                    from: NodeId(peer),
                                    to: NodeId(a),
                                    start: cursor,
                                    end,
                                });
                            }
                        }
                    }
                }
                cursor = end + rng.range_inclusive(250, 500);
            }
        }
        Self {
            drop_per_mille: 30,
            duplicate_per_mille: 15,
            corrupt_per_mille: 15,
            latency_min: 1,
            latency_max: 15,
            fsync_delay_max: 8,
            crash_per_mille: 1,
            clock_jump_per_mille: 1,
            max_clock_jump: 2_000,
            node_clock_skew_per_mille: 3,
            max_node_clock_skew: 120,
            snapshot_corrupt_on_crash_per_mille: 50,
            partitions,
        }
    }
}

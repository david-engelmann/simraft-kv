//! Browser WebAssembly bridge over `simraft-core`, `simraft-kv`, and the
//! deterministic `simraft-sim` chaos harness and SVG swimlane renderer.
//!
//! All consensus transitions, fault injection, per-event safety oracles,
//! Wing and Gong linearizability checking, SHA-256 digests, live cluster
//! HTML rendering, and Porcupine-style SVG chart generation execute inside
//! pure Rust here and in the workspace crates.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use simraft_core::{
    Action, BugProfile, ClientId, ClusterConfig, Config, EntryKind, Event, HardState, LogEntry,
    LogIndex, Message, Node, NodeId, PersistKind, Role, SnapshotMeta, Term,
};
use simraft_kv::{
    ApplyOutcome, CommandResult, KvOp, KvStateMachine, decode_snapshot, encode_command,
    encode_snapshot,
};
use simraft_sim::clock::EventQueue;
use simraft_sim::disk::SimDisk;
use simraft_sim::faults::{DirectedCut, FaultConfig, ScriptedOp};
use simraft_sim::history::{History, Op, OpResult};
use simraft_sim::liz::{Checker, Verdict};
use simraft_sim::oracle::{NodeView, OracleState, OracleViolation};
use simraft_sim::{Harness, RunReport, SimConfig, decode_frame, encode_frame, render_trace_svg};
use wasm_bindgen::prelude::*;

fn escape_json(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len() + 8);
    for ch in raw.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out
}

fn escape_html(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            other => out.push(other),
        }
    }
    out
}

fn parse_bug_profile(raw: &str) -> BugProfile {
    match raw.trim().to_ascii_lowercase().as_str() {
        "figure8-commit" | "figure8" => BugProfile::Figure8Commit,
        "stale-local-read" | "stale-read" => BugProfile::StaleLocalRead,
        "respond-before-fsync" | "fsync" => BugProfile::RespondBeforeFsync,
        "skip-prevote" | "skip-pre-vote" => BugProfile::SkipPreVote,
        _ => BugProfile::None,
    }
}

fn bug_profile_slug(bug: BugProfile) -> &'static str {
    match bug {
        BugProfile::None => "none",
        BugProfile::Figure8Commit => "figure8-commit",
        BugProfile::StaleLocalRead => "stale-local-read",
        BugProfile::RespondBeforeFsync => "respond-before-fsync",
        BugProfile::SkipPreVote => "skip-prevote",
    }
}

fn isolate_node(node: u64, cluster_size: u64, start: u64, end: u64) -> Vec<DirectedCut> {
    let mut cuts = Vec::new();
    for peer in 1..=cluster_size {
        if peer != node {
            cuts.push(DirectedCut {
                from: NodeId(node),
                to: NodeId(peer),
                start,
                end,
            });
            cuts.push(DirectedCut {
                from: NodeId(peer),
                to: NodeId(node),
                start,
                end,
            });
        }
    }
    cuts
}

fn figure8_schedule(bug_profile: BugProfile) -> SimConfig {
    let crash_t = 1_702_u64;
    let mut faults = FaultConfig::none();
    faults.partitions.extend(isolate_node(4, 5, 0, 1_400));
    faults.partitions.extend(isolate_node(5, 5, 0, 1_400));
    for a in [2_u64, 3] {
        for b in [4_u64, 5] {
            faults.partitions.push(DirectedCut {
                from: NodeId(a),
                to: NodeId(b),
                start: 645,
                end: 1_620,
            });
            faults.partitions.push(DirectedCut {
                from: NodeId(b),
                to: NodeId(a),
                start: 645,
                end: 1_620,
            });
        }
    }
    for (a, b) in [(1_u64, 2_u64), (1, 3)] {
        faults.partitions.push(DirectedCut {
            from: NodeId(a),
            to: NodeId(b),
            start: 645,
            end: crash_t + 10,
        });
        faults.partitions.push(DirectedCut {
            from: NodeId(b),
            to: NodeId(a),
            start: 645,
            end: crash_t + 10,
        });
    }
    for b in [4_u64, 5] {
        faults.partitions.push(DirectedCut {
            from: NodeId(1),
            to: NodeId(b),
            start: 1_607,
            end: crash_t + 10,
        });
        faults.partitions.push(DirectedCut {
            from: NodeId(b),
            to: NodeId(1),
            start: 1_607,
            end: crash_t + 10,
        });
    }
    for a in [2_u64, 3] {
        for b in [1_u64, 4, 5] {
            faults.partitions.push(DirectedCut {
                from: NodeId(a),
                to: NodeId(b),
                start: crash_t,
                end: 3_500,
            });
            faults.partitions.push(DirectedCut {
                from: NodeId(b),
                to: NodeId(a),
                start: crash_t,
                end: 3_500,
            });
        }
    }
    SimConfig {
        seed: 7,
        node_count: 5,
        chaos_ticks: 4_000,
        heal_ticks: 3_000,
        faults,
        core: Config {
            max_entries_per_append: 1,
            bug_profile,
            ..Config::default()
        },
        scripted: vec![
            (1_610, ScriptedOp::Crash(NodeId(1))),
            (crash_t, ScriptedOp::Crash(NodeId(3))),
            (crash_t, ScriptedOp::Crash(NodeId(2))),
        ],
        ..SimConfig::default()
    }
}

fn build_custom_config(
    seed: u64,
    nodes: u32,
    ticks: u32,
    chaos: bool,
    bug: BugProfile,
) -> (SimConfig, bool, String) {
    let node_count = usize::try_from(nodes).unwrap_or(3).clamp(1, 9);
    let total_ticks = u64::from(ticks).clamp(200, 20_000);
    let chaos_ticks = total_ticks / 2;
    let heal_ticks = total_ticks - chaos_ticks;
    let faults = if chaos {
        FaultConfig::chaos(seed, node_count, chaos_ticks)
    } else {
        FaultConfig::none()
    };
    let core = Config {
        max_entries_per_append: if bug == BugProfile::Figure8Commit {
            1
        } else {
            Config::default().max_entries_per_append
        },
        bug_profile: bug,
        ..Config::default()
    };
    let mut cli =
        format!("simraft-sim --seed {seed} --seeds 1 --nodes {node_count} --ticks {total_ticks}");
    if chaos {
        cli.push_str(" --chaos");
    }
    if bug != BugProfile::None {
        let _ = write!(cli, " --inject-bug {}", bug_profile_slug(bug));
    }
    cli.push_str(" --trace");
    let cfg = SimConfig {
        seed,
        node_count,
        core,
        chaos_ticks,
        heal_ticks,
        faults,
        ..SimConfig::default()
    };
    (cfg, chaos, cli)
}

fn build_preset_or_custom(
    seed: u64,
    nodes: u32,
    ticks: u32,
    chaos: bool,
    bug_profile: &str,
    preset: &str,
) -> (SimConfig, bool, String) {
    let bug = parse_bug_profile(bug_profile);
    match preset.trim() {
        "healthy-chaos" => {
            let cfg = SimConfig {
                seed: 912,
                node_count: 3,
                chaos_ticks: 4_000,
                heal_ticks: 4_000,
                faults: FaultConfig::chaos(912, 3, 4_000),
                ..SimConfig::default()
            };
            let cli = "simraft-sim --seed 912 --seeds 1 --nodes 3 --ticks 8000 --chaos --trace"
                .to_string();
            (cfg, true, cli)
        }
        "bug-stale-read" => {
            let mut cfg = SimConfig {
                seed: 30,
                node_count: 3,
                chaos_ticks: 4_000,
                heal_ticks: 4_000,
                faults: FaultConfig::chaos(30, 3, 4_000),
                ..SimConfig::default()
            };
            cfg.core.bug_profile = BugProfile::StaleLocalRead;
            let cli = "simraft-sim --seed 30 --seeds 1 --nodes 3 --ticks 8000 --chaos --inject-bug stale-local-read --trace".to_string();
            (cfg, true, cli)
        }
        "bug-figure8" => {
            let cfg = figure8_schedule(BugProfile::Figure8Commit);
            let cli =
                "cargo test -p simraft-sim --test bug_injection figure8_commit -- --nocapture"
                    .to_string();
            (cfg, false, cli)
        }
        "bug-fsync" => {
            let mut cfg = SimConfig {
                seed: 35,
                node_count: 3,
                chaos_ticks: 4_000,
                heal_ticks: 4_000,
                faults: FaultConfig::chaos(35, 3, 4_000),
                ..SimConfig::default()
            };
            cfg.core.bug_profile = BugProfile::RespondBeforeFsync;
            let cli = "simraft-sim --seed 35 --seeds 1 --nodes 3 --ticks 8000 --chaos --inject-bug respond-before-fsync --trace".to_string();
            (cfg, true, cli)
        }
        "bug-skip-prevote" => {
            let mut faults = FaultConfig::none();
            faults.partitions = isolate_node(3, 3, 1_200, 4_200);
            let cfg = SimConfig {
                seed: 51,
                node_count: 3,
                chaos_ticks: 4_500,
                heal_ticks: 2_500,
                faults,
                core: Config {
                    bug_profile: BugProfile::SkipPreVote,
                    ..Config::default()
                },
                ..SimConfig::default()
            };
            let cli = "cargo test -p simraft-sim --test bug_injection skip_prevote -- --nocapture"
                .to_string();
            (cfg, false, cli)
        }
        _ => build_custom_config(seed, nodes, ticks, chaos, bug),
    }
}

fn verdict_and_witness(report: &RunReport) -> (&'static str, String) {
    match &report.verdict {
        Verdict::Linearizable => ("linearizable", String::new()),
        Verdict::NotLinearizable {
            key,
            prefix_len,
            witness,
        } => {
            let key_text = String::from_utf8_lossy(key);
            let mut summary = format!(
                "key={key_text}, minimal_prefix={prefix_len} ({} ops):",
                witness.len()
            );
            for rec in witness.iter().rev().take(4).rev() {
                let kind = match &rec.op {
                    Op::Put { value, .. } => format!("Put({})", String::from_utf8_lossy(value)),
                    Op::Get { .. } => "Get".to_string(),
                    Op::Delete { .. } => "Del".to_string(),
                };
                let res = match &rec.result {
                    Some(OpResult::Ack) => "ok".to_string(),
                    Some(OpResult::Value(Some(v))) => String::from_utf8_lossy(v).to_string(),
                    Some(OpResult::Value(None)) => "None".to_string(),
                    Some(OpResult::Error(e)) => format!("err({e})"),
                    None => "pending".to_string(),
                };
                let _ = write!(summary, " [{kind}->{res} @t={}]", rec.invoke_tick);
            }
            ("not_linearizable", summary)
        }
        Verdict::Unknown => ("unknown", "step budget exhausted".to_string()),
    }
}

fn encode_run_json(
    report: &RunReport,
    chaos_used: bool,
    cli_repro: &str,
    comparison_note: &str,
) -> String {
    let (verdict, witness_summary) = verdict_and_witness(report);
    let oracle_str = report
        .oracle_failure
        .as_ref()
        .map_or_else(String::new, |v| format!("{}: {}", v.oracle, v.detail));
    let ops_completed = report
        .history
        .records()
        .iter()
        .filter(|r| r.return_tick.is_some())
        .count();
    let svg = render_trace_svg(report);
    let trace_text = report.trace.render();

    format!(
        "{{\"seed\":\"{}\",\"chaos\":{},\"completed\":{},\"converged\":{},\"leader_converged\":{},\"ticks\":{},\"max_term\":{},\"step_downs\":{},\"verdict\":\"{}\",\"oracle_failure\":\"{}\",\"witness_summary\":\"{}\",\"comparison_note\":\"{}\",\"digest\":\"{}\",\"passed\":{},\"max_commit_latency_ticks\":{},\"ops_total\":{},\"ops_completed\":{},\"cli_repro\":\"{}\",\"svg\":\"{}\",\"trace\":\"{}\"}}",
        report.seed,
        chaos_used,
        report.completed,
        report.converged,
        report.leader_converged,
        report.ticks_run,
        report.max_term.0,
        report.step_downs,
        verdict,
        escape_json(&oracle_str),
        escape_json(&witness_summary),
        escape_json(comparison_note),
        escape_json(&report.state_digest),
        report.passed(),
        report.max_commit_latency_ticks,
        report.history.len(),
        ops_completed,
        escape_json(cli_repro),
        escape_json(&svg),
        escape_json(&trace_text),
    )
}

/// Run a full seeded simulation or preset inside WebAssembly and return rich
/// JSON with the rendered Porcupine SVG swimlane, witness, oracle verdict,
/// baseline comparison (when running `skip-prevote`), and CLI command.
#[must_use]
#[wasm_bindgen]
pub fn run_sim_json(
    seed_str: &str,
    nodes: u32,
    ticks: u32,
    chaos: bool,
    bug_profile: &str,
    preset: &str,
) -> String {
    let seed = match seed_str.trim().parse::<u64>() {
        Ok(val) => val,
        Err(_) if preset.trim().is_empty() || preset.trim() == "custom" => {
            return format!(
                "{{\"error\":\"invalid 64-bit unsigned seed: {}\"}}",
                escape_json(seed_str)
            );
        }
        Err(_) => 0,
    };

    let (config, chaos_used, cli_repro) =
        build_preset_or_custom(seed, nodes, ticks, chaos, bug_profile, preset);
    let report = Harness::new(config.clone()).run();

    let comparison_note = if config.core.bug_profile == BugProfile::SkipPreVote {
        let mut baseline_cfg = config;
        baseline_cfg.core.bug_profile = BugProfile::None;
        let baseline = Harness::new(baseline_cfg).run();
        format!(
            "Pre-Vote comparison: bug skipped Pre-Vote (max_term T{} vs T{}, step-downs {} vs {}).",
            report.max_term.0, baseline.max_term.0, report.step_downs, baseline.step_downs
        )
    } else {
        String::new()
    };

    encode_run_json(&report, chaos_used, &cli_repro, &comparison_note)
}

/// Legacy single-purpose Chaos entry point preserved for backwards compatibility.
#[must_use]
#[wasm_bindgen]
pub fn run_chaos_sim(seed: u32, nodes: u32, ticks: u32, chaos: bool) -> String {
    run_sim_json(&seed.to_string(), nodes, ticks, chaos, "none", "custom")
}

// ---------------------------------------------------------------------------
// Interactive Live Cluster workbench (`InteractiveCluster`)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy)]
enum LiveFsync {
    Hard,
    Entries,
    Snapshot,
}

#[derive(Debug)]
enum LiveEvent {
    Deliver {
        to: NodeId,
        frame: Vec<u8>,
    },
    Fsync {
        node: NodeId,
        epoch: u64,
        kind: LiveFsync,
    },
}

struct LiveNode {
    node: Node,
    machine: KvStateMachine,
    disk: SimDisk,
    alive: bool,
    partitioned: bool,
    epoch: u64,
    applied: Vec<(LogIndex, LogEntry)>,
    deferred_reads: Vec<(u64, Vec<u8>, LogIndex)>,
}

/// Interactive step-by-step multi-node Raft cluster driven directly from the browser.
#[wasm_bindgen]
pub struct InteractiveCluster {
    now: u64,
    seed: u64,
    bug_profile: BugProfile,
    genesis: ClusterConfig,
    nodes: BTreeMap<NodeId, LiveNode>,
    queue: EventQueue<LiveEvent>,
    oracle: OracleState,
    oracle_failure: Option<OracleViolation>,
    history: History,
    verdict: Verdict,
    client_id: ClientId,
    next_seq: u64,
    next_request_id: u64,
    open_writes: BTreeMap<(ClientId, u64), usize>,
    open_reads: BTreeMap<u64, usize>,
    outcomes: BTreeMap<(ClientId, u64), OpResult>,
    awaiting_outcome: BTreeMap<(ClientId, u64), usize>,
    events: Vec<String>,
}

#[wasm_bindgen]
impl InteractiveCluster {
    /// Construct a fresh interactive 3- or 5-node cluster.
    #[must_use]
    #[wasm_bindgen(constructor)]
    pub fn new(nodes: u32, seed_str: &str, bug_profile: &str) -> Self {
        let seed = seed_str.trim().parse::<u64>().unwrap_or(42);
        let count = usize::try_from(nodes).unwrap_or(3).clamp(3, 5);
        let bug = parse_bug_profile(bug_profile);
        let mut cluster = Self::build(count, seed, bug);
        cluster.log_event(format!(
            "initialized {count}-node cluster (seed={seed}, bug={})",
            bug_profile_slug(bug)
        ));
        cluster
    }

    /// Re-initialize the cluster with new parameters.
    pub fn reset(&mut self, nodes: u32, seed_str: &str, bug_profile: &str) {
        let seed = seed_str.trim().parse::<u64>().unwrap_or(42);
        let count = usize::try_from(nodes).unwrap_or(3).clamp(3, 5);
        let bug = parse_bug_profile(bug_profile);
        *self = Self::build(count, seed, bug);
        self.log_event(format!(
            "reset {count}-node cluster (seed={seed}, bug={})",
            bug_profile_slug(bug)
        ));
    }

    /// Change the active `BugProfile` across all cluster members cleanly.
    pub fn set_bug_profile(&mut self, bug_profile: &str) {
        let bug = parse_bug_profile(bug_profile);
        self.bug_profile = bug;
        for sim in self.nodes.values_mut() {
            sim.node.set_bug_profile(bug);
        }
        self.log_event(format!("bug profile set to {}", bug_profile_slug(bug)));
    }

    /// Advance the live interactive cluster by `delta` virtual ticks.
    pub fn step_ticks(&mut self, delta: u32) {
        let steps = u64::from(delta).clamp(1, 5_000);
        for _ in 0..steps {
            self.now += 1;
            self.drain_due_events();
            if self.now.is_multiple_of(10) {
                let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
                for id in ids {
                    if self.nodes.get(&id).is_some_and(|n| n.alive) {
                        self.step_node(id, Event::Tick { now: self.now });
                    }
                }
            }
            self.run_oracles();
        }
        self.verdict = Checker::with_budget(200_000).check(self.history.records());
    }

    /// Propose a key-value `Put` against the active leader (or node 1 if none).
    pub fn propose_put(&mut self, key: &str, val: &str) {
        let key_bytes = key.trim().as_bytes().to_vec();
        if key_bytes.is_empty() {
            self.log_event("ignored Put with empty key".to_string());
            return;
        }
        let val_bytes = val.as_bytes().to_vec();
        let Some(target) = self.pick_write_target() else {
            self.log_event("no alive nodes to accept Put".to_string());
            return;
        };
        self.next_seq += 1;
        let seq = self.next_seq;
        let record = self.history.invoke(
            self.client_id.0,
            self.now,
            Op::Put {
                key: key_bytes.clone(),
                value: val_bytes.clone(),
            },
        );
        self.open_writes.insert((self.client_id, seq), record);
        let Ok(payload) = encode_command(
            self.client_id,
            seq,
            &KvOp::Put {
                key: key_bytes,
                value: val_bytes,
            },
        ) else {
            return;
        };
        self.log_event(format!(
            "client Put({key}={val}) -> n{} @t={}",
            target.0, self.now
        ));
        self.step_node(
            target,
            Event::Propose {
                client_id: self.client_id,
                seq,
                payload,
            },
        );
        self.run_oracles();
        self.verdict = Checker::with_budget(200_000).check(self.history.records());
    }

    /// Issue a `ReadIndex` `Get` against a specific node (`target_node > 0`) or active leader (`0`).
    pub fn propose_get(&mut self, target_node: u32, key: &str) {
        let key_bytes = key.trim().as_bytes().to_vec();
        if key_bytes.is_empty() {
            self.log_event("ignored Get with empty key".to_string());
            return;
        }
        let target = if target_node > 0 {
            let requested = NodeId(u64::from(target_node));
            if self.nodes.get(&requested).is_some_and(|n| n.alive) {
                requested
            } else {
                self.log_event(format!(
                    "n{target_node} is crashed; cannot serve Get({key})"
                ));
                return;
            }
        } else if let Some(auto) = self.pick_write_target() {
            auto
        } else {
            self.log_event("no alive nodes to accept Get".to_string());
            return;
        };
        self.next_request_id += 1;
        let request_id = self.next_request_id;
        let record = self.history.invoke(
            self.client_id.0,
            self.now,
            Op::Get {
                key: key_bytes.clone(),
            },
        );
        self.open_reads.insert(request_id, record);
        self.log_event(format!(
            "client Get({key}) -> n{} @t={}",
            target.0, self.now
        ));
        self.step_node(
            target,
            Event::ReadIndex {
                request_id,
                key: key_bytes,
            },
        );
        self.run_oracles();
        self.verdict = Checker::with_budget(200_000).check(self.history.records());
    }

    /// Crash node `id`, discarding un-fsynced volatile disk buffers.
    pub fn crash_node(&mut self, id: u32) {
        let nid = NodeId(u64::from(id));
        let Some(sim) = self.nodes.get_mut(&nid) else {
            return;
        };
        if !sim.alive {
            return;
        }
        sim.alive = false;
        sim.epoch += 1;
        sim.disk.crash();
        sim.deferred_reads.clear();
        self.oracle.forget_node(nid);
        self.log_event(format!("CRASH n{id} @t={}", self.now));
    }

    /// Restart crashed node `id` from durable `SimDisk` state.
    pub fn restart_node(&mut self, id: u32) {
        let nid = NodeId(u64::from(id));
        let Some(existing) = self.nodes.get(&nid) else {
            return;
        };
        if existing.alive {
            return;
        }
        let hard = existing.disk.durable_hard().unwrap_or(HardState {
            current_term: Term::ZERO,
            voted_for: None,
        });
        let snapshot = existing.disk.durable_snapshot().cloned();
        let mut machine = KvStateMachine::with_max_sessions(10_000);
        let mut boot_snapshot = None;
        if let Some((meta, data)) = snapshot
            && let Ok(parts) = decode_snapshot(&data)
        {
            machine.install_snapshot(parts);
            boot_snapshot = Some((meta, data));
        }
        let restore = if boot_snapshot.is_some() {
            existing.disk.restore_log()
        } else {
            existing.disk.restore_whole_log()
        };
        let cfg = Config {
            bug_profile: self.bug_profile,
            ..Config::default()
        };
        let Ok(mut node) = Node::new(nid, cfg, self.genesis.clone(), self.seed ^ nid.0) else {
            return;
        };
        let mut actions = node.step(Event::Restored {
            hard_state: hard,
            entries: restore.entries,
            snapshot: boot_snapshot.as_ref().map(|(m, _)| m.clone()),
        });
        if let Some((meta, data)) = boot_snapshot {
            actions.extend(node.step(Event::SnapshotLoaded { meta, data }));
        }
        if let Some(sim) = self.nodes.get_mut(&nid) {
            sim.node = node;
            sim.machine = machine;
            sim.alive = true;
            sim.applied.clear();
            sim.deferred_reads.clear();
        }
        self.log_event(format!("RESTART n{id} @t={}", self.now));
        self.handle_actions(nid, actions);
    }

    /// Toggle symmetric network partition isolation on node `id`.
    pub fn toggle_partition(&mut self, id: u32) {
        let nid = NodeId(u64::from(id));
        if let Some(sim) = self.nodes.get_mut(&nid) {
            sim.partitioned = !sim.partitioned;
            let state = if sim.partitioned {
                "ISOLATED"
            } else {
                "HEALED"
            };
            self.log_event(format!("NETWORK n{id} {state} @t={}", self.now));
        }
    }

    /// Return current cluster telemetry, Rust-rendered HTML node cards, oracle verdict,
    /// linearizability state, and event feed as a JSON string.
    #[must_use]
    pub fn state_json(&self) -> String {
        let cards_html = self.render_cards_html();
        let oracle_text = self.oracle_failure.as_ref().map_or_else(
            || "clean (S-01..S-05 pass)".to_string(),
            ToString::to_string,
        );
        let (liz_status, liz_detail) = match &self.verdict {
            Verdict::Linearizable => ("Linearizable", String::new()),
            Verdict::NotLinearizable {
                key,
                prefix_len,
                witness,
            } => (
                "NotLinearizable",
                format!(
                    "key={} prefix={prefix_len} ops={}",
                    String::from_utf8_lossy(key),
                    witness.len()
                ),
            ),
            Verdict::Unknown => ("Unknown", "step budget exceeded".to_string()),
        };
        let events_text = self.events.join("\n");
        let passed = self.oracle_failure.is_none() && self.verdict == Verdict::Linearizable;
        format!(
            "{{\"now\":{},\"bug_profile\":\"{}\",\"passed\":{},\"oracle\":\"{}\",\"verdict\":\"{}\",\"verdict_detail\":\"{}\",\"ops_total\":{},\"cards_html\":\"{}\",\"events\":\"{}\"}}",
            self.now,
            bug_profile_slug(self.bug_profile),
            passed,
            escape_json(&oracle_text),
            liz_status,
            escape_json(&liz_detail),
            self.history.len(),
            escape_json(&cards_html),
            escape_json(&events_text),
        )
    }
}

impl InteractiveCluster {
    fn build(count: usize, seed: u64, bug_profile: BugProfile) -> Self {
        let ids: Vec<NodeId> = (1..=u64::try_from(count).unwrap_or(3))
            .map(NodeId)
            .collect();
        let genesis = ClusterConfig::new(ids.clone(), Vec::new()).expect("cluster validates");
        let mut cfg = Config {
            bug_profile,
            ..Config::default()
        };
        if bug_profile == BugProfile::Figure8Commit {
            cfg.max_entries_per_append = 1;
        }
        let mut nodes = BTreeMap::new();
        for id in ids {
            let node = Node::new(id, cfg.clone(), genesis.clone(), seed ^ id.0)
                .expect("core config validates");
            nodes.insert(
                id,
                LiveNode {
                    node,
                    machine: KvStateMachine::with_max_sessions(10_000),
                    disk: SimDisk::new(),
                    alive: true,
                    partitioned: false,
                    epoch: 0,
                    applied: Vec::new(),
                    deferred_reads: Vec::new(),
                },
            );
        }
        Self {
            now: 0,
            seed,
            bug_profile,
            genesis,
            nodes,
            queue: EventQueue::new(),
            oracle: OracleState::new(),
            oracle_failure: None,
            history: History::new(),
            verdict: Verdict::Linearizable,
            client_id: ClientId(500),
            next_seq: 0,
            next_request_id: 0,
            open_writes: BTreeMap::new(),
            open_reads: BTreeMap::new(),
            outcomes: BTreeMap::new(),
            awaiting_outcome: BTreeMap::new(),
            events: Vec::new(),
        }
    }

    fn log_event(&mut self, msg: String) {
        self.events.push(msg);
        if self.events.len() > 60 {
            let drain = self.events.len() - 60;
            self.events.drain(..drain);
        }
    }

    fn pick_write_target(&self) -> Option<NodeId> {
        let best_leader = self
            .nodes
            .iter()
            .filter(|(_, sim)| sim.alive && sim.node.role() == Role::Leader && !sim.partitioned)
            .max_by_key(|(_, sim)| sim.node.current_term())
            .map(|(id, _)| *id);
        best_leader.or_else(|| {
            self.nodes
                .iter()
                .find(|(_, sim)| sim.alive)
                .map(|(id, _)| *id)
        })
    }

    fn drain_due_events(&mut self) {
        while self.queue.peek_tick().is_some_and(|t| t <= self.now) {
            let Some((_, event)) = self.queue.pop() else {
                break;
            };
            match event {
                LiveEvent::Deliver { to, frame } => {
                    if self
                        .nodes
                        .get(&to)
                        .is_some_and(|n| n.alive && !n.partitioned)
                        && let Ok((from, _, msg)) = decode_frame(&frame)
                        && self.nodes.get(&from).is_some_and(|n| !n.partitioned)
                    {
                        self.step_node(to, Event::Message { from, msg });
                    }
                }
                LiveEvent::Fsync { node, epoch, kind } => {
                    if self
                        .nodes
                        .get(&node)
                        .is_some_and(|n| n.alive && n.epoch == epoch)
                    {
                        self.run_fsync(node, kind);
                    }
                }
            }
        }
    }

    fn run_fsync(&mut self, id: NodeId, kind: LiveFsync) {
        match kind {
            LiveFsync::Hard => {
                if let Some(sim) = self.nodes.get_mut(&id) {
                    sim.disk.fsync_hard();
                }
                self.step_node(
                    id,
                    Event::Persisted {
                        kind: PersistKind::HardState,
                        up_to_index: LogIndex::ZERO,
                    },
                );
            }
            LiveFsync::Entries => {
                let up_to = {
                    let sim = self.nodes.get_mut(&id).expect("node exists");
                    sim.disk.fsync_entries();
                    sim.disk.durable_up_to()
                };
                self.step_node(
                    id,
                    Event::Persisted {
                        kind: PersistKind::Entries,
                        up_to_index: up_to,
                    },
                );
            }
            LiveFsync::Snapshot => {
                let snap = {
                    let sim = self.nodes.get_mut(&id).expect("node exists");
                    sim.disk.fsync_snapshot();
                    sim.disk.durable_snapshot().cloned()
                };
                if let Some((meta, data)) = snap {
                    if let Ok(parts) = decode_snapshot(&data)
                        && let Some(sim) = self.nodes.get_mut(&id)
                    {
                        sim.machine.install_snapshot(parts);
                    }
                    self.step_node(id, Event::SnapshotPersisted { meta });
                }
            }
        }
    }

    fn step_node(&mut self, id: NodeId, event: Event) {
        let actions = {
            let Some(sim) = self.nodes.get_mut(&id) else {
                return;
            };
            if !sim.alive {
                return;
            }
            sim.node.step(event)
        };
        self.handle_actions(id, actions);
    }

    fn handle_actions(&mut self, id: NodeId, actions: Vec<Action>) {
        for action in actions {
            match action {
                Action::Send { to, msg } => self.queue_send(id, to, &msg),
                Action::PersistHardState {
                    current_term,
                    voted_for,
                } => {
                    let epoch = {
                        let sim = self.nodes.get_mut(&id).expect("node exists");
                        sim.disk.write_hard(HardState {
                            current_term,
                            voted_for,
                        });
                        sim.epoch
                    };
                    self.queue.push(
                        self.now + 1,
                        LiveEvent::Fsync {
                            node: id,
                            epoch,
                            kind: LiveFsync::Hard,
                        },
                    );
                }
                Action::PersistEntries {
                    from_index,
                    entries,
                } => {
                    let epoch = {
                        let sim = self.nodes.get_mut(&id).expect("node exists");
                        sim.disk.write_entries(from_index, &entries);
                        sim.epoch
                    };
                    self.queue.push(
                        self.now + 1,
                        LiveEvent::Fsync {
                            node: id,
                            epoch,
                            kind: LiveFsync::Entries,
                        },
                    );
                }
                Action::Apply { index, entry } => self.handle_apply(id, index, &entry),
                Action::ReadReady {
                    request_id,
                    key,
                    read_index,
                } => self.handle_read_ready(id, request_id, &key, read_index),
                Action::ReadRejected { request_id, leader } => {
                    if let Some(record) = self.open_reads.remove(&request_id) {
                        self.history.complete(
                            record,
                            self.now,
                            OpResult::Error("not leader".to_string()),
                        );
                        let msg = leader.map_or_else(
                            || format!("n{} rejected ReadIndex (no leader)", id.0),
                            |l| format!("n{} rejected ReadIndex (leader hint n{})", id.0, l.0),
                        );
                        self.log_event(msg);
                    }
                }
                Action::ClientResponse {
                    client_id,
                    seq,
                    result,
                } => self.handle_client_response(client_id, seq, &result),
                Action::PersistSnapshot { meta, data } => {
                    let epoch = {
                        let sim = self.nodes.get_mut(&id).expect("node exists");
                        sim.disk.write_snapshot(meta, data);
                        sim.epoch
                    };
                    self.queue.push(
                        self.now + 1,
                        LiveEvent::Fsync {
                            node: id,
                            epoch,
                            kind: LiveFsync::Snapshot,
                        },
                    );
                }
                Action::LoadSnapshot { meta } => self.serve_load_snapshot(id, meta),
                Action::ConfigResponse { change, result } => {
                    self.log_event(format!("n{} config {change:?}: {result:?}", id.0));
                }
                Action::StepDown { term } => {
                    self.log_event(format!(
                        "n{} stepped down in T{} @t={}",
                        id.0, term.0, self.now
                    ));
                }
            }
        }
    }

    fn queue_send(&mut self, from: NodeId, to: NodeId, msg: &Message) {
        if from == to {
            return;
        }
        let blocked = self.nodes.get(&from).is_some_and(|n| n.partitioned)
            || self.nodes.get(&to).is_some_and(|n| n.partitioned);
        if blocked {
            return;
        }
        if let Ok(frame) = encode_frame(from, to, msg) {
            self.queue
                .push(self.now + 2, LiveEvent::Deliver { to, frame });
        }
    }

    fn serve_load_snapshot(&mut self, id: NodeId, meta: SnapshotMeta) {
        let bytes = {
            let sim = self.nodes.get(&id).expect("node exists");
            match sim.disk.durable_snapshot() {
                Some((stored, data)) if *stored == meta => Some(data.clone()),
                _ => {
                    let term = sim.node.log().term_at(meta.last_included_index);
                    term.filter(|_| sim.machine.last_applied() == meta.last_included_index)
                        .map(|_| {
                            let parts = sim.machine.snapshot_parts(
                                meta.last_included_index,
                                meta.last_included_term,
                                sim.node.cluster(),
                            );
                            encode_snapshot(&parts).expect("snapshot encodes")
                        })
                }
            }
        };
        if let Some(data) = bytes {
            self.step_node(id, Event::SnapshotLoaded { meta, data });
        }
    }

    fn handle_apply(&mut self, id: NodeId, index: LogIndex, entry: &LogEntry) {
        let outcome = {
            let sim = self.nodes.get_mut(&id).expect("node exists");
            sim.applied.push((index, entry.clone()));
            sim.machine.apply(index, entry)
        };
        let mapped = match outcome {
            Ok(ApplyOutcome::Applied { result } | ApplyOutcome::Cached { result }) => {
                if let EntryKind::Command { client_id, seq, .. } = &entry.kind {
                    let r = match result {
                        CommandResult::Ack => OpResult::Ack,
                        CommandResult::Value(v) => OpResult::Value(Some(v)),
                        CommandResult::Error { message, .. } => OpResult::Error(message),
                    };
                    Some(((*client_id, *seq), r))
                } else {
                    None
                }
            }
            Ok(ApplyOutcome::Failed { error }) => {
                if let EntryKind::Command { client_id, seq, .. } = &entry.kind {
                    Some(((*client_id, *seq), OpResult::Error(error.to_string())))
                } else {
                    None
                }
            }
            _ => None,
        };
        if let Some((key, r)) = mapped {
            if let Some(record) = self.awaiting_outcome.remove(&key) {
                self.history.complete(record, self.now, r);
            } else {
                self.outcomes.insert(key, r);
            }
        }
        let ready: Vec<(u64, Vec<u8>, LogIndex)> = {
            let sim = self.nodes.get_mut(&id).expect("node exists");
            let applied = sim.node.last_applied();
            let mut ready = Vec::new();
            sim.deferred_reads.retain(|(req, key, ridx)| {
                if *ridx <= applied {
                    ready.push((*req, key.clone(), *ridx));
                    false
                } else {
                    true
                }
            });
            ready
        };
        for (req, key, ridx) in ready {
            self.handle_read_ready(id, req, &key, ridx);
        }
    }

    fn handle_read_ready(&mut self, id: NodeId, request_id: u64, key: &[u8], read_index: LogIndex) {
        let served = {
            let sim = self.nodes.get(&id).expect("node exists");
            sim.machine
                .read(read_index, key)
                .map(|v| v.map(<[u8]>::to_vec))
        };
        match served {
            Some(val) => {
                if let Some(record) = self.open_reads.remove(&request_id) {
                    let display = val.as_ref().map_or_else(
                        || "None".to_string(),
                        |v| String::from_utf8_lossy(v).to_string(),
                    );
                    self.history
                        .complete(record, self.now, OpResult::Value(val));
                    self.log_event(format!(
                        "ReadReady from n{} -> {display} @t={}",
                        id.0, self.now
                    ));
                }
            }
            None => {
                if let Some(sim) = self.nodes.get_mut(&id) {
                    sim.deferred_reads
                        .push((request_id, key.to_vec(), read_index));
                }
            }
        }
    }

    fn handle_client_response(
        &mut self,
        client_id: ClientId,
        seq: u64,
        result: &simraft_core::ClientResult,
    ) {
        match result {
            simraft_core::ClientResult::Committed => {
                if let Some(record) = self.open_writes.remove(&(client_id, seq)) {
                    match self.outcomes.remove(&(client_id, seq)) {
                        Some(r) => {
                            self.history.complete(record, self.now, r);
                            self.log_event(format!(
                                "Put seq={seq} committed & applied @t={}",
                                self.now
                            ));
                        }
                        None => {
                            self.awaiting_outcome.insert((client_id, seq), record);
                        }
                    }
                }
            }
            simraft_core::ClientResult::NotLeader { leader } => {
                if let Some(record) = self.open_writes.remove(&(client_id, seq)) {
                    self.history.complete(
                        record,
                        self.now,
                        OpResult::Error("not leader".to_string()),
                    );
                    if self.next_seq == seq {
                        self.next_seq -= 1;
                    }
                    self.log_event(format!("Write rejected: not leader (hint={leader:?})"));
                }
            }
            simraft_core::ClientResult::Rejected { error } => {
                if let Some(record) = self.open_writes.remove(&(client_id, seq)) {
                    self.history
                        .complete(record, self.now, OpResult::Error(error.to_string()));
                    if self.next_seq == seq {
                        self.next_seq -= 1;
                    }
                    self.log_event(format!("Write rejected: {error}"));
                }
            }
        }
    }

    fn run_oracles(&mut self) {
        if self.oracle_failure.is_some() {
            return;
        }
        let matches: Vec<Vec<(NodeId, LogIndex)>> = self
            .nodes
            .values()
            .filter(|sim| sim.alive)
            .map(|sim| {
                sim.node
                    .cluster()
                    .members()
                    .filter_map(|peer| sim.node.progress(peer).map(|(_, m)| (peer, m)))
                    .collect()
            })
            .collect();
        let views: Vec<NodeView<'_>> = self
            .nodes
            .iter()
            .filter(|(_, sim)| sim.alive)
            .zip(matches.iter())
            .map(|((id, sim), m)| NodeView {
                id: *id,
                role: sim.node.role(),
                current_term: sim.node.current_term(),
                base_index: sim.node.log().base_index(),
                base_term: sim.node.log().base_term(),
                entries: sim.node.log().entries(),
                commit_index: sim.node.commit_index(),
                last_applied: sim.node.last_applied(),
                applied: &sim.applied,
                match_indexes: m,
            })
            .collect();
        if let Err(violation) = self.oracle.check_all(&views) {
            self.log_event(format!("ORACLE VIOLATION: {violation}"));
            self.oracle_failure = Some(violation);
        }
    }

    fn render_cards_html(&self) -> String {
        let mut html = String::with_capacity(2048);
        for (id, sim) in &self.nodes {
            let (role_text, role_cls) = if sim.alive {
                match sim.node.role() {
                    Role::Leader => ("LEADER", "role-leader"),
                    Role::Candidate => ("CANDIDATE", "role-cand"),
                    Role::PreCandidate => ("PRE-VOTE", "role-cand"),
                    Role::Follower => ("FOLLOWER", "role-foll"),
                }
            } else {
                ("CRASHED", "role-crashed")
            };
            let part_cls = if sim.partitioned { " node-part" } else { "" };
            let part_badge = if sim.partitioned {
                "<span class=\"pill pill-part\">PARTITIONED</span>"
            } else {
                ""
            };
            let crash_btn = if sim.alive {
                format!(
                    "<button type=\"button\" data-act=\"crash\" data-node=\"{}\">Crash</button>",
                    id.0
                )
            } else {
                format!(
                    "<button type=\"button\" data-act=\"restart\" data-node=\"{}\">Restart</button>",
                    id.0
                )
            };
            let part_btn = if sim.partitioned { "Heal" } else { "Isolate" };

            let applied = sim.machine.last_applied();
            let term = sim
                .node
                .log()
                .term_at(applied)
                .unwrap_or_else(|| sim.node.log().base_term());
            let parts = sim
                .machine
                .snapshot_parts(applied, term, sim.node.cluster());
            let kv_preview: String = if parts.store.is_empty() {
                "(empty)".to_string()
            } else {
                parts
                    .store
                    .iter()
                    .take(5)
                    .map(|(k, v)| {
                        format!(
                            "{}={}",
                            escape_html(&String::from_utf8_lossy(k)),
                            escape_html(&String::from_utf8_lossy(v))
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(", ")
            };

            let _ = write!(
                html,
                "<div class=\"node-card{part_cls}\">\
                   <div class=\"node-head\">\
                     <strong>n{}</strong>\
                     <span class=\"pill {role_cls}\">{role_text}</span>\
                     {part_badge}\
                   </div>\
                   <div class=\"node-meta\">\
                     T{} · commit={} · applied={} · log={}\
                   </div>\
                   <div class=\"node-kv\">KV: {kv_preview}</div>\
                   <div class=\"node-btns\">\
                     {crash_btn}\
                     <button type=\"button\" data-act=\"part\" data-node=\"{}\">{part_btn}</button>\
                     <button type=\"button\" data-act=\"get-node\" data-node=\"{}\">ReadKey</button>\
                   </div>\
                 </div>",
                id.0,
                sim.node.current_term().0,
                sim.node.commit_index().0,
                sim.node.last_applied().0,
                sim.node.log().last_index().0,
                id.0,
                id.0,
            );
        }
        let _ = BTreeSet::<NodeId>::new();
        html
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clean_mode_uses_fault_free_config_and_full_64bit_seed() {
        let res = run_sim_json("18446744073709551615", 3, 2_000, false, "none", "custom");
        assert!(res.contains("\"seed\":\"18446744073709551615\""));
        assert!(res.contains("\"passed\":true"));
        assert!(res.contains("\"chaos\":false"));
        // FaultConfig::none emits zero crash/frame_corrupted trace events.
        assert!(!res.contains("frame_corrupted n"));
        assert!(!res.contains("crash n"));

        let bad = run_sim_json("not_a_number", 3, 2_000, false, "none", "custom");
        assert!(bad.contains("\"error\""));
    }

    #[test]
    fn all_five_presets_produce_expected_verdicts() {
        let healthy = run_sim_json("912", 3, 8_000, true, "none", "healthy-chaos");
        assert!(healthy.contains("\"passed\":true"));
        assert!(healthy.contains("<svg "));

        let stale = run_sim_json("30", 3, 8_000, true, "stale-local-read", "bug-stale-read");
        assert!(stale.contains("\"passed\":false"));
        assert!(stale.contains("\"verdict\":\"not_linearizable\""));
        assert!(stale.contains("minimal_prefix="));

        let fig8 = run_sim_json("7", 5, 7_000, false, "figure8-commit", "bug-figure8");
        assert!(fig8.contains("\"passed\":false"));
        assert!(fig8.contains("leader_completeness"));

        let fsync = run_sim_json("35", 3, 8_000, true, "respond-before-fsync", "bug-fsync");
        assert!(fsync.contains("\"passed\":false"));

        let prevote = run_sim_json("51", 3, 7_000, false, "skip-prevote", "bug-skip-prevote");
        assert!(prevote.contains("Pre-Vote comparison:"));
    }

    #[test]
    fn interactive_cluster_elects_commits_and_catches_stale_partition_read() {
        let mut cluster = InteractiveCluster::new(3, "42", "none");
        cluster.step_ticks(1_200);
        cluster.propose_put("config", "v1");
        cluster.step_ticks(120);

        let leader_id = cluster
            .nodes
            .iter()
            .find(|(_, sim)| sim.alive && sim.node.role() == Role::Leader)
            .map(|(id, _)| *id)
            .expect("leader elected");

        // Isolate the current leader, let the majority elect a successor and
        // commit config=v2, then flip StaleLocalRead on and query the
        // partitioned former leader directly.
        cluster.toggle_partition(u32::try_from(leader_id.0).expect("fits u32"));
        cluster.step_ticks(1_200);
        cluster.propose_put("config", "v2");
        cluster.step_ticks(120);
        cluster.set_bug_profile("stale-local-read");
        cluster.propose_get(u32::try_from(leader_id.0).expect("fits u32"), "config");

        let json = cluster.state_json();
        assert!(
            json.contains("\"verdict\":\"NotLinearizable\""),
            "got: {json}"
        );
        assert!(json.contains("config=v2") || json.contains("config=v1"));
    }
}

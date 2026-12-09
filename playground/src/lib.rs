//! Browser WebAssembly bridge over the deterministic `simraft-sim` chaos
//! harness and Rust SVG swimlane renderer.
//!
//! All consensus transitions, fault injection, per-event safety oracles,
//! Wing and Gong linearizability checking, SHA-256 digests, and SVG chart
//! generation execute inside Rust here and in `simraft-sim`.

#![forbid(unsafe_code)]

use std::fmt::Write as _;

use simraft_sim::{FaultConfig, Harness, SimConfig, Verdict, render_trace_svg};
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

/// Run one seeded Raft simulation inside WebAssembly and return a JSON
/// summary containing the rendered SVG swimlane, metadata, and trace lines.
#[must_use]
#[wasm_bindgen]
pub fn run_chaos_sim(seed: u32, nodes: u32, ticks: u32, chaos: bool) -> String {
    let seed = u64::from(seed);
    let node_count = (nodes as usize).clamp(1, 9);
    let total_ticks = u64::from(ticks).clamp(200, 20_000);
    let chaos_ticks = total_ticks / 2;
    let heal_ticks = total_ticks - chaos_ticks;
    let faults = if chaos {
        FaultConfig::chaos(seed, node_count, chaos_ticks)
    } else {
        FaultConfig::default()
    };

    let config = SimConfig {
        seed,
        node_count,
        chaos_ticks,
        heal_ticks,
        faults,
        ..SimConfig::default()
    };
    let mut harness = Harness::new(config);
    let report = harness.run();
    let verdict = match &report.verdict {
        Verdict::Linearizable => "linearizable",
        Verdict::NotLinearizable { .. } => "not_linearizable",
        Verdict::Unknown => "unknown",
    };
    let ops_completed = report
        .history
        .records()
        .iter()
        .filter(|r| r.return_tick.is_some())
        .count();
    let svg = render_trace_svg(&report);
    let trace_text = report.trace.render();

    format!(
        "{{\"seed\":{},\"completed\":{},\"converged\":{},\"leader_converged\":{},\"ticks\":{},\"verdict\":\"{}\",\"digest\":\"{}\",\"passed\":{},\"max_commit_latency_ticks\":{},\"ops_total\":{},\"ops_completed\":{},\"svg\":\"{}\",\"trace\":\"{}\"}}",
        report.seed,
        report.completed,
        report.converged,
        report.leader_converged,
        report.ticks_run,
        verdict,
        escape_json(&report.state_digest),
        report.passed(),
        report.max_commit_latency_ticks,
        report.history.len(),
        ops_completed,
        escape_json(&svg),
        escape_json(&trace_text),
    )
}

//! Deterministic vector SVG swimlane and self-contained HTML trace
//! reports for `simraft-sim` runs.
//!
//! All rendering runs in pure Rust over `&RunReport` with zero hash-map
//! nondeterminism (`D-02`), so two runs of the same seed produce
//! byte-for-byte identical SVG and HTML artifacts.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use simraft_core::NodeId;

use crate::faults::DirectedCut;
use crate::harness::RunReport;
use crate::history::{Op, OpRecord, OpResult};
use crate::liz::Verdict;

const SVG_W: f64 = 920.0;
const X_LEFT: f64 = 112.0;
const X_RIGHT: f64 = 892.0;
const PLOT_W: f64 = X_RIGHT - X_LEFT;
const HEADER_H: f64 = 66.0;
const CLOCK_STRIP_H: f64 = 30.0;
const LANE_H: f64 = 48.0;
const KEY_LANE_H: f64 = 32.0;
const MAX_KEY_LANES: usize = 6;
const FOOTER_H: f64 = 48.0;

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

fn parse_node_id_token(token: &str) -> Option<NodeId> {
    let stripped = token.strip_prefix('n').unwrap_or(token);
    stripped.parse::<u64>().ok().map(NodeId)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SwimEventKind {
    HealingBegins,
    Crash(NodeId),
    Restart(NodeId),
    StepDown(NodeId),
    ClockJump,
    ClockSkew(NodeId),
    FrameCorrupt(NodeId),
    SnapshotCompact(NodeId),
    SnapshotCorrupt(NodeId),
}

#[derive(Debug, Clone, Copy)]
struct SwimEvent {
    tick: u64,
    kind: SwimEventKind,
}

fn parse_trace_events(report: &RunReport) -> (Option<u64>, Vec<SwimEvent>, BTreeSet<NodeId>) {
    let mut healing_tick: Option<u64> = None;
    let mut events = Vec::new();
    let mut nodes = BTreeSet::new();

    for (id, _) in &report.final_applied {
        nodes.insert(*id);
    }
    for (_, leader, _) in &report.leader_history {
        nodes.insert(*leader);
    }

    for line in report.trace.lines() {
        let Some(rest) = line.strip_prefix("tick=") else {
            continue;
        };
        let Some((tick_str, body)) = rest.split_once(' ') else {
            continue;
        };
        let Ok(tick) = tick_str.parse::<u64>() else {
            continue;
        };
        push_parsed_event(tick, body, &mut healing_tick, &mut events, &mut nodes);
    }

    if nodes.is_empty() {
        for raw_id in 1..=3 {
            nodes.insert(NodeId(raw_id));
        }
    }

    (healing_tick, events, nodes)
}

fn push_parsed_event(
    tick: u64,
    body: &str,
    healing_tick: &mut Option<u64>,
    events: &mut Vec<SwimEvent>,
    nodes: &mut BTreeSet<NodeId>,
) {
    if body == "healing begins" {
        healing_tick.get_or_insert(tick);
        events.push(SwimEvent {
            tick,
            kind: SwimEventKind::HealingBegins,
        });
    } else if let Some(tok) = body.strip_prefix("crash ") {
        if let Some(id) = parse_node_id_token(tok.trim()) {
            nodes.insert(id);
            events.push(SwimEvent {
                tick,
                kind: SwimEventKind::Crash(id),
            });
        }
    } else if let Some(tok) = body.strip_prefix("restart ") {
        if let Some(id) = parse_node_id_token(tok.trim()) {
            nodes.insert(id);
            events.push(SwimEvent {
                tick,
                kind: SwimEventKind::Restart(id),
            });
        }
    } else if let Some(after) = body.strip_prefix("step_down ") {
        if let Some(tok) = after.split_whitespace().next()
            && let Some(id) = parse_node_id_token(tok)
        {
            nodes.insert(id);
            events.push(SwimEvent {
                tick,
                kind: SwimEventKind::StepDown(id),
            });
        }
    } else if body.starts_with("clock_jump ") {
        events.push(SwimEvent {
            tick,
            kind: SwimEventKind::ClockJump,
        });
    } else if let Some(after) = body.strip_prefix("clock_skew ") {
        if let Some(tok) = after.split_whitespace().next()
            && let Some(id) = parse_node_id_token(tok)
        {
            nodes.insert(id);
            events.push(SwimEvent {
                tick,
                kind: SwimEventKind::ClockSkew(id),
            });
        }
    } else if let Some(after) = body.strip_prefix("snapshot_compact ") {
        if let Some(tok) = after.split_whitespace().next()
            && let Some(id) = parse_node_id_token(tok)
        {
            nodes.insert(id);
            events.push(SwimEvent {
                tick,
                kind: SwimEventKind::SnapshotCompact(id),
            });
        }
    } else if let Some(after) = body.strip_prefix("corrupt_snapshot ") {
        if let Some(tok) = after.split_whitespace().next()
            && let Some(id) = parse_node_id_token(tok)
        {
            nodes.insert(id);
            events.push(SwimEvent {
                tick,
                kind: SwimEventKind::SnapshotCorrupt(id),
            });
        }
    } else if let Some(arrow) = body.strip_prefix("frame_corrupted ")
        && let Some((from_tok, _)) = arrow.split_once("->")
        && let Some(id) = parse_node_id_token(from_tok.trim())
    {
        nodes.insert(id);
        events.push(SwimEvent {
            tick,
            kind: SwimEventKind::FrameCorrupt(id),
        });
    }
}

fn tick_to_x(tick: u64, max_tick: u64) -> f64 {
    if max_tick == 0 {
        return X_LEFT;
    }
    let clamped = tick.min(max_tick);
    #[expect(
        clippy::cast_precision_loss,
        reason = "simulation tick budgets fit cleanly within f64 mantissa precision for SVG coordinates"
    )]
    let ratio = (clamped as f64) / (max_tick as f64);
    ratio.mul_add(PLOT_W, X_LEFT)
}

fn verdict_meta(report: &RunReport) -> (&'static str, &'static str) {
    if let Some(violation) = &report.oracle_failure {
        let label = match violation.oracle {
            "election_safety" => "FAIL · Election Safety",
            "leader_append_only" => "FAIL · Append-Only",
            "log_matching" => "FAIL · Log Matching",
            "leader_completeness" => "FAIL · Leader Complete",
            "state_machine_safety" => "FAIL · State Machine",
            _ => "FAIL · Safety Oracle",
        };
        return (label, "#f87171");
    }
    match &report.verdict {
        Verdict::Linearizable if report.passed() => ("PASS · Linearizable", "#34d399"),
        Verdict::Linearizable => ("FAIL · Convergence", "#f59e0b"),
        Verdict::NotLinearizable { .. } => ("FAIL · Not Linearizable", "#f87171"),
        Verdict::Unknown => ("FAIL · Unknown", "#f87171"),
    }
}

fn write_svg_header_and_phases(
    svg: &mut String,
    report: &RunReport,
    healing_tick: Option<u64>,
    client_bottom: f64,
    svg_h: f64,
) {
    let max_tick = report.ticks_run.max(1);
    let (badge_text, badge_color) = verdict_meta(report);
    let digest_short = report
        .state_digest
        .get(..16)
        .unwrap_or(&report.state_digest);

    let _ = writeln!(
        svg,
        "<svg xmlns=\"http://www.w3.org/2000/svg\" viewBox=\"0 0 {SVG_W:.0} {svg_h:.0}\" role=\"img\" aria-label=\"Deterministic Raft chaos and linearizability swimlane for seed {}\">",
        report.seed
    );
    let _ = writeln!(
        svg,
        "<rect width=\"{SVG_W:.0}\" height=\"{svg_h:.0}\" rx=\"10\" fill=\"#0d1117\" stroke=\"#30363d\"/>"
    );
    let _ = writeln!(
        svg,
        "<text x=\"20\" y=\"25\" fill=\"#f0f6fc\" font-family=\"ui-monospace,SFMono-Regular,Menlo,monospace\" font-size=\"13\" font-weight=\"700\">seed={} · ticks={} · max_term=T{} · digest={}...</text>",
        report.seed, report.ticks_run, report.max_term.0, digest_short
    );
    let _ = writeln!(
        svg,
        "<text x=\"20\" y=\"45\" fill=\"#8b949e\" font-family=\"ui-sans-serif,system-ui,sans-serif\" font-size=\"11\">converged={} · leader_converged={} · max_commit_latency={}t · step_downs={} · ops={}</text>",
        report.converged,
        report.leader_converged,
        report.max_commit_latency_ticks,
        report.step_downs,
        report.history.len()
    );
    let _ = writeln!(
        svg,
        "<rect x=\"708\" y=\"14\" width=\"184\" height=\"26\" rx=\"6\" fill=\"#161b22\" stroke=\"{badge_color}\"/>"
    );
    let _ = writeln!(
        svg,
        "<text x=\"800\" y=\"31\" text-anchor=\"middle\" fill=\"{badge_color}\" font-family=\"ui-monospace,SFMono-Regular,Menlo,monospace\" font-size=\"11\" font-weight=\"700\">{badge_text}</text>"
    );

    if let Some(heal_t) = healing_tick {
        let hx = tick_to_x(heal_t, max_tick);
        let chaos_w = (hx - X_LEFT).max(0.0);
        let heal_w = (X_RIGHT - hx).max(0.0);
        let body_h = client_bottom - HEADER_H;
        let _ = writeln!(
            svg,
            "<rect x=\"{X_LEFT:.1}\" y=\"{HEADER_H:.1}\" width=\"{chaos_w:.1}\" height=\"{body_h:.1}\" fill=\"#f87171\" fill-opacity=\"0.05\"/>"
        );
        let _ = writeln!(
            svg,
            "<rect x=\"{hx:.1}\" y=\"{HEADER_H:.1}\" width=\"{heal_w:.1}\" height=\"{body_h:.1}\" fill=\"#34d399\" fill-opacity=\"0.04\"/>"
        );
        let _ = writeln!(
            svg,
            "<line x1=\"{hx:.1}\" y1=\"{HEADER_H:.1}\" x2=\"{hx:.1}\" y2=\"{client_bottom:.1}\" stroke=\"#34d399\" stroke-width=\"1.2\" stroke-dasharray=\"4 3\"/>"
        );
        let _ = writeln!(
            svg,
            "<text x=\"{:.1}\" y=\"{:.1}\" fill=\"#34d399\" font-family=\"ui-monospace,SFMono-Regular,Menlo,monospace\" font-size=\"10\">heal @{heal_t}</text>",
            (hx + 4.0).min(X_RIGHT - 76.0),
            HEADER_H + 12.0
        );
    }

    let lanes_top = HEADER_H + CLOCK_STRIP_H;
    for step in 0..=4 {
        let tick_val = (max_tick * step) / 4;
        let gx = tick_to_x(tick_val, max_tick);
        let _ = writeln!(
            svg,
            "<line x1=\"{gx:.1}\" y1=\"{lanes_top:.1}\" x2=\"{gx:.1}\" y2=\"{client_bottom:.1}\" stroke=\"#21262d\" stroke-width=\"1\"/>"
        );
        let _ = writeln!(
            svg,
            "<text x=\"{gx:.1}\" y=\"{:.1}\" text-anchor=\"middle\" fill=\"#6e7681\" font-family=\"ui-monospace,SFMono-Regular,Menlo,monospace\" font-size=\"9\">{tick_val}</text>",
            client_bottom + 14.0
        );
    }
}

fn write_clock_and_node_lanes(
    svg: &mut String,
    report: &RunReport,
    events: &[SwimEvent],
    node_list: &[NodeId],
) {
    let max_tick = report.ticks_run.max(1);
    let lanes_top = HEADER_H + CLOCK_STRIP_H;

    let _ = writeln!(
        svg,
        "<text x=\"20\" y=\"{:.1}\" fill=\"#8b949e\" font-family=\"ui-monospace,SFMono-Regular,Menlo,monospace\" font-size=\"11\">clock</text>",
        HEADER_H + 19.0
    );
    let _ = writeln!(
        svg,
        "<line x1=\"{X_LEFT:.1}\" y1=\"{:.1}\" x2=\"{X_RIGHT:.1}\" y2=\"{:.1}\" stroke=\"#30363d\"/>",
        HEADER_H + 15.0,
        HEADER_H + 15.0
    );
    for ev in events {
        if matches!(ev.kind, SwimEventKind::ClockJump) {
            let ex = tick_to_x(ev.tick, max_tick);
            let _ = writeln!(
                svg,
                "<circle cx=\"{ex:.1}\" cy=\"{:.1}\" r=\"3.5\" fill=\"#a78bfa\"/>",
                HEADER_H + 15.0
            );
        }
    }

    for (idx, node_id) in node_list.iter().enumerate() {
        #[expect(
            clippy::cast_precision_loss,
            reason = "lane index fits exact integer representation in f64"
        )]
        let y0 = (idx as f64).mul_add(LANE_H, lanes_top);
        let cy = LANE_H.mul_add(0.5, y0);
        write_single_node_lane(svg, report, events, *node_id, cy, max_tick);
    }
}

fn write_partition_spans(
    svg: &mut String,
    partitions: &[DirectedCut],
    node_id: NodeId,
    cy: f64,
    max_tick: u64,
) {
    let mut spans: BTreeMap<(u64, u64), Vec<String>> = BTreeMap::new();
    for cut in partitions {
        if cut.from == node_id || cut.to == node_id {
            spans
                .entry((cut.start, cut.end))
                .or_default()
                .push(format!("n{}->n{}", cut.from.0, cut.to.0));
        }
    }
    for ((start, end), cuts) in spans {
        let sx = tick_to_x(start, max_tick);
        let ex = tick_to_x(end.min(max_tick), max_tick);
        let w = (ex - sx).max(2.0);
        let title = escape_html(&cuts.join(", "));
        let _ = writeln!(
            svg,
            "<rect x=\"{sx:.1}\" y=\"{:.1}\" width=\"{w:.1}\" height=\"30\" rx=\"3\" fill=\"#f59e0b\" fill-opacity=\"0.12\" stroke=\"#f59e0b\" stroke-opacity=\"0.4\" stroke-dasharray=\"3 2\"><title>partition {title} [{start}..{end})</title></rect>",
            cy - 15.0
        );
    }
}

fn write_leader_tenures(
    svg: &mut String,
    report: &RunReport,
    events: &[SwimEvent],
    node_id: NodeId,
    cy: f64,
    max_tick: u64,
) {
    for (l_idx, (start_t, leader, term)) in report.leader_history.iter().enumerate() {
        if *leader != node_id {
            continue;
        }
        let next_leader_t = report
            .leader_history
            .get(l_idx + 1)
            .map_or(max_tick, |(next_t, _, _)| *next_t);
        let stop_event_t = events
            .iter()
            .filter(|ev| {
                ev.tick >= *start_t
                    && matches!(
                        ev.kind,
                        SwimEventKind::Crash(id) | SwimEventKind::StepDown(id) if id == node_id
                    )
            })
            .map(|ev| ev.tick)
            .min()
            .unwrap_or(max_tick);
        let end_t = next_leader_t.min(stop_event_t).max(*start_t);
        let lx = tick_to_x(*start_t, max_tick);
        let rx = tick_to_x(end_t, max_tick);
        let w = (rx - lx).max(3.0);
        let _ = writeln!(
            svg,
            "<rect x=\"{lx:.1}\" y=\"{:.1}\" width=\"{w:.1}\" height=\"16\" rx=\"3\" fill=\"#38bdf8\" fill-opacity=\"0.24\" stroke=\"#38bdf8\" stroke-width=\"1\"><title>Leader n{} T{} [{start_t}..{end_t}]</title></rect>",
            cy - 8.0,
            node_id.0,
            term.0
        );
        if w > 28.0 {
            let _ = writeln!(
                svg,
                "<text x=\"{:.1}\" y=\"{:.1}\" fill=\"#7dd3fc\" font-family=\"ui-monospace,SFMono-Regular,Menlo,monospace\" font-size=\"9\">T{}</text>",
                lx + 2.0,
                cy - 10.5,
                term.0
            );
        }
    }
}

fn write_node_events(
    svg: &mut String,
    events: &[SwimEvent],
    node_id: NodeId,
    cy: f64,
    max_tick: u64,
) {
    for ev in events {
        let ex = tick_to_x(ev.tick, max_tick);
        match ev.kind {
            SwimEventKind::Crash(id) if id == node_id => {
                let _ = writeln!(
                    svg,
                    "<circle cx=\"{ex:.1}\" cy=\"{cy:.1}\" r=\"4.5\" fill=\"#f87171\"><title>crash n{} @{}</title></circle>",
                    id.0, ev.tick
                );
            }
            SwimEventKind::Restart(id) if id == node_id => {
                let _ = writeln!(
                    svg,
                    "<circle cx=\"{ex:.1}\" cy=\"{cy:.1}\" r=\"4.0\" fill=\"#34d399\"><title>restart n{} @{}</title></circle>",
                    id.0, ev.tick
                );
            }
            SwimEventKind::StepDown(id) if id == node_id => {
                let _ = writeln!(
                    svg,
                    "<rect x=\"{:.1}\" y=\"{:.1}\" width=\"6\" height=\"6\" fill=\"#fbbf24\"><title>step_down n{} @{}</title></rect>",
                    ex - 3.0,
                    cy - 3.0,
                    id.0,
                    ev.tick
                );
            }
            SwimEventKind::FrameCorrupt(id) if id == node_id => {
                let _ = writeln!(
                    svg,
                    "<polygon points=\"{ex:.1},{:.1} {:.1},{cy:.1} {ex:.1},{:.1} {:.1},{cy:.1}\" fill=\"#fb923c\"><title>frame_corrupted n{} @{}</title></polygon>",
                    cy - 4.0,
                    ex + 4.0,
                    cy + 4.0,
                    ex - 4.0,
                    id.0,
                    ev.tick
                );
            }
            SwimEventKind::SnapshotCompact(id) if id == node_id => {
                let _ = writeln!(
                    svg,
                    "<rect x=\"{:.1}\" y=\"{:.1}\" width=\"5\" height=\"5\" rx=\"1\" fill=\"#c084fc\"><title>snapshot n{} @{}</title></rect>",
                    ex - 2.5,
                    cy - 13.0,
                    id.0,
                    ev.tick
                );
            }
            SwimEventKind::ClockSkew(id) if id == node_id => {
                let _ = writeln!(
                    svg,
                    "<circle cx=\"{ex:.1}\" cy=\"{:.1}\" r=\"3.0\" fill=\"#a78bfa\"><title>clock_skew n{} @{}</title></circle>",
                    cy + 11.0,
                    id.0,
                    ev.tick
                );
            }
            SwimEventKind::SnapshotCorrupt(id) if id == node_id => {
                let _ = writeln!(
                    svg,
                    "<rect x=\"{:.1}\" y=\"{:.1}\" width=\"6\" height=\"6\" fill=\"none\" stroke=\"#f87171\" stroke-width=\"1.4\"><title>corrupt_snapshot n{} @{}</title></rect>",
                    ex - 3.0,
                    cy - 14.0,
                    id.0,
                    ev.tick
                );
            }
            _ => {}
        }
    }
}

fn write_single_node_lane(
    svg: &mut String,
    report: &RunReport,
    events: &[SwimEvent],
    node_id: NodeId,
    cy: f64,
    max_tick: u64,
) {
    let _ = writeln!(
        svg,
        "<line x1=\"{X_LEFT:.1}\" y1=\"{cy:.1}\" x2=\"{X_RIGHT:.1}\" y2=\"{cy:.1}\" stroke=\"#21262d\" stroke-width=\"1.5\"/>"
    );
    let _ = writeln!(
        svg,
        "<text x=\"20\" y=\"{:.1}\" fill=\"#c9d1d9\" font-family=\"ui-monospace,SFMono-Regular,Menlo,monospace\" font-size=\"12\" font-weight=\"600\">n{}</text>",
        cy + 4.0,
        node_id.0
    );
    write_partition_spans(svg, &report.partitions, node_id, cy, max_tick);
    write_leader_tenures(svg, report, events, node_id, cy, max_tick);
    write_node_events(svg, events, node_id, cy, max_tick);
}

fn ordered_key_groups(report: &RunReport) -> Vec<(Vec<u8>, Vec<&OpRecord>)> {
    let mut by_key: BTreeMap<Vec<u8>, Vec<&OpRecord>> = BTreeMap::new();
    for rec in report.history.records() {
        by_key.entry(rec.op.key().to_vec()).or_default().push(rec);
    }
    let bad_key = match &report.verdict {
        Verdict::NotLinearizable { key, .. } => Some(key.as_slice()),
        _ => None,
    };
    let mut out = Vec::new();
    if let Some(bk) = bad_key
        && let Some(recs) = by_key.remove(bk)
    {
        out.push((bk.to_vec(), recs));
    }
    for (k, recs) in by_key {
        if out.len() >= MAX_KEY_LANES {
            break;
        }
        out.push((k, recs));
    }
    out
}

fn op_label(rec: &OpRecord) -> String {
    let key = String::from_utf8_lossy(rec.op.key());
    let ret = rec
        .return_tick
        .map_or_else(|| "pending".to_string(), |t| t.to_string());
    let res = match &rec.result {
        Some(OpResult::Ack) => "ok".to_string(),
        Some(OpResult::Value(Some(v))) => format!("={}", String::from_utf8_lossy(v)),
        Some(OpResult::Value(None)) => "=None".to_string(),
        Some(OpResult::Error(e)) => format!("err:{e}"),
        None => "pending".to_string(),
    };
    let kind = match &rec.op {
        Op::Put { value, .. } => format!("Put({key}={})", String::from_utf8_lossy(value)),
        Op::Get { .. } => format!("Get({key})"),
        Op::Delete { .. } => format!("Del({key})"),
    };
    format!("{kind} -> {res} [{}-{}]", rec.invoke_tick, ret)
}

fn write_single_key_lane(
    svg: &mut String,
    key: &[u8],
    records: &[&OpRecord],
    lane_top: f64,
    max_tick: u64,
    is_offending: bool,
    witness_ids: &BTreeSet<usize>,
) {
    if is_offending {
        let _ = writeln!(
            svg,
            "<rect x=\"{X_LEFT:.1}\" y=\"{lane_top:.1}\" width=\"{PLOT_W:.1}\" height=\"{KEY_LANE_H:.1}\" fill=\"#f87171\" fill-opacity=\"0.09\" stroke=\"#f87171\" stroke-opacity=\"0.35\"/>"
        );
    } else {
        let _ = writeln!(
            svg,
            "<line x1=\"{X_LEFT:.1}\" y1=\"{:.1}\" x2=\"{X_RIGHT:.1}\" y2=\"{:.1}\" stroke=\"#1b2028\"/>",
            lane_top + KEY_LANE_H,
            lane_top + KEY_LANE_H
        );
    }
    let key_text = escape_html(&String::from_utf8_lossy(key));
    let label_color = if is_offending { "#f87171" } else { "#8b949e" };
    let _ = writeln!(
        svg,
        "<text x=\"20\" y=\"{:.1}\" fill=\"{label_color}\" font-family=\"ui-monospace,SFMono-Regular,Menlo,monospace\" font-size=\"10\" font-weight=\"600\">key:{key_text}{}</text>",
        lane_top + 19.0,
        if is_offending { " !" } else { "" }
    );

    let mut track_ends: Vec<u64> = Vec::new();
    for rec in records {
        let end_tick = rec.return_tick.unwrap_or(max_tick);
        let mut chosen = None;
        for (idx, last_end) in track_ends.iter_mut().enumerate() {
            if *last_end < rec.invoke_tick {
                *last_end = end_tick;
                chosen = Some(idx);
                break;
            }
        }
        let track = match chosen {
            Some(idx) => idx,
            None if track_ends.len() < 4 => {
                track_ends.push(end_tick);
                track_ends.len() - 1
            }
            None => rec.id % 4,
        };
        #[expect(
            clippy::cast_precision_loss,
            reason = "sub-track index 0..4 fits exact f64 representation"
        )]
        let sy = (track as f64).mul_add(6.0, lane_top + 6.0);
        let sx = tick_to_x(rec.invoke_tick, max_tick);
        let title = escape_html(&op_label(rec));
        let in_witness = is_offending && witness_ids.contains(&rec.id);
        let base_color = if in_witness {
            "#f87171"
        } else if matches!(rec.result, Some(OpResult::Error(_))) {
            "#fbbf24"
        } else {
            match rec.op {
                Op::Put { .. } => "#38bdf8",
                Op::Get { .. } => "#34d399",
                Op::Delete { .. } => "#f472b6",
            }
        };
        if let Some(ret) = rec.return_tick {
            let ex = tick_to_x(ret, max_tick);
            let w = (ex - sx).max(3.0);
            let h = if in_witness { 4.2 } else { 3.2 };
            let _ = writeln!(
                svg,
                "<rect x=\"{sx:.1}\" y=\"{sy:.1}\" width=\"{w:.1}\" height=\"{h:.1}\" rx=\"1.5\" fill=\"{base_color}\"><title>{title}</title></rect>"
            );
        } else {
            let _ = writeln!(
                svg,
                "<circle cx=\"{sx:.1}\" cy=\"{:.1}\" r=\"2.0\" fill=\"#6e7681\"><title>{title}</title></circle>",
                sy + 1.5
            );
        }
    }
}

fn write_client_lanes_and_footer(
    svg: &mut String,
    report: &RunReport,
    groups: &[(Vec<u8>, Vec<&OpRecord>)],
    client_top: f64,
    svg_h: f64,
) {
    let max_tick = report.ticks_run.max(1);
    let (bad_key, witness_ids): (Option<&[u8]>, BTreeSet<usize>) = match &report.verdict {
        Verdict::NotLinearizable { key, witness, .. } => {
            (Some(key.as_slice()), witness.iter().map(|w| w.id).collect())
        }
        _ => (None, BTreeSet::new()),
    };

    if groups.is_empty() {
        let _ = writeln!(
            svg,
            "<text x=\"20\" y=\"{:.1}\" fill=\"#6e7681\" font-family=\"ui-monospace,SFMono-Regular,Menlo,monospace\" font-size=\"10\">clients: none</text>",
            client_top + 20.0
        );
    } else {
        for (idx, (key, recs)) in groups.iter().enumerate() {
            #[expect(
                clippy::cast_precision_loss,
                reason = "key lane index <= 6 fits exact f64 representation"
            )]
            let lane_top = (idx as f64).mul_add(KEY_LANE_H, client_top);
            let is_bad = bad_key.is_some_and(|bk| bk == key.as_slice());
            write_single_key_lane(svg, key, recs, lane_top, max_tick, is_bad, &witness_ids);
        }
    }
    let _ = writeln!(
        svg,
        "<text x=\"20\" y=\"{:.1}\" fill=\"#8b949e\" font-family=\"ui-sans-serif,system-ui,sans-serif\" font-size=\"10\">Legend: cyan bar = leader tenure · amber band = partition cut · violet sq = snapshot · red dot = crash · green dot = restart · Porcupine tracks: Put/Get/Del, red = failing witness</text>",
        svg_h - 10.0
    );
    svg.push_str("</svg>\n");
}

/// Render a deterministic obsidian-themed SVG swimlane for one simulation run.
#[must_use]
pub fn render_trace_svg(report: &RunReport) -> String {
    let (healing_tick, events, nodes) = parse_trace_events(report);
    let node_list: Vec<NodeId> = nodes.into_iter().collect();
    let key_groups = ordered_key_groups(report);
    let key_lanes = key_groups.len().max(1);

    let lanes_top = HEADER_H + CLOCK_STRIP_H;
    #[expect(
        clippy::cast_precision_loss,
        reason = "small lane counts fit exact integer representation in f64"
    )]
    let client_top = (node_list.len() as f64).mul_add(LANE_H, lanes_top);
    #[expect(
        clippy::cast_precision_loss,
        reason = "key lane count <= 6 fits exact f64 representation"
    )]
    let client_bottom = (key_lanes as f64).mul_add(KEY_LANE_H, client_top);
    let svg_h = client_bottom + FOOTER_H;

    let mut svg = String::with_capacity(6144);
    write_svg_header_and_phases(&mut svg, report, healing_tick, client_bottom, svg_h);
    write_clock_and_node_lanes(&mut svg, report, &events, &node_list);
    write_client_lanes_and_footer(&mut svg, report, &key_groups, client_top, svg_h);
    svg
}

fn render_alert_html(report: &RunReport) -> String {
    let mut alert_html = String::new();
    if let Some(violation) = &report.oracle_failure {
        let _ = write!(
            alert_html,
            "<div class=\"card\" style=\"border-color:#f87171;background:rgba(248,113,113,0.08);\"><div class=\"k\" style=\"color:#f87171;\">Safety Oracle Violation ({})</div><div class=\"v\">{}</div></div>",
            escape_html(violation.oracle),
            escape_html(&violation.detail)
        );
    } else if let Verdict::NotLinearizable {
        key,
        prefix_len,
        witness,
    } = &report.verdict
    {
        let key_str = escape_html(&String::from_utf8_lossy(key));
        let ops_preview: String = witness
            .iter()
            .rev()
            .take(6)
            .rev()
            .map(op_label)
            .collect::<Vec<_>>()
            .join(" | ");
        let _ = write!(
            alert_html,
            "<div class=\"card\" style=\"border-color:#f87171;background:rgba(248,113,113,0.08);\"><div class=\"k\" style=\"color:#f87171;\">Linearizability Counterexample (key={key_str}, minimal_prefix={prefix_len}, ops={})</div><div class=\"v\">{}</div></div>",
            witness.len(),
            escape_html(&ops_preview)
        );
    }
    alert_html
}

/// Render a standalone single-file HTML trace report for one `simraft-sim` run.
#[must_use]
pub fn render_trace_html(report: &RunReport) -> String {
    let svg = render_trace_svg(report);
    let (verdict_label, verdict_color) = verdict_meta(report);
    let total_ops = report.history.len();
    let completed_ops = report
        .history
        .records()
        .iter()
        .filter(|r| r.return_tick.is_some())
        .count();
    let ok_ops = report
        .history
        .records()
        .iter()
        .filter(|r| matches!(r.result, Some(OpResult::Ack | OpResult::Value(_))))
        .count();

    let mut leaders_rows = String::new();
    for (tick, leader, term) in &report.leader_history {
        let _ = writeln!(
            leaders_rows,
            "<tr><td>{tick}</td><td>n{}</td><td>{}</td></tr>",
            leader.0, term.0
        );
    }
    if leaders_rows.is_empty() {
        leaders_rows.push_str("<tr><td colspan=\"3\">none recorded</td></tr>\n");
    }

    let mut applied_rows = String::new();
    for (id, idx) in &report.final_applied {
        let _ = writeln!(
            applied_rows,
            "<tr><td>n{}</td><td>{}</td></tr>",
            id.0, idx.0
        );
    }

    let trace_escaped = escape_html(&report.trace.render());
    let digest_escaped = escape_html(&report.state_digest);
    let alert_html = render_alert_html(report);

    format!(
        "<!DOCTYPE html>
<html lang=\"en\">
<head>
<meta charset=\"utf-8\">
<meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">
<title>simraft-sim trace · seed {seed}</title>
<style>
  :root {{ color-scheme: dark; --bg: #0d1117; --card: #161b22; --border: #30363d; --fg: #e6edf3; --muted: #8b949e; }}
  * {{ box-sizing: border-box; }}
  body {{ margin: 0; padding: 24px; background: var(--bg); color: var(--fg); font-family: ui-sans-serif, system-ui, -apple-system, sans-serif; line-height: 1.5; }}
  .wrap {{ max-width: 1020px; margin: 0 auto; display: flex; flex-direction: column; gap: 18px; }}
  h1, h2 {{ margin: 0; font-weight: 600; }}
  h1 {{ font-size: 20px; }}
  h2 {{ font-size: 13px; text-transform: uppercase; color: var(--muted); letter-spacing: 0.06em; }}
  .grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(175px, 1fr)); gap: 12px; }}
  .card {{ background: var(--card); border: 1px solid var(--border); border-radius: 8px; padding: 12px 14px; }}
  .k {{ font-size: 11px; color: var(--muted); text-transform: uppercase; letter-spacing: 0.05em; }}
  .v {{ margin-top: 4px; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 14px; word-break: break-all; }}
  .badge {{ color: {verdict_color}; font-weight: 700; }}
  .cols {{ display: grid; grid-template-columns: 1fr 1fr; gap: 14px; }}
  @media (max-width: 720px) {{ .cols {{ grid-template-columns: 1fr; }} }}
  table {{ width: 100%; border-collapse: collapse; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 12px; }}
  th, td {{ text-align: left; padding: 6px 8px; border-bottom: 1px solid var(--border); }}
  th {{ color: var(--muted); font-weight: 600; }}
  pre {{ margin: 0; padding: 14px; background: #010409; border: 1px solid var(--border); border-radius: 8px; overflow-x: auto; font-size: 12px; max-height: 420px; }}
  .svg-box svg {{ width: 100%; height: auto; display: block; }}
</style>
</head>
<body>
<div class=\"wrap\">
  <div>
    <h1>simraft-sim Deterministic Trace Report &middot; seed={seed}</h1>
    <div class=\"v\" style=\"color: var(--muted); font-size: 12px;\">state_digest: {digest_escaped}</div>
  </div>
  <div class=\"grid\">
    <div class=\"card\"><div class=\"k\">Verdict</div><div class=\"v badge\">{verdict_label}</div></div>
    <div class=\"card\"><div class=\"k\">Convergence</div><div class=\"v\">log={converged} leader={leader_converged}</div></div>
    <div class=\"card\"><div class=\"k\">Virtual Ticks</div><div class=\"v\">{ticks} (max commit {max_lat}t)</div></div>
    <div class=\"card\"><div class=\"k\">Client History</div><div class=\"v\">{completed_ops}/{total_ops} done ({ok_ops} ok)</div></div>
  </div>
  {alert_html}
  <div class=\"card svg-box\">{svg}</div>
  <div class=\"cols\">
    <div class=\"card\"><h2>Leadership Tenures</h2><table><thead><tr><th>Tick</th><th>Leader</th><th>Term</th></tr></thead><tbody>{leaders_rows}</tbody></table></div>
    <div class=\"card\"><h2>Final Applied Index</h2><table><thead><tr><th>Node</th><th>Applied</th></tr></thead><tbody>{applied_rows}</tbody></table></div>
  </div>
  <div class=\"card\"><h2>Deterministic Event Trace</h2><pre>{trace_escaped}</pre></div>
</div>
</body>
</html>
",
        seed = report.seed,
        converged = report.converged,
        leader_converged = report.leader_converged,
        ticks = report.ticks_run,
        max_lat = report.max_commit_latency_ticks,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{FaultConfig, Harness, SimConfig};

    #[test]
    fn seed_912_renders_deterministic_svg_and_html() {
        let mut cfg = SimConfig {
            seed: 912,
            ..SimConfig::default()
        };
        cfg.faults = FaultConfig::chaos(cfg.seed, cfg.node_count, cfg.chaos_ticks);
        let first = Harness::new(cfg.clone()).run();
        let second = Harness::new(cfg).run();
        let html1 = render_trace_html(&first);
        let html2 = render_trace_html(&second);
        assert_eq!(html1, html2, "trace HTML must be byte-identical per seed");
        assert!(html1.contains("<svg "));
        assert!(html1.contains(&first.state_digest));
        assert!(html1.contains("seed=912"));
    }
}

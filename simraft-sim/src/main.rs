//! The simraft-sim command line (docs/ARCHITECTURE.md section
//! 3.3): run one seed or a batch of consecutive seeds, print each
//! run's seed on its first output line (invariant D-03), and exit
//! nonzero when any run fails, so the CI seed sweep fails with it.

#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;
use simraft_sim::{FaultConfig, Harness, Shell, SimConfig, completions_script, render_trace_html};

/// Deterministic simulation runs for simraft-kv.
#[derive(Debug, Parser)]
#[command(name = "simraft-sim", version, about)]
struct Args {
    /// The first seed to run (defaults to `SIM_SEED` when set, else `0`).
    #[arg(long)]
    seed: Option<u64>,
    /// How many consecutive seeds to run.
    #[arg(long, default_value_t = 1)]
    seeds: u64,
    /// Emit one JSON object per run instead of text lines.
    #[arg(long)]
    json: bool,
    /// Print each run's full trace after its summary line.
    #[arg(long)]
    trace: bool,
    /// Write a standalone SVG/HTML trace report to PATH.
    #[arg(long, value_name = "PATH")]
    trace_html: Option<PathBuf>,
    /// Enable the seeded multi-fault chaos profile (intermittent
    /// asymmetric partitions, crashes, clock jumps, and frame
    /// bit-flip corruption).
    #[arg(long)]
    chaos: bool,
    /// The cluster size for every run.
    #[arg(long, default_value_t = 3)]
    nodes: usize,
    /// The total tick budget per run, split evenly between the
    /// chaos and healing phases.
    #[arg(long, default_value_t = 8_000)]
    ticks: u64,
    /// Print static shell completions for `bash`, `zsh`, `fish`, or `powershell` and exit.
    #[arg(long, value_enum, value_name = "SHELL")]
    completions: Option<Shell>,
}

fn main() -> ExitCode {
    let args = Args::parse();
    if let Some(shell) = args.completions {
        print!("{}", completions_script(shell));
        return ExitCode::SUCCESS;
    }
    let base_seed = args.seed.unwrap_or_else(|| {
        std::env::var("SIM_SEED")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0)
    });
    let mut all_passed = true;
    for offset in 0..args.seeds {
        let seed = base_seed.wrapping_add(offset);
        let chaos_ticks = args.ticks / 2;
        let heal_ticks = args.ticks - chaos_ticks;
        let faults = if args.chaos {
            FaultConfig::chaos(seed, args.nodes, chaos_ticks)
        } else {
            FaultConfig::default()
        };
        let config = SimConfig {
            seed,
            node_count: args.nodes,
            chaos_ticks,
            heal_ticks,
            faults,
            ..SimConfig::default()
        };
        let mut harness = Harness::new(config);
        let report = harness.run();
        if args.json {
            let verdict = match &report.verdict {
                simraft_sim::Verdict::Linearizable => "linearizable",
                simraft_sim::Verdict::NotLinearizable { .. } => "not_linearizable",
                simraft_sim::Verdict::Unknown => "unknown",
            };
            println!(
                "{{\"seed\":{},\"completed\":{},\"converged\":{},\"leader_converged\":{},\"ticks\":{},\"verdict\":\"{}\",\"digest\":\"{}\",\"passed\":{}}}",
                report.seed,
                report.completed,
                report.converged,
                report.leader_converged,
                report.ticks_run,
                verdict,
                report.state_digest,
                report.passed()
            );
        } else {
            println!(
                "seed={} completed={} converged={} leader_converged={} ticks={} verdict={:?} digest={} passed={}",
                report.seed,
                report.completed,
                report.converged,
                report.leader_converged,
                report.ticks_run,
                report.verdict,
                report.state_digest,
                report.passed()
            );
        }
        if args.trace {
            print!("{}", report.trace.render());
        }
        if let Some(ref base_path) = args.trace_html {
            let out_path = if args.seeds == 1 {
                base_path.clone()
            } else {
                let stem = base_path
                    .file_stem()
                    .and_then(|s| s.to_str())
                    .unwrap_or("trace");
                let ext = base_path
                    .extension()
                    .and_then(|s| s.to_str())
                    .unwrap_or("html");
                base_path.with_file_name(format!("{stem}-seed-{}.{}", report.seed, ext))
            };
            let html = render_trace_html(&report);
            if let Err(err) = std::fs::write(&out_path, html) {
                eprintln!(
                    "simraft-sim: failed to write trace HTML to {}: {err}",
                    out_path.display()
                );
                return ExitCode::from(2);
            }
        }
        all_passed = all_passed && report.passed();
    }
    if all_passed {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

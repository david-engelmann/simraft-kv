//! The simraft-sim command line (docs/ARCHITECTURE.md section
//! 3.3): run one seed or a batch of consecutive seeds, print each
//! run's seed on its first output line (invariant D-03), and exit
//! nonzero when any run fails, so the CI seed sweep fails with it.

#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, ValueEnum};
use simraft_core::{BugProfile, Config};
use simraft_sim::{
    FaultConfig, Harness, Shell, SimConfig, completions_script, render_trace_html,
    shrink_failure_from_report,
};

/// Opt-in planted bug profile for proving simulator fault detection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ValueEnum)]
#[value(rename_all = "kebab-case")]
enum InjectBugArg {
    /// Normal Raft execution (no planted bug).
    #[default]
    None,
    /// Commit prior-term entries directly without current-term confirmation (Figure 8).
    Figure8Commit,
    /// Serve `ReadIndex` immediately from local state without a heartbeat quorum round.
    StaleLocalRead,
    /// Emit network sends and advance durability before disk fsync completes.
    RespondBeforeFsync,
    /// Increment term and campaign immediately on election timeout without Pre-Vote.
    SkipPreVote,
}

impl From<InjectBugArg> for BugProfile {
    fn from(arg: InjectBugArg) -> Self {
        match arg {
            InjectBugArg::None => Self::None,
            InjectBugArg::Figure8Commit => Self::Figure8Commit,
            InjectBugArg::StaleLocalRead => Self::StaleLocalRead,
            InjectBugArg::RespondBeforeFsync => Self::RespondBeforeFsync,
            InjectBugArg::SkipPreVote => Self::SkipPreVote,
        }
    }
}

/// Deterministic simulation runs for simraft-kv.
#[derive(Debug, Parser)]
#[command(name = "simraft-sim", version, about)]
#[allow(
    clippy::struct_excessive_bools,
    reason = "independent CLI flags parsed by clap"
)]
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
    /// Inject a specific known Raft bug profile to verify detector catches.
    #[arg(long, value_enum, default_value_t = InjectBugArg::None, value_name = "BUG")]
    inject_bug: InjectBugArg,
    /// The cluster size for every run.
    #[arg(long, default_value_t = 3)]
    nodes: usize,
    /// The total tick budget per run, split evenly between the
    /// chaos and healing phases.
    #[arg(long, default_value_t = 8_000)]
    ticks: u64,
    /// Deterministically shrink any failing run's tick horizon, active fault knobs, and partitions.
    #[arg(long)]
    shrink: bool,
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
    let bug_profile = BugProfile::from(args.inject_bug);
    let mut all_passed = true;
    for offset in 0..args.seeds {
        let seed = base_seed.wrapping_add(offset);
        match run_single_seed(&args, seed, bug_profile) {
            Ok(passed) => all_passed = all_passed && passed,
            Err(code) => return code,
        }
    }
    if all_passed {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// Run a single simulation seed and emit summary, trace, and optional HTML report.
#[allow(
    clippy::too_many_lines,
    reason = "formats summary, trace, HTML report, and optional shrunk witness"
)]
fn run_single_seed(args: &Args, seed: u64, bug_profile: BugProfile) -> Result<bool, ExitCode> {
    let chaos_ticks = args.ticks / 2;
    let heal_ticks = args.ticks - chaos_ticks;
    let faults = if args.chaos {
        FaultConfig::chaos(seed, args.nodes, chaos_ticks)
    } else {
        FaultConfig::default()
    };
    let core = Config {
        max_entries_per_append: if bug_profile == BugProfile::Figure8Commit {
            1
        } else {
            Config::default().max_entries_per_append
        },
        bug_profile,
        ..Config::default()
    };
    let config = SimConfig {
        seed,
        node_count: args.nodes,
        core,
        chaos_ticks,
        heal_ticks,
        faults,
        ..SimConfig::default()
    };
    let mut harness = Harness::new(config.clone());
    let report = harness.run();
    let passed = report.passed();
    let verdict = match &report.verdict {
        simraft_sim::Verdict::Linearizable => "linearizable",
        simraft_sim::Verdict::NotLinearizable { .. } => "not_linearizable",
        simraft_sim::Verdict::Unknown => "unknown",
    };
    let json_prefix = format!(
        "{{\"seed\":{},\"completed\":{},\"converged\":{},\"leader_converged\":{},\"ticks\":{},\"verdict\":\"{}\",\"digest\":\"{}\",\"passed\":{}",
        report.seed,
        report.completed,
        report.converged,
        report.leader_converged,
        report.ticks_run,
        verdict,
        report.state_digest,
        passed
    );
    let text_line = format!(
        "seed={} completed={} converged={} leader_converged={} ticks={} verdict={:?} digest={} passed={}",
        report.seed,
        report.completed,
        report.converged,
        report.leader_converged,
        report.ticks_run,
        report.verdict,
        report.state_digest,
        passed
    );
    let trace_text = args.trace.then(|| report.trace.render());
    let html_text = args.trace_html.as_ref().map(|_| render_trace_html(&report));
    let shrunk = if args.shrink && !passed {
        shrink_failure_from_report(&config, report)
    } else {
        None
    };

    if args.json {
        let shrunk_json = shrunk.as_ref().map_or_else(String::new, |s| {
            let faults = s
                .minimal_faults_enabled
                .iter()
                .map(|name| format!("\"{name}\""))
                .collect::<Vec<_>>()
                .join(",");
            format!(
                ",\"shrunk\":{{\"original_ticks\":{},\"minimal_ticks\":{},\"minimal_faults\":[{faults}],\"original_partitions\":{},\"minimal_partitions\":{},\"trials\":{}}}",
                s.original_ticks,
                s.minimal_ticks,
                s.original_partitions,
                s.minimal_partitions,
                s.trials
            )
        });
        println!("{json_prefix}{shrunk_json}}}");
    } else {
        println!("{text_line}");
        if let Some(ref s) = shrunk {
            println!(
                "shrink: ticks={}->{} faults=[{}] partitions={}->{} trials={}",
                s.original_ticks,
                s.minimal_ticks,
                s.minimal_faults_enabled.join(","),
                s.original_partitions,
                s.minimal_partitions,
                s.trials
            );
        }
    }
    if let Some(trace) = trace_text {
        print!("{trace}");
    }
    if let (Some(base_path), Some(html)) = (args.trace_html.as_ref(), html_text) {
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
            base_path.with_file_name(format!("{stem}-seed-{seed}.{ext}"))
        };
        if let Err(err) = std::fs::write(&out_path, html) {
            eprintln!(
                "simraft-sim: failed to write trace HTML to {}: {err}",
                out_path.display()
            );
            return Err(ExitCode::from(2));
        }
    }
    Ok(passed)
}

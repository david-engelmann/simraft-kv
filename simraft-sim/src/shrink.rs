//! Deterministic failure-trace minimizer (`--shrink`) for `simraft-sim`.
//!
//! Given a failing [`SimConfig`], [`shrink_failure`] binary-searches the active
//! chaos horizon, ablates individual fault injection knobs, and prunes
//! partition cuts while keeping reproduction byte-for-byte deterministic.

use crate::faults::FaultConfig;
use crate::harness::{Harness, RunReport, SimConfig};
use crate::liz::Verdict;

/// Summary and minimal witness produced by [`shrink_failure`].
#[derive(Debug)]
pub struct ShrinkReport {
    /// Seed that failed and was minimized.
    pub seed: u64,
    /// Configured total tick budget (`chaos_ticks + heal_ticks`) before shrinking.
    pub original_ticks: u64,
    /// Minimized total tick budget (`chaos_ticks + heal_ticks`) after shrinking.
    pub minimal_ticks: u64,
    /// Fault knobs enabled in the original configuration.
    pub original_faults_enabled: Vec<&'static str>,
    /// Minimal subset of fault knobs still required to trigger the failure.
    pub minimal_faults_enabled: Vec<&'static str>,
    /// Partition cut count in the original configuration.
    pub original_partitions: usize,
    /// Minimal partition cut count still required to trigger the failure.
    pub minimal_partitions: usize,
    /// Total deterministic simulation runs evaluated during minimization.
    pub trials: usize,
    /// The full [`RunReport`] for the final minimal failing configuration.
    pub minimal_report: RunReport,
}

/// Names of non-zero fault knobs in `faults` in canonical ablation order.
#[must_use]
pub fn enabled_fault_names(faults: &FaultConfig) -> Vec<&'static str> {
    let mut names = Vec::new();
    if faults.drop_per_mille > 0 {
        names.push("drop");
    }
    if faults.duplicate_per_mille > 0 {
        names.push("duplicate");
    }
    if faults.corrupt_per_mille > 0 {
        names.push("corrupt");
    }
    if faults.crash_per_mille > 0 {
        names.push("crash");
    }
    if faults.clock_jump_per_mille > 0 {
        names.push("clock_jump");
    }
    if faults.node_clock_skew_per_mille > 0 {
        names.push("clock_skew");
    }
    if faults.snapshot_corrupt_on_crash_per_mille > 0 {
        names.push("snapshot_corrupt");
    }
    if faults.fsync_delay_max > 1 {
        names.push("fsync_delay");
    }
    if faults.latency_max > faults.latency_min {
        names.push("latency_jitter");
    }
    names
}

const fn total_ticks(cfg: &SimConfig) -> u64 {
    cfg.chaos_ticks.saturating_add(cfg.heal_ticks)
}

const fn is_safety_or_liz_failure(report: &RunReport) -> bool {
    report.oracle_failure.is_some() || matches!(report.verdict, Verdict::NotLinearizable { .. })
}

fn same_failure_class(orig_safety_or_liz: bool, cand: &RunReport) -> bool {
    if orig_safety_or_liz {
        is_safety_or_liz_failure(cand)
    } else {
        !cand.passed()
    }
}

fn eval(cfg: &SimConfig, orig_safety_or_liz: bool, trials: &mut usize) -> Option<RunReport> {
    *trials += 1;
    let report = Harness::new(cfg.clone()).run();
    if same_failure_class(orig_safety_or_liz, &report) {
        Some(report)
    } else {
        None
    }
}

const fn disable_fault_step(faults: &mut FaultConfig, step: usize) -> bool {
    match step {
        0 if faults.snapshot_corrupt_on_crash_per_mille > 0 => {
            faults.snapshot_corrupt_on_crash_per_mille = 0;
            true
        }
        1 if faults.node_clock_skew_per_mille > 0 => {
            faults.node_clock_skew_per_mille = 0;
            faults.max_node_clock_skew = 0;
            true
        }
        2 if faults.clock_jump_per_mille > 0 => {
            faults.clock_jump_per_mille = 0;
            faults.max_clock_jump = 0;
            true
        }
        3 if faults.corrupt_per_mille > 0 => {
            faults.corrupt_per_mille = 0;
            true
        }
        4 if faults.duplicate_per_mille > 0 => {
            faults.duplicate_per_mille = 0;
            true
        }
        5 if faults.crash_per_mille > 0 => {
            faults.crash_per_mille = 0;
            true
        }
        6 if faults.drop_per_mille > 0 => {
            faults.drop_per_mille = 0;
            true
        }
        7 if faults.fsync_delay_max > 1 => {
            faults.fsync_delay_max = 1;
            true
        }
        8 if faults.latency_max > faults.latency_min => {
            faults.latency_max = faults.latency_min;
            true
        }
        _ => false,
    }
}

fn shrink_horizon(
    best_cfg: &mut SimConfig,
    best_rep: &mut RunReport,
    orig_safety_or_liz: bool,
    trials: &mut usize,
) {
    let mut lo = 50_u64.min(best_cfg.chaos_ticks);
    let mut hi = best_cfg.chaos_ticks;
    for _ in 0..6 {
        if hi <= lo.saturating_add(100) {
            break;
        }
        let mid = lo + (hi - lo) / 2;
        let mut cand = best_cfg.clone();
        cand.chaos_ticks = mid;
        cand.heal_ticks = cand.heal_ticks.min(mid.max(400));
        if let Some(rep) = eval(&cand, orig_safety_or_liz, trials) {
            *best_cfg = cand;
            *best_rep = rep;
            hi = mid;
        } else {
            lo = mid;
        }
    }
}

fn shrink_partitions(
    best_cfg: &mut SimConfig,
    best_rep: &mut RunReport,
    orig_safety_or_liz: bool,
    trials: &mut usize,
) {
    if best_cfg.faults.partitions.is_empty() {
        return;
    }
    let mut cand = best_cfg.clone();
    cand.faults.partitions.clear();
    if let Some(rep) = eval(&cand, orig_safety_or_liz, trials) {
        *best_cfg = cand;
        *best_rep = rep;
        return;
    }
    let mut idx = 0;
    let mut checks = 0;
    while idx < best_cfg.faults.partitions.len() && checks < 8 {
        checks += 1;
        let mut drop_one = best_cfg.clone();
        drop_one.faults.partitions.remove(idx);
        if let Some(rep) = eval(&drop_one, orig_safety_or_liz, trials) {
            *best_cfg = drop_one;
            *best_rep = rep;
        } else {
            idx += 1;
        }
    }
}

/// Shrink an already-computed failing [`RunReport`] without re-running `config`.
/// Returns `None` when `initial.passed()` is true.
#[must_use]
pub fn shrink_failure_from_report(config: &SimConfig, initial: RunReport) -> Option<ShrinkReport> {
    if initial.passed() {
        return None;
    }

    let orig_safety_or_liz = is_safety_or_liz_failure(&initial);
    let original_ticks = total_ticks(config);
    let original_faults_enabled = enabled_fault_names(&config.faults);
    let original_partitions = config.faults.partitions.len();

    let mut trials = 1_usize;
    let mut best_cfg = config.clone();
    let mut best_rep = initial;

    shrink_horizon(
        &mut best_cfg,
        &mut best_rep,
        orig_safety_or_liz,
        &mut trials,
    );

    for step in 0..9 {
        let mut cand = best_cfg.clone();
        if !disable_fault_step(&mut cand.faults, step) {
            continue;
        }
        if let Some(rep) = eval(&cand, orig_safety_or_liz, &mut trials) {
            best_cfg = cand;
            best_rep = rep;
        }
    }

    shrink_partitions(
        &mut best_cfg,
        &mut best_rep,
        orig_safety_or_liz,
        &mut trials,
    );

    Some(ShrinkReport {
        seed: config.seed,
        original_ticks,
        minimal_ticks: total_ticks(&best_cfg),
        original_faults_enabled,
        minimal_faults_enabled: enabled_fault_names(&best_cfg.faults),
        original_partitions,
        minimal_partitions: best_cfg.faults.partitions.len(),
        trials,
        minimal_report: best_rep,
    })
}

/// Shrink a failing simulation configuration deterministically while keeping
/// reproduction intact. Returns `None` when `config` passes.
#[must_use]
pub fn shrink_failure(config: &SimConfig) -> Option<ShrinkReport> {
    let initial = Harness::new(config.clone()).run();
    shrink_failure_from_report(config, initial)
}

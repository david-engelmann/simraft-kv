//! Bug-injection verification tests (invariant validation):
//! proves that `simraft-sim` safety oracles and the Wing and Gong
//! linearizability checker deterministically catch every planted
//! protocol bug (`BugProfile`), while `BugProfile::None` passes
//! the exact same adversarial configurations.

use simraft_core::{BugProfile, Config, NodeId};
use simraft_sim::faults::{DirectedCut, FaultConfig};
use simraft_sim::{Harness, SimConfig, Verdict, shrink_failure};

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

#[test]
fn stale_local_read_is_caught_by_linearizability_checker() {
    let seed = 23_u64;
    let baseline_cfg = SimConfig {
        seed,
        chaos_ticks: 4_000,
        heal_ticks: 4_000,
        faults: FaultConfig::chaos(seed, 3, 4_000),
        ..SimConfig::default()
    };
    let baseline = Harness::new(baseline_cfg.clone()).run();
    assert!(
        baseline.passed(),
        "BugProfile::None must pass chaos seed {seed}, got {:?} / {:?}",
        baseline.oracle_failure,
        baseline.verdict
    );

    let mut buggy_cfg = baseline_cfg;
    buggy_cfg.core = Config {
        bug_profile: BugProfile::StaleLocalRead,
        ..Config::default()
    };
    let buggy = Harness::new(buggy_cfg).run();
    assert!(
        !buggy.passed(),
        "StaleLocalRead must fail chaos seed {seed}"
    );
    match &buggy.verdict {
        Verdict::NotLinearizable {
            prefix_len,
            witness,
            ..
        } => {
            assert!(*prefix_len > 0 && !witness.is_empty());
        }
        other => panic!("expected NotLinearizable counterexample on seed {seed}, got {other:?}"),
    }
}

#[test]
fn respond_before_fsync_is_caught_under_chaos() {
    let seed = 35_u64;
    let baseline_cfg = SimConfig {
        seed,
        chaos_ticks: 4_000,
        heal_ticks: 4_000,
        faults: FaultConfig::chaos(seed, 3, 4_000),
        ..SimConfig::default()
    };
    let baseline = Harness::new(baseline_cfg.clone()).run();
    assert!(
        baseline.passed(),
        "BugProfile::None must pass chaos seed {seed}"
    );

    let mut buggy_cfg = baseline_cfg;
    buggy_cfg.core = Config {
        bug_profile: BugProfile::RespondBeforeFsync,
        ..Config::default()
    };
    let buggy = Harness::new(buggy_cfg).run();
    assert!(
        !buggy.passed(),
        "RespondBeforeFsync must be caught on chaos seed {seed}"
    );
}

#[test]
fn figure8_commit_is_caught_while_clean_core_passes() {
    use simraft_sim::faults::ScriptedOp;
    let crash_t = 1_702_u64;
    let mut faults = FaultConfig::none();
    // [0..1400): {4,5} isolated; {1,2,3} elect n3 in T1 at tick 637.
    faults.partitions.extend(isolate_node(4, 5, 0, 1_400));
    faults.partitions.extend(isolate_node(5, 5, 0, 1_400));
    // [645..1620): split {2,3} from {4,5} so T1 writes only replicate on {2,3}.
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
    // Keep n1 split from {2,3} [645..1712) and from {4,5} [1607..1712) after n1's T2 NoOp.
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
    // After Figure-8 commit lands on {2,3,4} in T3, cut {2,3} until 3500 so n1 (T2) wins T4.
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

    let scripted = vec![
        (1_610, ScriptedOp::Crash(NodeId(1))),
        (crash_t, ScriptedOp::Crash(NodeId(3))),
        (crash_t, ScriptedOp::Crash(NodeId(2))),
    ];

    let baseline_cfg = SimConfig {
        seed: 7,
        node_count: 5,
        chaos_ticks: 4_000,
        heal_ticks: 3_000,
        faults,
        core: Config {
            max_entries_per_append: 1,
            bug_profile: BugProfile::None,
            ..Config::default()
        },
        scripted,
        ..SimConfig::default()
    };
    let baseline = Harness::new(baseline_cfg.clone()).run();
    assert!(
        baseline.passed(),
        "BugProfile::None must survive Figure-8 sequence safely, got oracle={:?} verdict={:?}",
        baseline.oracle_failure,
        baseline.verdict
    );

    let mut buggy_cfg = baseline_cfg;
    buggy_cfg.core.bug_profile = BugProfile::Figure8Commit;
    let buggy = Harness::new(buggy_cfg).run();
    let violation = buggy
        .oracle_failure
        .as_ref()
        .expect("Figure8Commit must trigger safety oracle violation");
    assert_eq!(violation.oracle, "leader_completeness");
}

#[test]
fn skip_prevote_inflates_terms_and_disrupts_leader_on_rejoin() {
    let mut faults = FaultConfig::none();
    faults.partitions = isolate_node(3, 3, 1_200, 4_200);

    let baseline_cfg = SimConfig {
        seed: 51,
        chaos_ticks: 4_500,
        heal_ticks: 2_500,
        faults,
        ..SimConfig::default()
    };
    let baseline = Harness::new(baseline_cfg.clone()).run();
    assert!(baseline.passed());

    let mut buggy_cfg = baseline_cfg;
    buggy_cfg.core = Config {
        bug_profile: BugProfile::SkipPreVote,
        ..Config::default()
    };
    let buggy = Harness::new(buggy_cfg).run();
    assert!(
        buggy.max_term > baseline.max_term,
        "SkipPreVote must inflate terms while partitioned (buggy={:?}, baseline={:?})",
        buggy.max_term,
        baseline.max_term
    );
    assert!(
        buggy.step_downs > baseline.step_downs,
        "SkipPreVote must disrupt healthy leader on rejoin (buggy={}, baseline={})",
        buggy.step_downs,
        baseline.step_downs
    );
}

#[test]
fn shrink_failure_reduces_ticks_faults_and_partitions_deterministically() {
    let seed = 23_u64;
    let cfg = SimConfig {
        seed,
        chaos_ticks: 4_000,
        heal_ticks: 4_000,
        faults: FaultConfig::chaos(seed, 3, 4_000),
        core: Config {
            bug_profile: BugProfile::StaleLocalRead,
            ..Config::default()
        },
        ..SimConfig::default()
    };
    let s1 = shrink_failure(&cfg).expect("stale-local-read failure shrinks");
    let s2 = shrink_failure(&cfg).expect("deterministic replay shrinks");
    assert_eq!(s1.minimal_ticks, s2.minimal_ticks);
    assert_eq!(s1.minimal_faults_enabled, s2.minimal_faults_enabled);
    assert_eq!(s1.minimal_partitions, s2.minimal_partitions);
    assert_eq!(
        s1.minimal_report.state_digest,
        s2.minimal_report.state_digest
    );
    assert!(
        s1.minimal_ticks < s1.original_ticks,
        "expected shrunk horizon ({}) < original ({})",
        s1.minimal_ticks,
        s1.original_ticks
    );
    assert!(
        s1.minimal_faults_enabled.len() < s1.original_faults_enabled.len(),
        "expected ablated fault knobs {:?} < {:?}",
        s1.minimal_faults_enabled,
        s1.original_faults_enabled
    );
    assert!(!s1.minimal_report.passed());
}

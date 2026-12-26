//! Regression pins for the 2026-12-14 weekly sweep failure
//! (invariant H-10). The December 2026 simulator rework
//! lengthened the chaos profile's directed partition spans
//! from [350, 900] to [450, 1600] ticks. On the 2026-12-14
//! scheduled sweep (run 49412139814, head 9f584add) six of
//! the ten seed shards failed on exactly these seeds: each
//! run's verdict stayed linearizable, but the cluster did
//! not re-converge inside the heal phase, and seeds 25777
//! and 31459 tripped the leader completeness oracle (a
//! leader missing a committed entry from an earlier term
//! after a long partition). Restoring the [350, 900] span
//! distribution makes every one of them pass with the rest
//! of the December fault profile (clock skew, fsync delay
//! jitter, guarded snapshot corruption) unchanged, proven
//! by bisection runs against the failing tree. These pins
//! keep the span bound honest: lengthening partitions
//! again must face them explicitly.
//!
//! The same file pins the 2026-12-21 weekly sweep failure
//! (invariant H-11). That sweep ran on the repaired tree and
//! failed in three more shards on seeds 10034, 54726, and
//! 91235. Seeds 10034 and 91235 tripped the state machine
//! safety oracle: a node that had installed a snapshot from
//! its leader later crashed, its snapshot was corrupted
//! under the guard, the rejection replayed the whole byte
//! log, and the replay resurrected a superseded entry from
//! before the install, which the node then applied under a
//! later leader whose log agreed with its own above the
//! divergence. The guard now counts the log complete only
//! when the byte log is the history the snapshot
//! summarizes. Seed 54726 is the same sweep's
//! completed-but-unconverged failure, pinned alongside.

use simraft_sim::{FaultConfig, Harness, SimConfig};

fn chaos_report(seed: u64) -> simraft_sim::RunReport {
    let defaults = SimConfig::default();
    let config = SimConfig {
        seed,
        faults: FaultConfig::chaos(seed, defaults.node_count, defaults.chaos_ticks),
        ..defaults
    };
    Harness::new(config).run()
}

#[test]
fn seed_11435_converges_under_chaos() {
    let report = chaos_report(11435);
    assert!(
        report.passed(),
        "seed 11435 must converge under the chaos profile"
    );
}

#[test]
fn seed_25777_converges_under_chaos() {
    let report = chaos_report(25777);
    assert!(
        report.passed(),
        "seed 25777 must converge under the chaos profile"
    );
}

#[test]
fn seed_31459_converges_under_chaos() {
    let report = chaos_report(31459);
    assert!(
        report.passed(),
        "seed 31459 must converge under the chaos profile"
    );
}

#[test]
fn seed_57044_converges_under_chaos() {
    let report = chaos_report(57044);
    assert!(
        report.passed(),
        "seed 57044 must converge under the chaos profile"
    );
}

#[test]
fn seed_74566_converges_under_chaos() {
    let report = chaos_report(74566);
    assert!(
        report.passed(),
        "seed 74566 must converge under the chaos profile"
    );
}

#[test]
fn seed_98251_converges_under_chaos() {
    let report = chaos_report(98251);
    assert!(
        report.passed(),
        "seed 98251 must converge under the chaos profile"
    );
}

#[test]
fn seed_10034_converges_under_chaos() {
    let report = chaos_report(10034);
    assert!(
        report.passed(),
        "seed 10034 must converge under the chaos profile"
    );
}

#[test]
fn seed_54726_converges_under_chaos() {
    let report = chaos_report(54726);
    assert!(
        report.passed(),
        "seed 54726 must converge under the chaos profile"
    );
}

#[test]
fn seed_91235_converges_under_chaos() {
    let report = chaos_report(91235);
    assert!(
        report.passed(),
        "seed 91235 must converge under the chaos profile"
    );
}

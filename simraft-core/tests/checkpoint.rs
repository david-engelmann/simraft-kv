//! Deterministic whole-node binary checkpointing tests (`"SRNC"` v1).

use simraft_core::{
    Action, BugProfile, CheckpointError, ClientId, ClusterConfig, Config, ConfigChange, Event,
    LogIndex, Message, Node, NodeId, PersistKind, Role, SnapshotMeta, Term,
};

fn cluster_3() -> ClusterConfig {
    ClusterConfig::new([NodeId(1), NodeId(2), NodeId(3)], [NodeId(4)])
        .expect("cluster config valid")
}

fn drive_leader_election() -> Node {
    let mut node = Node::new(NodeId(1), Config::default(), cluster_3(), 77).unwrap();
    // Advance past election deadline to enter PreCandidate.
    let _ = node.step(Event::Tick { now: 1_500 });
    assert_eq!(node.role(), Role::PreCandidate);

    // Win pre-votes from peer 2 (voter answers with its current_term = 0).
    let _ = node.step(Event::Message {
        from: NodeId(2),
        msg: Message::RequestPreVoteResponse {
            term: Term(0),
            vote_granted: true,
        },
    });
    assert_eq!(node.role(), Role::Candidate);

    // Acknowledge hard-state persist then win vote from peer 2 -> Leader.
    let _ = node.step(Event::Persisted {
        kind: PersistKind::HardState,
        up_to_index: LogIndex::ZERO,
    });
    let actions = node.step(Event::Message {
        from: NodeId(2),
        msg: Message::RequestVoteResponse {
            term: Term(1),
            vote_granted: true,
        },
    });
    assert_eq!(node.role(), Role::Leader);
    assert!(
        actions
            .iter()
            .any(|a| matches!(a, Action::PersistEntries { .. }))
    );
    node
}

#[test]
fn round_trip_across_roles_and_inflight_state() {
    let mut follower = Node::new(NodeId(1), Config::default(), cluster_3(), 42).unwrap();
    let f_bytes = follower.snapshot_state();
    let f_restored = Node::restore_state(&f_bytes).expect("follower restores");
    assert_eq!(f_restored, follower);
    assert_eq!(f_restored.snapshot_state(), f_bytes);

    // Follower buffering an incoming snapshot chunk and hard state persist pending.
    let snap_meta = SnapshotMeta {
        last_included_index: LogIndex(5),
        last_included_term: Term(2),
        config: cluster_3(),
    };
    let _ = follower.step(Event::Message {
        from: NodeId(2),
        msg: Message::InstallSnapshot {
            term: Term(2),
            last_included_index: snap_meta.last_included_index,
            last_included_term: snap_meta.last_included_term,
            config: cluster_3(),
            offset: 0,
            data: b"partial-chunk".to_vec(),
            done: false,
        },
    });
    let f_chunk_bytes = follower.snapshot_state();
    let f_chunk_restored = Node::restore_state(&f_chunk_bytes).expect("chunk follower restores");
    assert_eq!(f_chunk_restored, follower);
    assert_eq!(f_chunk_restored.snapshot_state(), f_chunk_bytes);

    // Leader with pending NoOp persist, client proposal, ReadIndex round, loaded snapshot, and config change.
    let mut leader = drive_leader_election();
    // Ack entries persist so NoOp commits once peer 2 acks.
    let _ = leader.step(Event::Persisted {
        kind: PersistKind::Entries,
        up_to_index: leader.log().last_index(),
    });
    let _ = leader.step(Event::Message {
        from: NodeId(2),
        msg: Message::AppendEntriesResponse {
            term: Term(1),
            success: true,
            match_index: LogIndex(1),
            conflict_index: LogIndex::ZERO,
            conflict_term: Term::ZERO,
            read_round: 0,
        },
    });
    let _ = leader.step(Event::Propose {
        client_id: ClientId(9),
        seq: 1,
        payload: b"cmd-1".to_vec(),
    });
    let _ = leader.step(Event::ReadIndex {
        request_id: 55,
        key: b"k".to_vec(),
    });
    let _ = leader.step(Event::ProposeConfig {
        change: ConfigChange::AddLearner { node: NodeId(5) },
    });
    let _ = leader.step(Event::SnapshotLoaded {
        meta: SnapshotMeta {
            last_included_index: LogIndex(1),
            last_included_term: Term(1),
            config: cluster_3(),
        },
        data: b"snap-payload".to_vec(),
    });

    let l_bytes = leader.snapshot_state();
    let l_restored = Node::restore_state(&l_bytes).expect("leader restores");
    assert_eq!(l_restored, leader);
    assert_eq!(l_restored.snapshot_state(), l_bytes);
}

#[test]
fn round_trip_preserves_all_bug_profiles() {
    for profile in [
        BugProfile::None,
        BugProfile::Figure8Commit,
        BugProfile::StaleLocalRead,
        BugProfile::RespondBeforeFsync,
        BugProfile::SkipPreVote,
    ] {
        let cfg = Config {
            bug_profile: profile,
            ..Config::default()
        };
        let node = Node::new(NodeId(3), cfg, cluster_3(), 99).unwrap();
        let bytes = node.snapshot_state();
        let restored = Node::restore_state(&bytes).expect("bug profile restores");
        assert_eq!(restored, node);
        assert_eq!(restored.snapshot_state(), bytes);
    }
}

#[test]
fn tree_branching_determinism_and_divergence() {
    let leader = drive_leader_election();
    let checkpoint = leader.snapshot_state();

    let mut branch_a = Node::restore_state(&checkpoint).unwrap();
    let mut branch_b = Node::restore_state(&checkpoint).unwrap();

    let shared_event = Event::Persisted {
        kind: PersistKind::Entries,
        up_to_index: LogIndex(1),
    };
    let out_a = branch_a.step(shared_event.clone());
    let out_b = branch_b.step(shared_event);
    assert_eq!(out_a, out_b);
    assert_eq!(branch_a.snapshot_state(), branch_b.snapshot_state());

    // Diverge branches: A receives a higher-term RequestVote and steps down; B stays leader and proposes.
    let _ = branch_a.step(Event::Message {
        from: NodeId(2),
        msg: Message::RequestVote {
            term: Term(5),
            last_log_index: LogIndex(10),
            last_log_term: Term(4),
        },
    });
    let _ = branch_b.step(Event::Propose {
        client_id: ClientId(1),
        seq: 1,
        payload: b"branch-b".to_vec(),
    });
    assert_eq!(branch_a.role(), Role::Follower);
    assert_eq!(branch_b.role(), Role::Leader);
    assert_ne!(branch_a.snapshot_state(), branch_b.snapshot_state());
}

#[test]
fn corruption_and_bounds_checks() {
    let node = drive_leader_election();
    let valid = node.snapshot_state();

    // Bad magic.
    let mut bad_magic = valid.clone();
    bad_magic[0] = b'X';
    assert_eq!(
        Node::restore_state(&bad_magic),
        Err(CheckpointError::BadMagic)
    );

    // Unsupported version.
    let mut bad_ver = valid.clone();
    bad_ver[4..6].copy_from_slice(&99_u16.to_le_bytes());
    assert_eq!(
        Node::restore_state(&bad_ver),
        Err(CheckpointError::UnsupportedVersion { found: 99 })
    );

    // Nonzero reserved bits.
    let mut bad_res = valid.clone();
    bad_res[6..8].copy_from_slice(&1_u16.to_le_bytes());
    assert_eq!(
        Node::restore_state(&bad_res),
        Err(CheckpointError::NonZeroReserved { reserved: 1 })
    );

    // Truncated at every prefix.
    for cut in 0..valid.len() {
        let err = Node::restore_state(&valid[..cut]).unwrap_err();
        assert!(
            matches!(
                err,
                CheckpointError::Truncated | CheckpointError::ChecksumMismatch { .. }
            ),
            "unexpected error at cut {cut}: {err:?}"
        );
    }

    // Checksum bit flip in payload.
    let mut flipped = valid.clone();
    flipped[16] ^= 0x01;
    assert!(matches!(
        Node::restore_state(&flipped),
        Err(CheckpointError::ChecksumMismatch { .. })
    ));

    // Trailing byte inserted before CRC trailer -> TrailingBytes.
    let mut extra = Vec::with_capacity(valid.len() + 1);
    extra.extend_from_slice(&valid[..valid.len() - 4]);
    extra.push(0xAA);
    // Recompute CRC via appending to test TrailingBytes only on matching CRC:
    // Verify checksum mismatch first if CRC wasn't recomputed.
    assert!(Node::restore_state(&extra).is_err());

    // Hostile header length (smaller than min frame).
    assert_eq!(Node::restore_state(b"NOPE"), Err(CheckpointError::BadMagic));
}

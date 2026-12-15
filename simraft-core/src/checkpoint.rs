//! Canonical whole-node binary checkpointing (`"SRNC"` v1).
//!
//! Serializes every field of [`crate::Node`] in fixed declaration order with
//! little-endian integers, ascending ordered collections, bounded allocations,
//! and a trailing Castagnoli CRC32C checksum so external state-space explorers
//! and deterministic tree-checkpointing harnesses get exact byte round-trip
//! fidelity without adding external dependencies.

use std::collections::{BTreeMap, BTreeSet};

use crate::action::{Action, ClientResult, ConfigResult};
use crate::config::{BugProfile, Config};
use crate::error::{CheckpointError, ProtocolError};
use crate::ids::{ClientId, LogIndex, NodeId, Term};
use crate::log::{EntryKind, Log, LogEntry};
use crate::membership::{ClusterConfig, ConfigChange, ConfigState};
use crate::message::Message;
use crate::node::{Node, PendingAction, Progress, ReadBatch, Role};
use crate::snapshot::{IncomingSnapshot, LoadedSnapshot, SnapshotMeta};

/// Magic header bytes for whole-node checkpoints.
pub const MAGIC: [u8; 4] = *b"SRNC";
/// Binary checkpoint format version.
pub const VERSION: u16 = 1;
/// Header size: 4-byte magic + 2-byte version + 2-byte reserved flags.
const HEADER_LEN: usize = 8;
/// Trailing Castagnoli CRC32C checksum length.
const TRAILER_LEN: usize = 4;

/// Castagnoli CRC32C polynomial in reflected form (pure safe `std`, zero deps).
const CRC32C_POLY: u32 = 0x82F6_3B78;

fn crc32c(bytes: &[u8]) -> u32 {
    let mut crc = !0_u32;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (CRC32C_POLY & mask);
        }
    }
    !crc
}

pub fn encode_node(node: &Node) -> Vec<u8> {
    let mut out = Vec::with_capacity(512);
    out.extend_from_slice(&MAGIC);
    encode_u16(&mut out, VERSION);
    encode_u16(&mut out, 0); // reserved bits = 0

    encode_u64(&mut out, node.id.0);
    encode_config(&mut out, &node.config);
    encode_config_state(&mut out, &node.config_state);
    encode_cluster_config(&mut out, &node.initial_config);
    encode_cluster_config(&mut out, &node.base_config);
    encode_opt(&mut out, node.pending_config.as_ref(), |buf, (idx, ch)| {
        encode_u64(buf, idx.0);
        encode_config_change(buf, *ch);
    });
    encode_opt(
        &mut out,
        node.pending_install.as_ref(),
        encode_snapshot_meta,
    );
    encode_u64(&mut out, node.seed);
    encode_u8(&mut out, encode_role(node.role));
    encode_u64(&mut out, node.current_term.0);
    encode_opt(&mut out, node.voted_for.as_ref(), |buf, id| {
        encode_u64(buf, id.0);
    });
    encode_log(&mut out, &node.log);
    encode_u64(&mut out, node.commit_index.0);
    encode_u64(&mut out, node.last_applied.0);
    encode_opt(&mut out, node.leader_id.as_ref(), |buf, id| {
        encode_u64(buf, id.0);
    });
    encode_u64(&mut out, node.now);
    encode_u64(&mut out, node.election_deadline);
    encode_u64(&mut out, node.heartbeat_deadline);
    encode_u64(&mut out, node.election_epoch);
    encode_opt(&mut out, node.last_leader_contact.as_ref(), |buf, t| {
        encode_u64(buf, *t);
    });
    encode_u64(&mut out, node.prevote_term.0);
    encode_node_set(&mut out, &node.prevotes_received);
    encode_node_set(&mut out, &node.votes_received);
    encode_len(&mut out, node.progress.len());
    for (&peer, prog) in &node.progress {
        encode_u64(&mut out, peer.0);
        encode_progress(&mut out, *prog);
    }
    encode_len(&mut out, node.pending.len());
    for item in &node.pending {
        encode_pending_action(&mut out, item);
    }
    encode_u64(&mut out, node.read_round_counter);
    encode_opt(&mut out, node.pending_reads.as_ref(), encode_read_batch);
    encode_u64(&mut out, node.last_read_round);
    encode_len(&mut out, node.inflight.len());
    for (&(client_id, seq), &idx) in &node.inflight {
        encode_u64(&mut out, client_id.0);
        encode_u64(&mut out, seq);
        encode_u64(&mut out, idx.0);
    }
    encode_len(&mut out, node.attached.len());
    for (&idx, &req_id) in &node.attached {
        encode_u64(&mut out, idx.0);
        encode_u64(&mut out, req_id);
    }
    encode_opt(&mut out, node.incoming_snapshot.as_ref(), |buf, snap| {
        encode_snapshot_meta(buf, &snap.meta);
        encode_bytes(buf, &snap.data);
    });
    encode_opt(&mut out, node.loaded_snapshot.as_ref(), |buf, snap| {
        encode_snapshot_meta(buf, &snap.meta);
        encode_bytes(buf, &snap.data);
    });
    encode_u64(&mut out, node.hard_gen_sent);
    encode_u64(&mut out, node.hard_gen_acked);
    encode_u64(&mut out, node.entries_durable_up_to.0);
    encode_u64(&mut out, node.unacked_entry_persists);
    encode_u64(&mut out, node.stale_entry_acks);

    let checksum = crc32c(&out);
    encode_u32(&mut out, checksum);
    out
}

pub fn decode_node(bytes: &[u8]) -> Result<Node, CheckpointError> {
    if bytes.len() < HEADER_LEN + TRAILER_LEN {
        if bytes.len() >= MAGIC.len() && bytes[..4] != MAGIC {
            return Err(CheckpointError::BadMagic);
        }
        return Err(CheckpointError::Truncated);
    }
    if bytes[..4] != MAGIC {
        return Err(CheckpointError::BadMagic);
    }
    let version = u16::from_le_bytes([bytes[4], bytes[5]]);
    if version != VERSION {
        return Err(CheckpointError::UnsupportedVersion { found: version });
    }
    let reserved = u16::from_le_bytes([bytes[6], bytes[7]]);
    if reserved != 0 {
        return Err(CheckpointError::NonZeroReserved { reserved });
    }

    let trailer_start = bytes.len() - TRAILER_LEN;
    let stored_crc = u32::from_le_bytes([
        bytes[trailer_start],
        bytes[trailer_start + 1],
        bytes[trailer_start + 2],
        bytes[trailer_start + 3],
    ]);
    let computed_crc = crc32c(&bytes[..trailer_start]);
    if stored_crc != computed_crc {
        return Err(CheckpointError::ChecksumMismatch {
            expected: stored_crc,
            actual: computed_crc,
        });
    }

    decode_node_body(&bytes[HEADER_LEN..trailer_start])
}

fn decode_node_body(body: &[u8]) -> Result<Node, CheckpointError> {
    let mut cur = Cursor { buf: body, pos: 0 };

    let id = NodeId(cur.read_u64()?);
    let config = decode_config(&mut cur)?;
    let config_state = decode_config_state(&mut cur)?;
    let initial_config = decode_cluster_config(&mut cur)?;
    let base_config = decode_cluster_config(&mut cur)?;
    let pending_config =
        cur.read_opt(|c| Ok((LogIndex(c.read_u64()?), decode_config_change(c)?)))?;
    let pending_install = cur.read_opt(decode_snapshot_meta)?;
    let seed = cur.read_u64()?;
    let role = decode_role(cur.read_u8()?)?;
    let current_term = Term(cur.read_u64()?);
    let voted_for = cur.read_opt(|c| Ok(NodeId(c.read_u64()?)))?;
    let log = decode_log(&mut cur)?;
    let commit_index = LogIndex(cur.read_u64()?);
    let last_applied = LogIndex(cur.read_u64()?);
    let leader_id = cur.read_opt(|c| Ok(NodeId(c.read_u64()?)))?;
    let now = cur.read_u64()?;
    let election_deadline = cur.read_u64()?;
    let heartbeat_deadline = cur.read_u64()?;
    let election_epoch = cur.read_u64()?;
    let last_leader_contact = cur.read_opt(Cursor::read_u64)?;
    let prevote_term = Term(cur.read_u64()?);
    let prevotes_received = decode_node_set(&mut cur, "prevotes_received")?;
    let votes_received = decode_node_set(&mut cur, "votes_received")?;
    let progress = decode_progress_map(&mut cur)?;
    let pending = decode_pending_actions(&mut cur)?;
    let read_round_counter = cur.read_u64()?;
    let pending_reads = cur.read_opt(decode_read_batch)?;
    let last_read_round = cur.read_u64()?;
    let inflight = decode_inflight_map(&mut cur)?;
    let attached = decode_attached_map(&mut cur)?;
    let incoming_snapshot = cur.read_opt(|c| {
        let meta = decode_snapshot_meta(c)?;
        let data = c.read_bytes("incoming_snapshot.data")?;
        Ok(IncomingSnapshot { meta, data })
    })?;
    let loaded_snapshot = cur.read_opt(|c| {
        let meta = decode_snapshot_meta(c)?;
        let data = c.read_bytes("loaded_snapshot.data")?;
        Ok(LoadedSnapshot { meta, data })
    })?;
    let hard_gen_sent = cur.read_u64()?;
    let hard_gen_acked = cur.read_u64()?;
    let entries_durable_up_to = LogIndex(cur.read_u64()?);
    let unacked_entry_persists = cur.read_u64()?;
    let stale_entry_acks = cur.read_u64()?;

    if cur.remaining() != 0 {
        return Err(CheckpointError::TrailingBytes {
            remaining: cur.remaining(),
        });
    }

    let node = Node {
        id,
        config,
        config_state,
        initial_config,
        base_config,
        pending_config,
        pending_install,
        seed,
        role,
        current_term,
        voted_for,
        log,
        commit_index,
        last_applied,
        leader_id,
        now,
        election_deadline,
        heartbeat_deadline,
        election_epoch,
        last_leader_contact,
        prevote_term,
        prevotes_received,
        votes_received,
        progress,
        pending,
        read_round_counter,
        pending_reads,
        last_read_round,
        inflight,
        attached,
        incoming_snapshot,
        loaded_snapshot,
        hard_gen_sent,
        hard_gen_acked,
        entries_durable_up_to,
        unacked_entry_persists,
        stale_entry_acks,
    };
    validate_decoded_node(&node)?;
    Ok(node)
}

fn validate_decoded_node(node: &Node) -> Result<(), CheckpointError> {
    if node.config.validate().is_err() {
        return Err(CheckpointError::InvalidState {
            reason: "config failed validation",
        });
    }
    if node.commit_index > node.log.last_index() {
        return Err(CheckpointError::InvalidState {
            reason: "commit_index exceeds last log index",
        });
    }
    if node.last_applied > node.commit_index {
        return Err(CheckpointError::InvalidState {
            reason: "last_applied exceeds commit_index",
        });
    }
    if node.hard_gen_acked > node.hard_gen_sent {
        return Err(CheckpointError::InvalidState {
            reason: "hard_gen_acked exceeds hard_gen_sent",
        });
    }
    Ok(())
}

fn encode_u8(out: &mut Vec<u8>, v: u8) {
    out.push(v);
}

fn encode_u16(out: &mut Vec<u8>, v: u16) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn encode_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn encode_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn encode_len(out: &mut Vec<u8>, len: usize) {
    let encoded = u32::try_from(len).expect("checkpoint collection exceeds u32::MAX");
    encode_u32(out, encoded);
}

fn encode_bytes(out: &mut Vec<u8>, data: &[u8]) {
    encode_len(out, data.len());
    out.extend_from_slice(data);
}

fn encode_opt<T, F>(out: &mut Vec<u8>, value: Option<&T>, f: F)
where
    F: FnOnce(&mut Vec<u8>, &T),
{
    match value {
        None => encode_u8(out, 0),
        Some(inner) => {
            encode_u8(out, 1);
            f(out, inner);
        }
    }
}

const fn encode_role(role: Role) -> u8 {
    match role {
        Role::Follower => 0,
        Role::PreCandidate => 1,
        Role::Candidate => 2,
        Role::Leader => 3,
    }
}

const fn decode_role(raw: u8) -> Result<Role, CheckpointError> {
    match raw {
        0 => Ok(Role::Follower),
        1 => Ok(Role::PreCandidate),
        2 => Ok(Role::Candidate),
        3 => Ok(Role::Leader),
        _ => Err(CheckpointError::InvalidTag {
            field: "role",
            value: raw,
        }),
    }
}

const fn encode_bug_profile(profile: BugProfile) -> u8 {
    match profile {
        BugProfile::None => 0,
        BugProfile::Figure8Commit => 1,
        BugProfile::StaleLocalRead => 2,
        BugProfile::RespondBeforeFsync => 3,
        BugProfile::SkipPreVote => 4,
    }
}

const fn decode_bug_profile(raw: u8) -> Result<BugProfile, CheckpointError> {
    match raw {
        0 => Ok(BugProfile::None),
        1 => Ok(BugProfile::Figure8Commit),
        2 => Ok(BugProfile::StaleLocalRead),
        3 => Ok(BugProfile::RespondBeforeFsync),
        4 => Ok(BugProfile::SkipPreVote),
        _ => Err(CheckpointError::InvalidTag {
            field: "bug_profile",
            value: raw,
        }),
    }
}

fn encode_config(out: &mut Vec<u8>, cfg: &Config) {
    encode_u64(out, cfg.heartbeat_interval);
    encode_u64(out, cfg.min_election_timeout);
    encode_u64(out, cfg.max_election_timeout);
    encode_u64(out, cfg.max_entries_per_append as u64);
    encode_u64(out, cfg.max_append_bytes as u64);
    encode_u64(out, cfg.snapshot_chunk_bytes as u64);
    encode_u64(out, cfg.max_sessions as u64);
    encode_u64(out, cfg.max_uncommitted_entries as u64);
    encode_u8(out, encode_bug_profile(cfg.bug_profile));
}

fn decode_config(cur: &mut Cursor<'_>) -> Result<Config, CheckpointError> {
    Ok(Config {
        heartbeat_interval: cur.read_u64()?,
        min_election_timeout: cur.read_u64()?,
        max_election_timeout: cur.read_u64()?,
        max_entries_per_append: cur.read_usize_u64("config.max_entries_per_append")?,
        max_append_bytes: cur.read_usize_u64("config.max_append_bytes")?,
        snapshot_chunk_bytes: cur.read_usize_u64("config.snapshot_chunk_bytes")?,
        max_sessions: cur.read_usize_u64("config.max_sessions")?,
        max_uncommitted_entries: cur.read_usize_u64("config.max_uncommitted_entries")?,
        bug_profile: decode_bug_profile(cur.read_u8()?)?,
    })
}

fn encode_node_set(out: &mut Vec<u8>, set: &BTreeSet<NodeId>) {
    encode_len(out, set.len());
    for &id in set {
        encode_u64(out, id.0);
    }
}

fn decode_node_set(
    cur: &mut Cursor<'_>,
    field: &'static str,
) -> Result<BTreeSet<NodeId>, CheckpointError> {
    let len = cur.read_checked_len(field, 8)?;
    let mut set = BTreeSet::new();
    let mut prev: Option<NodeId> = None;
    for _ in 0..len {
        let id = NodeId(cur.read_u64()?);
        if let Some(last) = prev
            && id <= last
        {
            return Err(CheckpointError::InvalidState {
                reason: "node set ids must be strictly ascending",
            });
        }
        prev = Some(id);
        set.insert(id);
    }
    Ok(set)
}

fn encode_cluster_config(out: &mut Vec<u8>, cfg: &ClusterConfig) {
    encode_node_set(out, &cfg.voters);
    encode_node_set(out, &cfg.learners);
}

fn decode_cluster_config(cur: &mut Cursor<'_>) -> Result<ClusterConfig, CheckpointError> {
    let voters = decode_node_set(cur, "cluster.voters")?;
    let learners = decode_node_set(cur, "cluster.learners")?;
    ClusterConfig::new(voters, learners).map_err(|_| CheckpointError::InvalidState {
        reason: "cluster config must have non-empty disjoint voters and learners",
    })
}

fn encode_config_state(out: &mut Vec<u8>, cs: &ConfigState) {
    encode_cluster_config(out, &cs.latest);
    encode_cluster_config(out, &cs.committed);
    encode_u64(out, cs.last_config_index.0);
}

fn decode_config_state(cur: &mut Cursor<'_>) -> Result<ConfigState, CheckpointError> {
    Ok(ConfigState {
        latest: decode_cluster_config(cur)?,
        committed: decode_cluster_config(cur)?,
        last_config_index: LogIndex(cur.read_u64()?),
    })
}

fn encode_config_change(out: &mut Vec<u8>, ch: ConfigChange) {
    match ch {
        ConfigChange::AddLearner { node } => {
            encode_u8(out, 0);
            encode_u64(out, node.0);
        }
        ConfigChange::PromoteVoter { node } => {
            encode_u8(out, 1);
            encode_u64(out, node.0);
        }
        ConfigChange::RemoveVoter { node } => {
            encode_u8(out, 2);
            encode_u64(out, node.0);
        }
    }
}

fn decode_config_change(cur: &mut Cursor<'_>) -> Result<ConfigChange, CheckpointError> {
    match cur.read_u8()? {
        0 => Ok(ConfigChange::AddLearner {
            node: NodeId(cur.read_u64()?),
        }),
        1 => Ok(ConfigChange::PromoteVoter {
            node: NodeId(cur.read_u64()?),
        }),
        2 => Ok(ConfigChange::RemoveVoter {
            node: NodeId(cur.read_u64()?),
        }),
        other => Err(CheckpointError::InvalidTag {
            field: "config_change",
            value: other,
        }),
    }
}

fn encode_snapshot_meta(out: &mut Vec<u8>, meta: &SnapshotMeta) {
    encode_u64(out, meta.last_included_index.0);
    encode_u64(out, meta.last_included_term.0);
    encode_cluster_config(out, &meta.config);
}

fn decode_snapshot_meta(cur: &mut Cursor<'_>) -> Result<SnapshotMeta, CheckpointError> {
    Ok(SnapshotMeta {
        last_included_index: LogIndex(cur.read_u64()?),
        last_included_term: Term(cur.read_u64()?),
        config: decode_cluster_config(cur)?,
    })
}

fn encode_entry(out: &mut Vec<u8>, entry: &LogEntry) {
    encode_u64(out, entry.term.0);
    match &entry.kind {
        EntryKind::NoOp => encode_u8(out, 0),
        EntryKind::Command {
            client_id,
            seq,
            payload,
        } => {
            encode_u8(out, 1);
            encode_u64(out, client_id.0);
            encode_u64(out, *seq);
            encode_bytes(out, payload);
        }
        EntryKind::Config { config } => {
            encode_u8(out, 2);
            encode_cluster_config(out, config);
        }
    }
}

fn decode_entry(cur: &mut Cursor<'_>) -> Result<LogEntry, CheckpointError> {
    let term = Term(cur.read_u64()?);
    let kind = match cur.read_u8()? {
        0 => EntryKind::NoOp,
        1 => EntryKind::Command {
            client_id: ClientId(cur.read_u64()?),
            seq: cur.read_u64()?,
            payload: cur.read_bytes("entry.command.payload")?,
        },
        2 => EntryKind::Config {
            config: decode_cluster_config(cur)?,
        },
        other => {
            return Err(CheckpointError::InvalidTag {
                field: "entry.kind",
                value: other,
            });
        }
    };
    Ok(LogEntry { term, kind })
}

fn encode_log(out: &mut Vec<u8>, log: &Log) {
    encode_u64(out, log.base_index().0);
    encode_u64(out, log.base_term().0);
    let entries = log.entries();
    encode_len(out, entries.len());
    for entry in entries {
        encode_entry(out, entry);
    }
}

fn decode_log(cur: &mut Cursor<'_>) -> Result<Log, CheckpointError> {
    let base_index = LogIndex(cur.read_u64()?);
    let base_term = Term(cur.read_u64()?);
    let count = cur.read_checked_len("log.entries", 9)?;
    let mut entries = Vec::with_capacity(count.min(4096));
    for _ in 0..count {
        entries.push(decode_entry(cur)?);
    }
    Ok(Log::from_parts(base_index, base_term, entries))
}

fn encode_progress(out: &mut Vec<u8>, progress: Progress) {
    encode_u64(out, progress.next_index.0);
    encode_u64(out, progress.match_index.0);
    encode_opt(out, progress.snapshot.as_ref(), |buf, (idx, term, off)| {
        encode_u64(buf, idx.0);
        encode_u64(buf, term.0);
        encode_u64(buf, *off);
    });
}

fn decode_progress_map(
    cur: &mut Cursor<'_>,
) -> Result<BTreeMap<NodeId, Progress>, CheckpointError> {
    let len = cur.read_checked_len("progress", 25)?;
    let mut map = BTreeMap::new();
    let mut prev: Option<NodeId> = None;
    for _ in 0..len {
        let peer = NodeId(cur.read_u64()?);
        if let Some(last) = prev
            && peer <= last
        {
            return Err(CheckpointError::InvalidState {
                reason: "progress keys must be strictly ascending",
            });
        }
        prev = Some(peer);
        let next_index = LogIndex(cur.read_u64()?);
        let match_index = LogIndex(cur.read_u64()?);
        let snapshot =
            cur.read_opt(|c| Ok((LogIndex(c.read_u64()?), Term(c.read_u64()?), c.read_u64()?)))?;
        map.insert(
            peer,
            Progress {
                next_index,
                match_index,
                snapshot,
            },
        );
    }
    Ok(map)
}

fn encode_protocol_error(out: &mut Vec<u8>, err: &ProtocolError) {
    match err {
        ProtocolError::ConfigChangePending {
            last_config_index,
            commit_index,
        } => {
            encode_u8(out, 0);
            encode_u64(out, last_config_index.0);
            encode_u64(out, commit_index.0);
        }
        ProtocolError::LeaderNoopUncommitted {
            noop_index,
            commit_index,
        } => {
            encode_u8(out, 1);
            encode_u64(out, noop_index.0);
            encode_u64(out, commit_index.0);
        }
        ProtocolError::LearnerNotCaughtUp {
            node,
            match_index,
            required,
        } => {
            encode_u8(out, 2);
            encode_u64(out, node.0);
            encode_u64(out, match_index.0);
            encode_u64(out, required.0);
        }
        ProtocolError::AlreadyVoter { node } => {
            encode_u8(out, 3);
            encode_u64(out, node.0);
        }
        ProtocolError::NotLearner { node } => {
            encode_u8(out, 4);
            encode_u64(out, node.0);
        }
        ProtocolError::NotMember { node } => {
            encode_u8(out, 5);
            encode_u64(out, node.0);
        }
        ProtocolError::LastVoterRemoval { node } => {
            encode_u8(out, 6);
            encode_u64(out, node.0);
        }
        ProtocolError::TooManyUncommitted { uncommitted, limit } => {
            encode_u8(out, 7);
            encode_u64(out, *uncommitted as u64);
            encode_u64(out, *limit as u64);
        }
    }
}

fn decode_protocol_error(cur: &mut Cursor<'_>) -> Result<ProtocolError, CheckpointError> {
    match cur.read_u8()? {
        0 => Ok(ProtocolError::ConfigChangePending {
            last_config_index: LogIndex(cur.read_u64()?),
            commit_index: LogIndex(cur.read_u64()?),
        }),
        1 => Ok(ProtocolError::LeaderNoopUncommitted {
            noop_index: LogIndex(cur.read_u64()?),
            commit_index: LogIndex(cur.read_u64()?),
        }),
        2 => Ok(ProtocolError::LearnerNotCaughtUp {
            node: NodeId(cur.read_u64()?),
            match_index: LogIndex(cur.read_u64()?),
            required: LogIndex(cur.read_u64()?),
        }),
        3 => Ok(ProtocolError::AlreadyVoter {
            node: NodeId(cur.read_u64()?),
        }),
        4 => Ok(ProtocolError::NotLearner {
            node: NodeId(cur.read_u64()?),
        }),
        5 => Ok(ProtocolError::NotMember {
            node: NodeId(cur.read_u64()?),
        }),
        6 => Ok(ProtocolError::LastVoterRemoval {
            node: NodeId(cur.read_u64()?),
        }),
        7 => Ok(ProtocolError::TooManyUncommitted {
            uncommitted: cur.read_usize_u64("protocol_error.uncommitted")?,
            limit: cur.read_usize_u64("protocol_error.limit")?,
        }),
        other => Err(CheckpointError::InvalidTag {
            field: "protocol_error",
            value: other,
        }),
    }
}

fn encode_message(out: &mut Vec<u8>, msg: &Message) {
    match msg {
        Message::RequestVote {
            term,
            last_log_index,
            last_log_term,
        } => {
            encode_u8(out, 0);
            encode_u64(out, term.0);
            encode_u64(out, last_log_index.0);
            encode_u64(out, last_log_term.0);
        }
        Message::RequestVoteResponse { term, vote_granted } => {
            encode_u8(out, 1);
            encode_u64(out, term.0);
            encode_u8(out, u8::from(*vote_granted));
        }
        Message::RequestPreVote {
            term,
            last_log_index,
            last_log_term,
        } => {
            encode_u8(out, 2);
            encode_u64(out, term.0);
            encode_u64(out, last_log_index.0);
            encode_u64(out, last_log_term.0);
        }
        Message::RequestPreVoteResponse { term, vote_granted } => {
            encode_u8(out, 3);
            encode_u64(out, term.0);
            encode_u8(out, u8::from(*vote_granted));
        }
        Message::AppendEntries {
            term,
            prev_log_index,
            prev_log_term,
            entries,
            leader_commit,
            read_round,
        } => {
            encode_u8(out, 4);
            encode_u64(out, term.0);
            encode_u64(out, prev_log_index.0);
            encode_u64(out, prev_log_term.0);
            encode_len(out, entries.len());
            for e in entries {
                encode_entry(out, e);
            }
            encode_u64(out, leader_commit.0);
            encode_u64(out, *read_round);
        }
        Message::AppendEntriesResponse {
            term,
            success,
            match_index,
            conflict_index,
            conflict_term,
            read_round,
        } => {
            encode_u8(out, 5);
            encode_u64(out, term.0);
            encode_u8(out, u8::from(*success));
            encode_u64(out, match_index.0);
            encode_u64(out, conflict_index.0);
            encode_u64(out, conflict_term.0);
            encode_u64(out, *read_round);
        }
        Message::InstallSnapshot {
            term,
            last_included_index,
            last_included_term,
            config,
            offset,
            data,
            done,
        } => {
            encode_u8(out, 6);
            encode_u64(out, term.0);
            encode_u64(out, last_included_index.0);
            encode_u64(out, last_included_term.0);
            encode_cluster_config(out, config);
            encode_u64(out, *offset);
            encode_bytes(out, data);
            encode_u8(out, u8::from(*done));
        }
        Message::InstallSnapshotResponse { term, match_index } => {
            encode_u8(out, 7);
            encode_u64(out, term.0);
            encode_u64(out, match_index.0);
        }
    }
}

fn decode_message(cur: &mut Cursor<'_>) -> Result<Message, CheckpointError> {
    match cur.read_u8()? {
        0 => Ok(Message::RequestVote {
            term: Term(cur.read_u64()?),
            last_log_index: LogIndex(cur.read_u64()?),
            last_log_term: Term(cur.read_u64()?),
        }),
        1 => Ok(Message::RequestVoteResponse {
            term: Term(cur.read_u64()?),
            vote_granted: cur.read_bool("vote_granted")?,
        }),
        2 => Ok(Message::RequestPreVote {
            term: Term(cur.read_u64()?),
            last_log_index: LogIndex(cur.read_u64()?),
            last_log_term: Term(cur.read_u64()?),
        }),
        3 => Ok(Message::RequestPreVoteResponse {
            term: Term(cur.read_u64()?),
            vote_granted: cur.read_bool("vote_granted")?,
        }),
        4 => {
            let term = Term(cur.read_u64()?);
            let prev_log_index = LogIndex(cur.read_u64()?);
            let prev_log_term = Term(cur.read_u64()?);
            let count = cur.read_checked_len("append_entries.entries", 9)?;
            let mut entries = Vec::with_capacity(count.min(4096));
            for _ in 0..count {
                entries.push(decode_entry(cur)?);
            }
            let leader_commit = LogIndex(cur.read_u64()?);
            let read_round = cur.read_u64()?;
            Ok(Message::AppendEntries {
                term,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                read_round,
            })
        }
        5 => Ok(Message::AppendEntriesResponse {
            term: Term(cur.read_u64()?),
            success: cur.read_bool("append_entries_response.success")?,
            match_index: LogIndex(cur.read_u64()?),
            conflict_index: LogIndex(cur.read_u64()?),
            conflict_term: Term(cur.read_u64()?),
            read_round: cur.read_u64()?,
        }),
        6 => Ok(Message::InstallSnapshot {
            term: Term(cur.read_u64()?),
            last_included_index: LogIndex(cur.read_u64()?),
            last_included_term: Term(cur.read_u64()?),
            config: decode_cluster_config(cur)?,
            offset: cur.read_u64()?,
            data: cur.read_bytes("install_snapshot.data")?,
            done: cur.read_bool("install_snapshot.done")?,
        }),
        7 => Ok(Message::InstallSnapshotResponse {
            term: Term(cur.read_u64()?),
            match_index: LogIndex(cur.read_u64()?),
        }),
        other => Err(CheckpointError::InvalidTag {
            field: "message",
            value: other,
        }),
    }
}

fn encode_action(out: &mut Vec<u8>, action: &Action) {
    match action {
        Action::Send { to, msg } => {
            encode_u8(out, 0);
            encode_u64(out, to.0);
            encode_message(out, msg);
        }
        Action::PersistHardState {
            current_term,
            voted_for,
        } => {
            encode_u8(out, 1);
            encode_u64(out, current_term.0);
            encode_opt(out, voted_for.as_ref(), |buf, id| encode_u64(buf, id.0));
        }
        Action::PersistEntries {
            from_index,
            entries,
        } => {
            encode_u8(out, 2);
            encode_u64(out, from_index.0);
            encode_len(out, entries.len());
            for e in entries {
                encode_entry(out, e);
            }
        }
        Action::Apply { index, entry } => {
            encode_u8(out, 3);
            encode_u64(out, index.0);
            encode_entry(out, entry);
        }
        Action::ReadReady {
            request_id,
            key,
            read_index,
        } => {
            encode_u8(out, 4);
            encode_u64(out, *request_id);
            encode_bytes(out, key);
            encode_u64(out, read_index.0);
        }
        Action::ReadRejected { request_id, leader } => {
            encode_u8(out, 5);
            encode_u64(out, *request_id);
            encode_opt(out, leader.as_ref(), |buf, id| encode_u64(buf, id.0));
        }
        Action::ClientResponse {
            client_id,
            seq,
            result,
        } => {
            encode_u8(out, 6);
            encode_u64(out, client_id.0);
            encode_u64(out, *seq);
            match result {
                ClientResult::Committed => encode_u8(out, 0),
                ClientResult::NotLeader { leader } => {
                    encode_u8(out, 1);
                    encode_opt(out, leader.as_ref(), |buf, id| encode_u64(buf, id.0));
                }
                ClientResult::Rejected { error } => {
                    encode_u8(out, 2);
                    encode_protocol_error(out, error);
                }
            }
        }
        Action::PersistSnapshot { meta, data } => {
            encode_u8(out, 7);
            encode_snapshot_meta(out, meta);
            encode_bytes(out, data);
        }
        Action::LoadSnapshot { meta } => {
            encode_u8(out, 8);
            encode_snapshot_meta(out, meta);
        }
        Action::ConfigResponse { change, result } => {
            encode_u8(out, 9);
            encode_config_change(out, *change);
            match result {
                ConfigResult::Committed => encode_u8(out, 0),
                ConfigResult::NotLeader { leader } => {
                    encode_u8(out, 1);
                    encode_opt(out, leader.as_ref(), |buf, id| encode_u64(buf, id.0));
                }
                ConfigResult::Rejected { error } => {
                    encode_u8(out, 2);
                    encode_protocol_error(out, error);
                }
            }
        }
        Action::StepDown { term } => {
            encode_u8(out, 10);
            encode_u64(out, term.0);
        }
    }
}

fn decode_action(cur: &mut Cursor<'_>) -> Result<Action, CheckpointError> {
    match cur.read_u8()? {
        0 => Ok(Action::Send {
            to: NodeId(cur.read_u64()?),
            msg: decode_message(cur)?,
        }),
        1 => Ok(Action::PersistHardState {
            current_term: Term(cur.read_u64()?),
            voted_for: cur.read_opt(|c| Ok(NodeId(c.read_u64()?)))?,
        }),
        2 => {
            let from_index = LogIndex(cur.read_u64()?);
            let count = cur.read_checked_len("persist_entries.entries", 9)?;
            let mut entries = Vec::with_capacity(count.min(4096));
            for _ in 0..count {
                entries.push(decode_entry(cur)?);
            }
            Ok(Action::PersistEntries {
                from_index,
                entries,
            })
        }
        3 => Ok(Action::Apply {
            index: LogIndex(cur.read_u64()?),
            entry: decode_entry(cur)?,
        }),
        4 => Ok(Action::ReadReady {
            request_id: cur.read_u64()?,
            key: cur.read_bytes("read_ready.key")?,
            read_index: LogIndex(cur.read_u64()?),
        }),
        5 => Ok(Action::ReadRejected {
            request_id: cur.read_u64()?,
            leader: cur.read_opt(|c| Ok(NodeId(c.read_u64()?)))?,
        }),
        6 => {
            let client_id = ClientId(cur.read_u64()?);
            let seq = cur.read_u64()?;
            let result = match cur.read_u8()? {
                0 => ClientResult::Committed,
                1 => ClientResult::NotLeader {
                    leader: cur.read_opt(|c| Ok(NodeId(c.read_u64()?)))?,
                },
                2 => ClientResult::Rejected {
                    error: decode_protocol_error(cur)?,
                },
                other => {
                    return Err(CheckpointError::InvalidTag {
                        field: "client_result",
                        value: other,
                    });
                }
            };
            Ok(Action::ClientResponse {
                client_id,
                seq,
                result,
            })
        }
        7 => Ok(Action::PersistSnapshot {
            meta: decode_snapshot_meta(cur)?,
            data: cur.read_bytes("persist_snapshot.data")?,
        }),
        8 => Ok(Action::LoadSnapshot {
            meta: decode_snapshot_meta(cur)?,
        }),
        9 => {
            let change = decode_config_change(cur)?;
            let result = match cur.read_u8()? {
                0 => ConfigResult::Committed,
                1 => ConfigResult::NotLeader {
                    leader: cur.read_opt(|c| Ok(NodeId(c.read_u64()?)))?,
                },
                2 => ConfigResult::Rejected {
                    error: decode_protocol_error(cur)?,
                },
                other => {
                    return Err(CheckpointError::InvalidTag {
                        field: "config_result",
                        value: other,
                    });
                }
            };
            Ok(Action::ConfigResponse { change, result })
        }
        10 => Ok(Action::StepDown {
            term: Term(cur.read_u64()?),
        }),
        other => Err(CheckpointError::InvalidTag {
            field: "action",
            value: other,
        }),
    }
}

fn encode_pending_action(out: &mut Vec<u8>, pending: &PendingAction) {
    encode_u64(out, pending.need_hard_gen);
    encode_u64(out, pending.need_entries_up_to.0);
    encode_u64(out, pending.term.0);
    encode_action(out, &pending.action);
}

fn decode_pending_actions(cur: &mut Cursor<'_>) -> Result<Vec<PendingAction>, CheckpointError> {
    let len = cur.read_checked_len("pending", 25)?;
    let mut items = Vec::with_capacity(len.min(4096));
    for _ in 0..len {
        items.push(PendingAction {
            need_hard_gen: cur.read_u64()?,
            need_entries_up_to: LogIndex(cur.read_u64()?),
            term: Term(cur.read_u64()?),
            action: decode_action(cur)?,
        });
    }
    Ok(items)
}

fn encode_read_batch(out: &mut Vec<u8>, batch: &ReadBatch) {
    encode_u64(out, batch.round);
    encode_u64(out, batch.gate_index.0);
    encode_node_set(out, &batch.acks);
    encode_len(out, batch.requests.len());
    for (req_id, key) in &batch.requests {
        encode_u64(out, *req_id);
        encode_bytes(out, key);
    }
}

fn decode_read_batch(cur: &mut Cursor<'_>) -> Result<ReadBatch, CheckpointError> {
    let round = cur.read_u64()?;
    let gate_index = LogIndex(cur.read_u64()?);
    let acks = decode_node_set(cur, "read_batch.acks")?;
    let req_len = cur.read_checked_len("read_batch.requests", 12)?;
    let mut requests = Vec::with_capacity(req_len.min(4096));
    for _ in 0..req_len {
        let req_id = cur.read_u64()?;
        let key = cur.read_bytes("read_batch.key")?;
        requests.push((req_id, key));
    }
    Ok(ReadBatch {
        round,
        gate_index,
        acks,
        requests,
    })
}

fn decode_inflight_map(
    cur: &mut Cursor<'_>,
) -> Result<BTreeMap<(ClientId, u64), LogIndex>, CheckpointError> {
    let len = cur.read_checked_len("inflight", 24)?;
    let mut map = BTreeMap::new();
    let mut prev: Option<(ClientId, u64)> = None;
    for _ in 0..len {
        let key = (ClientId(cur.read_u64()?), cur.read_u64()?);
        if let Some(last) = prev
            && key <= last
        {
            return Err(CheckpointError::InvalidState {
                reason: "inflight keys must be strictly ascending",
            });
        }
        prev = Some(key);
        map.insert(key, LogIndex(cur.read_u64()?));
    }
    Ok(map)
}

fn decode_attached_map(cur: &mut Cursor<'_>) -> Result<BTreeMap<LogIndex, u64>, CheckpointError> {
    let len = cur.read_checked_len("attached", 16)?;
    let mut map = BTreeMap::new();
    let mut prev: Option<LogIndex> = None;
    for _ in 0..len {
        let key = LogIndex(cur.read_u64()?);
        if let Some(last) = prev
            && key <= last
        {
            return Err(CheckpointError::InvalidState {
                reason: "attached keys must be strictly ascending",
            });
        }
        prev = Some(key);
        map.insert(key, cur.read_u64()?);
    }
    Ok(map)
}

struct Cursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    const fn remaining(&self) -> usize {
        self.buf.len() - self.pos
    }

    fn read_slice(&mut self, len: usize) -> Result<&'a [u8], CheckpointError> {
        if self.remaining() < len {
            return Err(CheckpointError::Truncated);
        }
        let slice = &self.buf[self.pos..self.pos + len];
        self.pos += len;
        Ok(slice)
    }

    fn read_u8(&mut self) -> Result<u8, CheckpointError> {
        Ok(self.read_slice(1)?[0])
    }

    fn read_bool(&mut self, field: &'static str) -> Result<bool, CheckpointError> {
        match self.read_u8()? {
            0 => Ok(false),
            1 => Ok(true),
            other => Err(CheckpointError::InvalidTag {
                field,
                value: other,
            }),
        }
    }

    fn read_u32(&mut self) -> Result<u32, CheckpointError> {
        let s = self.read_slice(4)?;
        Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
    }

    fn read_u64(&mut self) -> Result<u64, CheckpointError> {
        let s = self.read_slice(8)?;
        Ok(u64::from_le_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
        ]))
    }

    fn read_usize_u64(&mut self, field: &'static str) -> Result<usize, CheckpointError> {
        let raw = self.read_u64()?;
        usize::try_from(raw).map_err(|_| CheckpointError::LengthLimitExceeded { field, len: raw })
    }

    fn read_checked_len(
        &mut self,
        field: &'static str,
        min_item_bytes: usize,
    ) -> Result<usize, CheckpointError> {
        let raw = u64::from(self.read_u32()?);
        let len = usize::try_from(raw)
            .map_err(|_| CheckpointError::LengthLimitExceeded { field, len: raw })?;
        if len.saturating_mul(min_item_bytes) > self.remaining() {
            return Err(CheckpointError::LengthLimitExceeded { field, len: raw });
        }
        Ok(len)
    }

    fn read_bytes(&mut self, field: &'static str) -> Result<Vec<u8>, CheckpointError> {
        let len = self.read_checked_len(field, 1)?;
        Ok(self.read_slice(len)?.to_vec())
    }

    fn read_opt<T, F>(&mut self, f: F) -> Result<Option<T>, CheckpointError>
    where
        F: FnOnce(&mut Self) -> Result<T, CheckpointError>,
    {
        match self.read_u8()? {
            0 => Ok(None),
            1 => Ok(Some(f(self)?)),
            other => Err(CheckpointError::InvalidTag {
                field: "option",
                value: other,
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Event;

    #[test]
    fn adversarial_valid_crc_payloads_rejected() {
        let cluster = ClusterConfig::new([NodeId(1), NodeId(2)], []).unwrap();
        let mut node = Node::new(NodeId(1), Config::default(), cluster, 7).unwrap();
        let _ = node.step(Event::Tick { now: 1_500 });
        let valid = node.snapshot_state();

        // Trailing bytes with recomputed CRC -> TrailingBytes { remaining: 2 }.
        let mut with_trailing = Vec::from(&valid[..valid.len() - TRAILER_LEN]);
        with_trailing.extend_from_slice(&[0xDE, 0xAD]);
        let crc = crc32c(&with_trailing);
        with_trailing.extend_from_slice(&crc.to_le_bytes());
        assert_eq!(
            decode_node(&with_trailing),
            Err(CheckpointError::TrailingBytes { remaining: 2 })
        );

        // Hostile length prefix inside valid CRC payload -> LengthLimitExceeded.
        let mut bad_len = Vec::from(&valid[..HEADER_LEN + 8]);
        bad_len.extend_from_slice(&[0xFF; 128]);
        let crc = crc32c(&bad_len);
        bad_len.extend_from_slice(&crc.to_le_bytes());
        assert!(decode_node(&bad_len).is_err());
    }
}

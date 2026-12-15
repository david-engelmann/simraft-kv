<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/david-engelmann/simraft-kv/main/docs/media/simraft-lockup-dark.svg">
    <img alt="simraft-kv" src="https://raw.githubusercontent.com/david-engelmann/simraft-kv/main/docs/media/simraft-lockup-light.svg" height="58">
  </picture>
  <p><strong>Sans-I/O Raft consensus core, single-seed chaos &amp; linearizability simulator, and durable TCP key-value cluster in Rust.</strong></p>
  <p>
    <a href="https://github.com/david-engelmann/simraft-kv/actions/workflows/ci.yml"><img src="https://github.com/david-engelmann/simraft-kv/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
    <a href="https://crates.io/crates/simraft-core"><img src="https://img.shields.io/crates/v/simraft-core?label=simraft-core" alt="simraft-core on crates.io"></a>
    <a href="https://crates.io/crates/simraft-node"><img src="https://img.shields.io/crates/v/simraft-node?label=simraft-node" alt="simraft-node on crates.io"></a>
    <a href="https://pypi.org/project/simraft-kv/"><img src="https://img.shields.io/pypi/v/simraft-kv?label=pypi%20simraft-kv" alt="simraft-kv on PyPI"></a>
    <a href="https://docs.rs/simraft-core"><img src="https://img.shields.io/docsrs/simraft-core?label=docs.rs" alt="docs.rs"></a>
    <a href="https://github.com/david-engelmann/simraft-kv/blob/main/LICENSE-MIT"><img src="https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue" alt="MIT OR Apache-2.0"></a>
  </p>
  <p>
    <a href="https://david-engelmann.github.io/simraft-kv/">Documentation Book</a> ·
    <a href="https://david-engelmann.github.io/simraft-kv/playground/index.html">Live WASM Playground</a> ·
    <a href="https://github.com/david-engelmann/simraft-kv/blob/main/docs/ARCHITECTURE.md">Architecture</a> ·
    <a href="https://github.com/david-engelmann/simraft-kv/blob/main/docs/INVARIANTS.md">Invariants</a> ·
    <a href="https://github.com/david-engelmann/simraft-kv/blob/main/docs/COMPARISON.md">Comparison</a> ·
    <a href="https://github.com/david-engelmann/simraft-kv/blob/main/docs/FAQ.md">FAQ</a> ·
    <a href="https://github.com/david-engelmann/simraft-kv/tree/main/examples">Examples</a>
  </p>
</div>

<p align="center">
  <img src="https://raw.githubusercontent.com/david-engelmann/simraft-kv/main/docs/media/money-shot.gif" alt="simraft-kv five-node chaos partition sweep, per-event safety oracles, Wing and Gong linearizability verdict, and live TCP cluster" width="880">
</p>

`simraft-kv` keeps consensus state transitions strictly separate from sockets, files, threads, and clocks. Every state transition in `simraft-core` is a pure function `Node::step(&mut self, Event) -> Vec<Action>` over the Rust standard library (`#![forbid(unsafe_code)]`, zero external crates). That boundary lets one deterministic simulator (`simraft-sim`) step hostile five-node fault histories at thousands of virtual ticks per second on one thread while the production TCP daemon (`simraft-node`) runs the exact same core and `"SRKV"` wire codec across OS processes.

## A 30-second run from a clone

```sh
git clone https://github.com/david-engelmann/simraft-kv.git
cd simraft-kv
cargo run --locked -q -p simraft-sim --bin simraft-sim -- --seed 912 --seeds 3 --chaos
```

The first build compiles the workspace, and the three seeds then finish in a few seconds. The run prints one line per seed.

```text
seed=912 completed=true converged=true leader_converged=true ticks=9292 verdict=Linearizable digest=c8a282578b8f0c97569595cff000063cfa6dfd8f23fc41c6be10f4994bde7095 passed=true
seed=913 completed=true converged=true leader_converged=true ticks=8004 verdict=Linearizable digest=54350426b66c3750463e26e0c01d215312c66682ad904969d4ee30b874ff4a5f passed=true
seed=914 completed=true converged=true leader_converged=true ticks=8008 verdict=Linearizable digest=e79d0ee9e8fb2b5048f0c063b9e6c6b45af22e0fe9b9e9c74c7ef3178512f556 passed=true
```

Each line is one seeded three-node run under the chaos fault profile. `passed=true` means the run completed, every node converged on one log, state and stable leader, no safety oracle fired, and the recorded client history checked linearizable. Running the same seed again prints the same `digest`, so any failing seed replays exactly.

## Scope

| In scope | Out of scope |
| --- | --- |
| Leader election with Pre-Vote and leader recency checks | Byzantine fault tolerance |
| Log replication with fast conflict backup and Figure 8 commitment | Joint consensus membership changes (one server at a time only) |
| Clock-free linearizable reads through `ReadIndex` | Clock-bound leader leases and stale reads |
| Client session deduplication on `(client_id, seq)` | Built-in TLS or peer authentication (run behind a tunnel or mesh) |
| Snapshots with chunked `InstallSnapshot` transfer | A multi-threaded consensus core |
| Seeded chaos simulation with per-event safety oracles and a linearizability check | |
| A durable TCP node server and client CLI, plus a Python SDK | |

The full statement lives in [`docs/ARCHITECTURE.md`](https://github.com/david-engelmann/simraft-kv/blob/main/docs/ARCHITECTURE.md).

---

## One Pure State Machine, Two Drivers

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/david-engelmann/simraft-kv/main/docs/media/dual-driver-chaos-dark.svg">
    <img alt="How simraft-sim and simraft-node both drive the identical std-only simraft-core, simraft-kv, and simraft-wire crates, plus recorded latency and chaos baselines" src="https://raw.githubusercontent.com/david-engelmann/simraft-kv/main/docs/media/dual-driver-chaos-light.svg" width="920">
  </picture>
</p>

Embedding `simraft-core` requires no async runtime or trait hierarchy. Your driver owns transport, timers, and disk flushes, feeding `Event` values in and executing returned `Action` values in order:

```rust
use simraft_core::{Action, ClusterConfig, Config, Event, LogIndex, Node, NodeId, PersistKind};

let cluster = ClusterConfig::new([NodeId(1), NodeId(2), NodeId(3)], [])?;
let mut node = Node::new(NodeId(1), Config::default(), cluster, 42)?;

for action in node.step(Event::Tick { now: 320 }) {
    match action {
        Action::PersistHardState { current_term, voted_for } => {
            // fsync HardState to durable storage, then acknowledge:
            let _ = (current_term, voted_for);
            let _follow_up = node.step(Event::Persisted {
                kind: PersistKind::HardState,
                up_to_index: LogIndex::ZERO,
            });
        }
        Action::PersistEntries { from_index, entries } => { /* fsync log batch, step Persisted */ let _ = (from_index, entries); }
        Action::Send { to, msg } => { /* encode via simraft_wire::encode_frame and transmit */ let _ = (to, msg); }
        Action::Apply { index, entry } => { /* apply committed entry to KvStateMachine */ let _ = (index, entry); }
        Action::ReadReady { request_id, key, read_index } => { /* serve linearizable read */ let _ = (request_id, key, read_index); }
        _ => {}
    }
}
```

See [`simraft-core/examples/embed.rs`](https://github.com/david-engelmann/simraft-kv/blob/main/simraft-core/examples/embed.rs) (`cargo run -p simraft-core --example embed`) for a self-contained three-node driver in one Rust file.

---

## Durability-Gated Quorum & Clock-Free `ReadIndex`

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/david-engelmann/simraft-kv/main/docs/media/step-quorum-timeline-dark.svg">
    <img alt="Space-time protocol sequence inside simraft-core::Node::step showing durability-gated quorum commitment (T-02, S-06) and clock-free ReadIndex reads (R-01..R-04) across a partitioned 3-node cluster" src="https://raw.githubusercontent.com/david-engelmann/simraft-kv/main/docs/media/step-quorum-timeline-light.svg" width="920">
  </picture>
</p>

`simraft-core` enforces durability and linearizability inside the state machine rather than trusting outer runtime conventions:

1. **Durability watermarks (`T-02`, `B-02`, `R-06`).** A node withholds vote grants, `AppendEntries` acknowledgments, held leader replication batches, single-voter commits, and `ReadReady` notifications until matching `PersistHardState` and `PersistEntries` actions are acknowledged via `Event::Persisted`. Multiple proposals arriving while a flush is in flight coalesce into one outbound batch per follower (`B-02`).
2. **Pre-Vote with leader recency (`T-03..T-05`).** Election timeouts enter `PreCandidate` first without incrementing persistent `current_term`, and voters reject pre-votes while hearing from a current-term leader within `min_election_timeout`, preventing partitioned nodes from disrupting healthy quorums on rejoin.
3. **Figure 8 & verified-prefix follower commits (`S-05`, `S-06`, `S-08`).** Leaders count quorum replication strictly on `current_term` entries, followers emit per-term fast-backup hints `(conflict_index, conflict_term)` on mismatches, and follower `commit_index` advances only up to `min(leader_commit, prev_log_index + entries.len())` so an empty heartbeat never commits unverified divergent entries.
4. **Clock-free linearizable reads (`R-01..R-04`).** `Event::ReadIndex` uses zero wall-clock or virtual-clock leader leases: the leader waits for its current-term `NoOp` if needed, records `read_index = commit_index`, confirms quorum leadership via a monotonic `read_round` heartbeat exchange (zero log writes, `L-01`), and emits `Action::ReadReady` once `last_applied >= read_index`.
5. **Single-server membership & SHA-256 snapshots (`M-01..M-05`, `N-01..N-08`).** Supports `AddLearner`, `PromoteVoter` (gated on `match_index >= commit_index`), and `RemoveVoter` one server at a time, plus chunked `InstallSnapshot` transfer verified against FIPS 180-4 SHA-256 (`"simraft-kv/snapshot/v1"`).

---

## Chaos Simulation, Single-Seed Replay, and Live TCP Cluster

### Install

```sh
# Prebuilt Linux / macOS binaries (simraft-node + simraft-sim) verified against SHA256SUMS
curl -fsSL https://raw.githubusercontent.com/david-engelmann/simraft-kv/main/install.sh | sh

# Prebuilt Windows archive in PowerShell, verified against SHA256SUMS
irm https://raw.githubusercontent.com/david-engelmann/simraft-kv/main/install.ps1 | iex

# Python 3.10+ SDK + bundled binaries
pip install simraft-kv

# Cargo / cargo-binstall
cargo install simraft-node simraft-sim
```

### Run a deterministic `--chaos` sweep and prove bug detection

`simraft-sim --chaos` injects seeded packet drops/duplicates, variable latency, `15` per mille `"SRKV"` frame bit-flips, crashes that wipe volatile un-fsynced `SimDisk` state, fsync jitter, per-node clock skew and jumps, and asymmetric directed partitions, checking `S-01..S-05` after every event and running a memoized per-key Wing and Gong linearizability check (`R-05`) after bounded healing (`H-02`):

```sh
# Run 20 chaos seeds and emit one JSON verdict line per seed
simraft-sim --seed 912 --seeds 20 --chaos --json

# Prove the detector catches real Raft bugs on the exact same seed:
simraft-sim --seed 30 --chaos --json                              # exit 0: passed=true, linearizable
simraft-sim --seed 30 --chaos --inject-bug stale-local-read --json # exit 1: verdict=not_linearizable
simraft-sim --seed 30 --chaos --inject-bug stale-local-read --shrink --json # shrinks failing horizon, faults, and partitions
simraft-sim --seed 35 --chaos --inject-bug respond-before-fsync --json # exit 1: safety oracle failure

# Replay a single seed byte-for-byte with full event trace output or HTML swimlane
simraft-sim --seed 912 --seeds 1 --chaos --trace --trace-html seed-912.html
```

Or run the identical Rust chaos simulator, safety oracles, and Wing & Gong linearizability checker live in your browser on the [interactive WASM playground](https://david-engelmann.github.io/simraft-kv/playground/index.html).

### Operate a three-node localhost TCP cluster

```sh
simraft-node serve --id 1 --data-dir /tmp/sr-1 \
  --member 1@127.0.0.1:7001 --member 2@127.0.0.1:7002 --member 3@127.0.0.1:7003 &
simraft-node serve --id 2 --data-dir /tmp/sr-2 \
  --member 1@127.0.0.1:7001 --member 2@127.0.0.1:7002 --member 3@127.0.0.1:7003 &
simraft-node serve --id 3 --data-dir /tmp/sr-3 \
  --member 1@127.0.0.1:7001 --member 2@127.0.0.1:7002 --member 3@127.0.0.1:7003 &

simraft-node client --server 127.0.0.1:7001 put config/epoch 7
simraft-node client --server 127.0.0.1:7002 get config/epoch   # follower redirect -> linearizable ReadIndex read
simraft-node client --server 127.0.0.1:7002 cas config/epoch 8 --expected 7 # atomic compare-and-swap (exit 0 swapped, 1 mismatch)
simraft-node client --server 127.0.0.1:7003 delete config/epoch
simraft-node client --server 127.0.0.1:7002 status            # direct member inspection (no redirect)
```

The first three calls print these outputs (followed by `status`, which prints the contacted member's JSON `Node::stats` snapshot):

```text
ok
7
ok
```

Each `serve` process feeds its core one tick every 50 wall-clock milliseconds by default. Pass `--tick-ms <N>` to `serve` to change that interval. Running the same block with `--tick-ms 20` added to all three `serve` lines prints the same output.

### Drive both from Python (`simraft_kv`)

```python
import simraft_kv

sweep = simraft_kv.simulate(seed=912, seeds=5, chaos=True)
assert sweep.all_passed

with simraft_kv.SimRaftClient(
    ["127.0.0.1:7001", "127.0.0.1:7002", "127.0.0.1:7003"],
    timeout=10.0,
) as client:
    client.put("task/owner", "worker-1")
    assert client.cas_text("task/owner", "worker-2", expected="worker-1")
    assert client.get_text("task/owner") == "worker-2"  # keep-alive TCP + (client_id, seq) dedup

shrunk = simraft_kv.shrink(seed=30, chaos=True, inject_bug="stale-local-read")
assert shrunk is not None and shrunk.minimal_ticks < shrunk.original_ticks
```

---

## Measured Baselines, Wire Schemas, and Crates

Recorded Criterion and counting-allocator baselines (`simraft-core/benches/step_allocations.rs`, `L-01..L-04`):

| Path | Median / Budget | Notes |
| --- | --- | --- |
| Direct 3-node proposal + durability + commit round | `1.50 us` (~`668k` rounds/s) | In-memory `Node::step` loop across 3 voter instances. |
| Follower 1-entry `AppendEntries` step | `76 ns` (`4` heap allocs) | Includes log append, `PersistEntries`, and response framing. |
| `Idle Event::Tick` step | `0` heap allocations | Enforced by thread-local counting allocator gate (`L-03`; election-timeout `Tick <= 4`). |
| Scheduled CI chaos campaign | `100,000` seeds / week | `.github/workflows/weekly-sweep.yml` across `--chaos` fault matrix. |

All wire and disk records use fixed little-endian headers, a `16 MiB` defensive payload ceiling (`E-01`), and explicit checksum domain tags (`"SRKV/frame/v1"`, `"SRKV/hard/v1"`, `"SRKV/log/v1"`, `"SRKV/snap/v1"`, `"simraft-kv/snapshot/v1"`).

| Crate | External runtime deps | Role |
| --- | --- | --- |
| [`simraft-core`](https://github.com/david-engelmann/simraft-kv/blob/main/simraft-core/README.md) | None (`std` only) | Sans-I/O Raft state machine (`Node::step`), Pre-Vote, `ReadIndex`, chunked snapshots, single-server config changes, and `"SRNC"` v1 tree checkpointing (`Node::snapshot_state` / `restore_state`). |
| [`simraft-kv`](https://github.com/david-engelmann/simraft-kv/blob/main/simraft-kv/README.md) | None (`std` only) | Deterministic `BTreeMap` state machine, LRU `(ClientId, seq)` session table, and SHA-256 `"SRSN"` snapshot codec. |
| [`simraft-wire`](https://github.com/david-engelmann/simraft-kv/blob/main/simraft-wire/README.md) | `crc32fast` | 36-byte `"SRKV"` peer message frame, log entry, and cluster config codec with IEEE CRC-32 checksums. |
| [`simraft-node`](https://github.com/david-engelmann/simraft-kv/blob/main/simraft-node/README.md) | `clap`, `crc32fast` | Durable `"SRHS"` / `"SRLG"` / `"SRSS"` `FileStore`, TCP peer & client daemon, and `client` / `completions` CLI. |
| [`simraft-sim`](https://github.com/david-engelmann/simraft-kv/blob/main/simraft-sim/README.md) | `clap`, `crc32fast`, `sha2` | Deterministic virtual-clock harness, `--chaos` fault injector, `S-01..S-05` oracles, and Wing & Gong checker. |

## Documentation

| Document | What it covers |
| --- | --- |
| [Documentation book](https://david-engelmann.github.io/simraft-kv/) | Quickstart, CLI and Python guides, rendered from `book/` |
| [`docs/DESIGN-NOTES.md`](https://github.com/david-engelmann/simraft-kv/blob/main/docs/DESIGN-NOTES.md) | The problem, the sans-I/O mechanism, and measured 100-seed chaos sweeps and byte-for-byte trace replays |
| [`docs/ARCHITECTURE.md`](https://github.com/david-engelmann/simraft-kv/blob/main/docs/ARCHITECTURE.md) | Roles, state transitions, byte layouts, the chaos model, and scope |
| [`docs/INVARIANTS.md`](https://github.com/david-engelmann/simraft-kv/blob/main/docs/INVARIANTS.md) | Every invariant ID and the oracle, test or benchmark that enforces it |
| [`docs/COMPARISON.md`](https://github.com/david-engelmann/simraft-kv/blob/main/docs/COMPARISON.md) | How the design compares with `raft-rs`, `openraft`, `etcd/raft` and simulation-tested systems |
| [`docs/FAQ.md`](https://github.com/david-engelmann/simraft-kv/blob/main/docs/FAQ.md) | Durability watermarks, `ReadIndex`, session deduplication, TLS |
| [`docs/README.md`](https://github.com/david-engelmann/simraft-kv/blob/main/docs/README.md) | The full documentation index, including every crate README |
| [`examples/`](https://github.com/david-engelmann/simraft-kv/tree/main/examples) | Runnable chaos sweep, trace replay, cluster and embedding examples |
| [`fuzz/`](https://github.com/david-engelmann/simraft-kv/tree/main/fuzz) | Fuzz targets |
| [`AGENTS.md`](https://github.com/david-engelmann/simraft-kv/blob/main/AGENTS.md) · [`SECURITY.md`](https://github.com/david-engelmann/simraft-kv/blob/main/SECURITY.md) | Agent integration guide and security policy |

## Related projects

Other open source repositories by the same author:

- [chronicle-lob](https://github.com/david-engelmann/chronicle-lob) is a zero-allocation deterministic limit order book with a CRC32C write-ahead log and bounded-memory crash recovery.
- [verirun](https://github.com/david-engelmann/verirun) is a hermetic task-DAG runner, crash-safe SHA-256 content-addressed store, and RFC 8785 Merkle manifest verifier.
- [perishables](https://github.com/david-engelmann/perishables) is a zero-dependency point-in-time trust auditor for Open Knowledge Format bundles and seven analytics semantic layers.

## License

Licensed under either of [Apache License, Version 2.0](https://github.com/david-engelmann/simraft-kv/blob/main/LICENSE-APACHE) or [MIT License](https://github.com/david-engelmann/simraft-kv/blob/main/LICENSE-MIT), at your option.

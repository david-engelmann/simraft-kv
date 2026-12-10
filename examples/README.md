# Runnable Examples

Self-contained examples demonstrating deterministic chaos sweeps, byte-identical trace replay, `"SRCL"` v1 client framing, shell completions, and a live 3-node localhost TCP cluster. Every script here is executed in CI on pull requests and `main`.

## Prerequisites

Build `simraft-sim` and `simraft-node` from the workspace root (or install prebuilt binaries via `install.sh`):

```sh
cargo build --locked -p simraft-sim --bin simraft-sim -p simraft-node --bin simraft-node
```

## Available examples

| Example | Language / Runtime | Requires loopback TCP | What it demonstrates |
| --- | --- | --- | --- |
| [`chaos_sweep_and_replay.py`](chaos_sweep_and_replay.py) | Python 3 (`>= 3.10`, stdlib only) | No (100% offline) | Sweeps 10 consecutive `--chaos` seeds via `simraft_kv.simulate`, replays seed `912` twice via `simraft_kv.replay_trace` asserting byte-identical SHA-256 `digest` and event traces, and round-trips `"SRCL"` v1 request/response frames with `encode_client_request` and `decode_client_response`. |
| [`cluster_quickstart.sh`](cluster_quickstart.sh) | POSIX `sh` | Optional (`--live-tcp`) | Runs deterministic `simraft-sim --seed 912 --seeds 3 --chaos --json` and `simraft-node completions bash`. With `--live-tcp`, boots a 3-node `simraft-node serve` cluster in a `mktemp -d` workspace, executes linearizable `put`, `get`, and `delete` operations across distinct members, verifies exit code `1` after deletion, and tears down cleanly via `trap`. |
| [`live_nemesis_drill.sh`](live_nemesis_drill.sh) | POSIX `sh` | Yes | Boots a 3-node cluster, identifies the leader via `simraft-node client status --json`, kills the leader with `SIGKILL`, verifies reads and writes on the surviving quorum, restarts the killed member, and waits for its `last_applied` to catch up. |
| [`../simraft-core/examples/embed.rs`](../simraft-core/examples/embed.rs) | Rust (`cargo run -p simraft-core --example embed --locked`) | No (in-memory) | Embeds three `simraft_core::Node` instances in one process with a custom `VecDeque` transport and miniature key-value map using only `Node::step` and `Node::stats`. |

## Quick run

```sh
# Offline Python chaos sweep, deterministic trace replay, and SRCL wire check
python3 examples/chaos_sweep_and_replay.py
```

Captured output:

```text
[1/3] 10-seed chaos sweep passed (seeds 908..917, all linearizable)
[2/3] deterministic replay verified for seed 912: ticks=9292 state_digest=c8a282578b8f0c97... trace_bytes=410 trace_sha256=75079794734be930...
[3/3] SRCL v1 wire frames verified offline (put=53B, get=43B, delete=43B)
```

```sh
# Deterministic CLI sweep + shell completions smoke check (no sockets needed)
sh examples/cluster_quickstart.sh --sim-only
```

Captured output of `--sim-only`, after its first line, which names the `simraft-sim` binary the script found:

```text
{"seed":912,"completed":true,"converged":true,"leader_converged":true,"ticks":9292,"verdict":"linearizable","digest":"c8a282578b8f0c97569595cff000063cfa6dfd8f23fc41c6be10f4994bde7095","passed":true}
{"seed":913,"completed":true,"converged":true,"leader_converged":true,"ticks":8004,"verdict":"linearizable","digest":"54350426b66c3750463e26e0c01d215312c66682ad904969d4ee30b874ff4a5f","passed":true}
{"seed":914,"completed":true,"converged":true,"leader_converged":true,"ticks":8008,"verdict":"linearizable","digest":"e79d0ee9e8fb2b5048f0c063b9e6c6b45af22e0fe9b9e9c74c7ef3178512f556","passed":true}
[quickstart] verified deterministic chaos sweep and bash completions
```

The three JSON lines carry the same seeds, digests and verdicts as the README's 30-second run.

```sh
# Full 3-node localhost TCP cluster walkthrough with automatic trap cleanup
sh examples/cluster_quickstart.sh --live-tcp
```

Captured output of `--live-tcp`, after the same sim only lines as above. The ports are picked fresh on every run.

```text
[quickstart] booting 3-node cluster at 127.0.0.1:64436, 127.0.0.1:64437, 127.0.0.1:64438
[quickstart] live 3-node TCP put/get/delete verified cleanly
```

```sh
# Single-file Rust sans-I/O embedding example
cargo run -p simraft-core --example embed --locked
```

Captured output of `embed`:

```text
embed: n3 leads at term 1
embed: wrote color=blue and read it back on all three nodes
embed: leader stats role=Leader term=1 leader=n3 commit=2 applied=2 last_log=2 snapshot_base=0 peers=2
```

## Replay one seed with its trace

Every run is decided by its seed, so one seed with `--trace` prints the same summary line and the same event list every time.

```sh
cargo run --locked -q -p simraft-sim --bin simraft-sim -- --seed 912 --seeds 1 --chaos --json --trace
# Deterministically minimize a failing seed's tick horizon, fault knobs, and partitions:
cargo run --locked -q -p simraft-sim --bin simraft-sim -- --seed 30 --chaos --inject-bug stale-local-read --shrink --json
# Or export a self-contained SVG/HTML swimlane report
cargo run --locked -q -p simraft-sim --bin simraft-sim -- --seed 912 --seeds 1 --chaos --trace-html seed-912.html
```

Captured output.

```text
{"seed":912,"completed":true,"converged":true,"leader_converged":true,"ticks":9292,"verdict":"linearizable","digest":"c8a282578b8f0c97569595cff000063cfa6dfd8f23fc41c6be10f4994bde7095","passed":true}
tick=201 crash n2
tick=354 clock_jump 397
tick=751 restart n2
tick=793 leader n1 term 1
tick=826 crash n1
tick=968 restart n1
tick=1021 crash n2
tick=1059 clock_jump 1832
tick=2891 frame_corrupted n1->n3
tick=2891 restart n2
tick=2905 leader n3 term 2
tick=3066 crash n3
tick=3250 restart n3
tick=3280 crash n2
tick=3414 clock_jump 1878
tick=5292 healing begins
tick=5292 restart n2
tick=5298 leader n3 term 3
```

Each line after the summary is one cluster event at its virtual tick. Two runs of this command produce byte identical output, as [docs/DESIGN-NOTES.md](../docs/DESIGN-NOTES.md) shows with a SHA-256 of each.

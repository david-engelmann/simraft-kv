# Design notes

This page is the short version of why simraft-kv is built the way it is and what it has been measured to do. The full protocol statement is [ARCHITECTURE.md](ARCHITECTURE.md) and the invariant matrix is [INVARIANTS.md](INVARIANTS.md).

## The problem

Raft is easy to describe and hard to get right. The bugs that matter appear only under specific orderings of crashes, partitions, lost or duplicated messages, torn writes and clock jumps. An ordinary integration test runs real sockets and real timers, so it hits each ordering by luck and cannot replay the one that failed.

## Why it matters now

More services embed replication inside their own process instead of running a separate coordination cluster. That puts consensus code in the hands of teams who need to change it and trust the change. A test harness that can replay any failing schedule exactly turns a rare production incident into a seed number and a unit test.

## The mechanism

1. **One pure state machine.** Every transition in `simraft-core` is `Node::step(&mut self, Event) -> Vec<Action>`. The core never touches sockets, files, threads or clocks. Time arrives as `Event::Tick`, durability arrives as `Event::Persisted`, and every side effect leaves as an `Action` for the driver to execute.
2. **Two drivers over the same core.** `simraft-sim` drives many nodes on one thread with a virtual clock, a fault injecting network and simulated disks. `simraft-node` drives one node per process over TCP and real files. Both use the same `simraft-wire` codec.
3. **The seed decides the run.** The simulator's only randomness is a seeded `xoshiro256starstar` stream, so the seed fixes every fault, delivery and client operation (invariant `D-01`).
4. **Oracles after every tick.** Safety oracles from [INVARIANTS.md](INVARIANTS.md) run after each simulated tick, so a violation stops the run at the tick where it happened.
5. **A linearizability verdict at the end.** The recorded client history goes through a per key Wing and Gong checker, so a run passes only when every acknowledged read and write fits one sequential order.

## Measured results

Each result below comes from the command shown beside it, run on main at `d94fc3c9` with the pinned 1.100.0 toolchain and a release build on one Apple M3 Max under other load. Build the binaries once from a clone.

```sh
cargo build --locked --release -p simraft-sim --bin simraft-sim -p simraft-node --bin simraft-node
```

### 100 chaos seeds on three nodes all pass

```sh
./target/release/simraft-sim --seed 1 --seeds 100 --chaos | grep -c 'passed=true'
```

```text
100
```

The last two lines of the same sweep.

```text
seed=99 completed=true converged=true leader_converged=true ticks=8434 verdict=Linearizable digest=74452d9973467f97f1cb2a951e8648b273925a532616a65925184a24dcb79e05 passed=true
seed=100 completed=true converged=true leader_converged=true ticks=8368 verdict=Linearizable digest=6d0d4656803789f0758c8d99573371e1507308618f39eb766f85378f2cf331ef passed=true
```

The sweep advanced 828638 virtual ticks in total and took 4.39 s of wall time (4.34 s user) under `/usr/bin/time -p`.

### 100 chaos seeds on five nodes all pass

```sh
./target/release/simraft-sim --seed 1 --seeds 100 --chaos --nodes 5 | grep -c 'passed=true'
```

```text
100
```

This sweep took 10.81 s of wall time (10.70 s user).

### A seed replays byte for byte

```sh
./target/release/simraft-sim --seed 912 --seeds 1 --chaos --json --trace > run-1.trace
./target/release/simraft-sim --seed 912 --seeds 1 --chaos --json --trace > run-2.trace
shasum -a 256 run-1.trace run-2.trace
```

```text
6fcfa180d4953c0e6a8a9ee071323fae4ca520167d9f8ea5b67206e9ed75bf23  run-1.trace
6fcfa180d4953c0e6a8a9ee071323fae4ca520167d9f8ea5b67206e9ed75bf23  run-2.trace
```

The trace itself is short enough to read. Five crashes, each followed by a restart, three clock jumps and one corrupted frame happen before healing, and the cluster still ends on one leader with a linearizable history.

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

### What the seeds have caught

Two seeds are pinned as regression tests because each one exposed a real bug in the checking itself.

- Seed 912 ([`regression_seed_912.rs`](../simraft-sim/tests/regression_seed_912.rs)) showed the leader append only oracle comparing a node's log against a snapshot kept from an earlier leadership term. The oracle now forgets that snapshot as soon as the node is seen as a non leader.
- Seed 15623 ([`regression_seed_15623.rs`](../simraft-sim/tests/regression_seed_15623.rs)) showed the harness recording a write as acknowledged before any state machine had produced an outcome for it, which made a correct cluster look non linearizable. The harness now waits for the real outcome.

## Talking points

- Why sans I/O makes consensus testable, and what the driver has to promise in return (persist before respond, see [FAQ.md](FAQ.md)).
- Why `ReadIndex` instead of leader leases, and what that costs (see [ARCHITECTURE.md](ARCHITECTURE.md) section 8).
- Why a failing seed is a better bug report than a stack trace.
- Where simulation stops and the TCP node takes over, and why both share one codec.

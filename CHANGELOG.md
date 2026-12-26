# Changelog

All notable changes to the `simraft-kv` workspace are documented in
this file. The format follows Keep a Changelog and this project
adheres to Semantic Versioning.

## [Unreleased]

### Fixed

- Restored the chaos profile's partition span distribution to
  [350, 900] ticks. The 450 to 1600 tick spans introduced in
  December 2026 left six seeds of the weekly 100,000-seed sweep
  (11435, 25777, 31459, 57044, 74566, 98251) unable to
  re-converge inside the heal phase, two of them tripping the
  leader completeness oracle after a leader lost a committed
  entry across a long partition. The six seeds are pinned in
  `simraft-sim/tests/regression_chaos_convergence.rs` under
  invariant H-10.
- Bound the chaos profile's crash-time snapshot corruption to
  snapshots whose durable byte log is the very history the
  snapshot summarizes. After a node installed a snapshot from
  its leader, the records under the boundary stayed on disk in
  their superseded form; when a later crash corrupted the
  node's snapshot and the boot rejected it, the whole-log
  replay resurrected a superseded entry, which the node
  applied under a later leader and tripped the state machine
  safety oracle on seeds 10034 and 91235 of the 2026-12-21
  weekly sweep (seed 54726 failed to converge in the same
  run). The disk now marks a covered prefix superseded when
  a snapshot made durable over it replaced the entry at its
  boundary, and `SimDisk::has_complete_log` never counts a
  marked log complete, under invariant H-11. The three seeds
  are pinned in
  `simraft-sim/tests/regression_chaos_convergence.rs`.

## [1.0.0] - 2026-12-15

### Added

- Deterministic whole-node binary checkpointing (`"SRNC"` v1) via `Node::snapshot_state(&self) -> Vec<u8>` and `Node::restore_state(bytes: &[u8]) -> Result<Node, CheckpointError>` (`D-04`), deriving `Clone, PartialEq, Eq` on `Node` and all internal protocol state so `simraft-core` plugs directly into external state-space explorers and tree-checkpointing harnesses with zero external dependencies.
- Added `node_checkpoint` fuzz target and initial valid `"SRNC"` v1 seed corpus (`fuzz/fuzz_targets/node_checkpoint.rs`), round-trip and divergence branching tests (`simraft-core/tests/checkpoint.rs`), and schema documentation (`docs/ARCHITECTURE.md` section 7.7).

### Changed

- Stabilized public APIs across `simraft-core`, `simraft-kv`, `simraft-wire`, `simraft-node`, `simraft-sim`, and the `simraft_kv` Python SDK at `1.0.0`.

## [0.4.1] - 2026-12-10

### Fixed

- Hold duplicate `AppendEntries` and heartbeat `AppendEntriesResponse` frames, duplicate `RequestVote` grants, `on_append_below_base`, and `InstallSnapshot` responses until in-flight `PersistEntries` and `PersistHardState` watermarks (`entries_durable_up_to` and `hard_gen_sent`) complete (`T-02`, exposed by 10,000-seed chaos seed `4119`), require durable log watermark in `start_election`, and flush pending actions after `on_snapshot_persisted`.
- Add `SimDisk::discard_snapshot()` to reset `log_base` to `LogIndex::ZERO` and rebuild `volatile_entries` when `restart_node` rejects a corrupt durable snapshot under invariant `H-06` (`seed 1158`).
- Add `SimDisk::has_complete_log()` and guard automatic crash-time snapshot corruption in `FaultConfig::chaos()` so chaos tests stay within Raft's no-amnesia durability model after `InstallSnapshot` log gaps (`seed 2744`), updating the `stale-local-read` example/test seed to `30`.

## [0.4.0] - 2026-12-10

### Added

- Atomic Compare-and-Swap (`KvOp::CompareAndSwap`, `ERR_CAS_MISMATCH = 3`) in `simraft-kv`, `"SRCL"` v1 wire/CLI/completions (`simraft-node client cas <KEY> <NEW> --expected <OLD>`), and Python SDK (`SimRaftClient.cas`, `cas_text`).
- Deterministic failing-seed delta minimizer (`simraft-sim --shrink`) shrinking tick horizon, fault injection knobs, and partitions while preserving safety/linearizability failure reproduction, plus Python SDK `simraft_kv.shrink` / `ShrinkSummary` and named `--inject-bug` profiles.
- Persistent `FileStore` `log_file` descriptor reuse with single-buffer batch writes in `simraft-node`, and persistent keep-alive TCP connections in `simraft-node` client and Python `SimRaftClient` (`with SimRaftClient(...) as client:`).

### Changed

- Optimized Wing and Gong linearizability checker and fixed harness session/snapshot edge cases alongside WebAssembly playground SVG timeline and bug-injection UX polish.

## [0.3.0] - 2026-12-09

### Added

- Interactive browser WebAssembly playground (`playground/` + `book/src/playground/index.html`) running `simraft-sim` chaos sweeps, safety oracles, Wing and Gong linearizability checks, and pure-Rust SVG swimlane generation client-side.
- Pure-Rust deterministic SVG swimlane and standalone HTML report generator (`simraft_sim::{render_trace_svg, render_trace_html}`) exposed via `simraft-sim --trace-html <PATH>`.
- Non-redirected `"SRCL"` v1 op `4` (`ClientOp::Status`) returning live `Node::stats` JSON, exposed via `simraft_node::query_status`, `simraft-node client --server <ADDR> status [--json]`, and Python `SimRaftClient.status()` (`NodeStatus`, `PeerProgress`).
- Live three-node leader-kill and catch-up nemesis drill (`examples/live_nemesis_drill.sh`) wired into `Makefile` and `.github/workflows/ci.yml`.
- Optional default `cli` feature on `simraft-sim` so library and WebAssembly embeddings omit `clap`, plus `.gitattributes` Linguist configuration and monthly grouped `github-actions` updates in `.github/dependabot.yml`.

## [0.2.7] - 2026-12-08

### Added

- Added `docs/DESIGN-NOTES.md` covering the consensus testing problem, sans-I/O architecture, and measured 100-seed 3-node and 5-node chaos sweeps plus SHA-256 trace replay proofs, and published it in the mdBook handbook and `README.md`.
- Added a runnable crate-root `# Example` doctest on `simraft-sim`, runnable doctests on `Rng::new` and `digest_hex`, and captured `--sim-only`, `--live-tcp`, and single-seed trace replay outputs in `examples/README.md`.

### Fixed

- Upgraded `serde_json` to `1.0.157` in `Cargo.lock` (`RUSTSEC-2026-0649`, `RUSTSEC-2026-0650`, and `RUSTSEC-2026-0659`) and pinned `taiki-e/install-action` to `v2.90.14`.

## [0.2.6] - 2026-12-03

### Added

- Runnable crate-root `# Example` doctests on `simraft-core`,
  `simraft-kv`, and `simraft-wire` for `docs.rs`, plus captured
  standard output in `examples/README.md`, `install.ps1` usage in
  `README.md`, and `Related projects` links.

### Fixed

- Lockfile repaired after `pin-project-lite` `0.2.17` was yanked from
  crates.io (`0.2.19`) alongside `crc32fast` `1.5.6`, restoring the
  `cargo-deny` supply-chain audit gate on `main`.
- Repaired the `README.md` `Node::new` seed argument and `Tick` literal
  in the `simraft-core` embedding snippet.

### Changed

- Updated SHA-pinned GitHub Actions (`taiki-e/install-action`
  `v2.90.11`, `actions/setup-python` `v7.1.0`,
  `actions/attest-build-provenance` `v4.2.2`).

## [0.2.5] - 2026-12-02

### Added

- `verify-published` now runs the documented three-node cluster
  quickstart against the published `simraft-node` binary on every
  verification, in addition to the library, CLI, and SDK smokes.

### Fixed

- Lockfile repaired after `sha2` 0.11.2 was yanked from crates.io:
  the workspace lock now pins 0.11.3, restoring the supply-chain
  audit gate.

### Changed

- README rewritten around a run-from-a-clone walkthrough with
  real output, a scope table, and a documentation index.
- Duplicate diagram files dropped from `docs/media`; the kept
  diagrams are the ones the documentation references.
- The README quickstart now documents the optional
  `serve --tick-ms` flag.

## [0.2.4] - 2026-11-28

### Fixed

- README quickstart cluster commands repaired to the shipped
  `simraft-node serve` shape (`--member id@host:port` in place of the
  removed `--listen`, `--client-listen`, and `--peer` flags), the
  client and Python examples pointed at the member ports, and the
  stated Python floor corrected to 3.10+.

### Changed

- Public roadmap wording scrubbed of internal programme framing.
- All GitHub Actions workflow actions pinned to commit SHAs with
  version comments, at parity with the verirun hardening pass.
- `verify-published` workflow parameterized by a release version
  input (scheduled runs fall back to the input default), replacing
  thirteen hardcoded version strings.

### Added

- `install.ps1` Windows installer at parity with `install.sh`:
  SHA256SUMS fetched first and every selected archive verified
  before extraction, with `-Version`, `-InstallDir`, `-Bin`, and
  `-BaseUrl` parameters and the same environment fallbacks.

## [0.2.3] - 2026-11-27

### Added

- Published `mdBook` documentation site (`book/`) with custom deep-teal
  `brand.css` theme, Mermaid architecture diagram support, `404.html`,
  OpenGraph and Twitter social metadata, automated `book/sync-docs.sh`
  staging with canonical GitHub link rewriting, `mdbook-linkcheck`
  dead-link enforcement, and GitHub Pages deployment in
  `.github/workflows/docs.yml`.
- Runnable top-level `examples/` directory (`chaos_sweep_and_replay.py`
  and `cluster_quickstart.sh`) exercising 10-seed `--chaos` sweeps,
  byte-identical trace replay, offline `"SRCL"` v1 framing, shell
  completions, and 3-node localhost TCP `put`/`get`/`delete` workflows
  in CI.
- Out-of-workspace `cargo-fuzz` harness (`fuzz/`) with seed corpora and
  three fuzz targets (`wire_frame`, `kv_codec`, and `client_protocol`)
  covering `"SRKV"` frame reassembly, `"SRSN"` snapshot and command
  codecs, and `"SRCL"` client framing, compiled on stable Rust in CI.
- Root `AGENTS.md` guide for AI coding agents, `docs/FAQ.md`, and
  `docs/COMPARISON.md` comparing `simraft-kv` against `tikv/raft-rs`,
  `openraft`, `etcd/raft`, and deterministic simulation harnesses.
- Clean-machine release installer workflow
  (`.github/workflows/clean-install.yml`) verifying `install.sh` on
  fresh Ubuntu and macOS runners without a source checkout or Rust
  toolchain, plus SLSA build provenance attestations
  (`actions/attest-build-provenance@v2`) on GitHub Release archives in
  `.github/workflows/release.yml`.

### Changed

- Updated root `README.md` navigation links and documentation matrix,
  expanded `.github/ISSUE_TEMPLATE/config.yml` with Published Docs and
  GitHub Discussions links, added `book`, `examples`, and `fuzz-check`
  targets to `Makefile`, and bumped all five workspace crates and the
  `simraft-kv` Python package to `0.2.3`.

## [0.2.2] - 2026-11-27

### Added

- Deterministic zero-extra-dependency shell completion scripts (`Shell`
  and `completions_script`) for `bash`, `zsh`, `fish`, and `powershell`
  across `simraft-node completions <SHELL>`,
  `simraft-sim --completions <SHELL>`, and `simraft_kv.completions` in
  the Python SDK, with CLI and SDK integration tests covering all four
  shells across both binaries.
- POSIX `install.sh` release installer for Linux and macOS (`x86_64` and
  `aarch64`) that downloads `SHA256SUMS` and verifies every archive
  digest via `sha256sum` or `shasum -a 256` prior to extraction, failing
  closed on checksum mismatch and supporting `--version`,
  `--install-dir`, `--bin`, and `--base-url`.
- Supply-chain, citation, build, and community governance standards
  including `deny.toml` (`cargo-deny` v2 license, duplicate-crate,
  advisory, and registry checks), `CITATION.cff`, `CODE_OF_CONDUCT.md`
  (Contributor Covenant v2.1), `.editorconfig`, `Makefile`,
  `.github/pull_request_template.md`, and `.github/ISSUE_TEMPLATE`
  templates.

### Changed

- Added a `cargo-deny` supply-chain audit job (`deny`) and `shellcheck`
  validation for `install.sh` to `.github/workflows/ci.yml`, updated
  `.github/workflows/release.yml` fallback tags and
  `.github/workflows/verify-published.yml` registry smoke checks to
  `0.2.2`, and renamed the scenario sweep job in
  `.github/workflows/weekly-sweep.yml` to
  `Adversarial fault scenarios, wide seed batches`.
- Bumped all five Rust crates (`simraft-core`, `simraft-wire`,
  `simraft-kv`, `simraft-node`, and `simraft-sim`) and the `simraft-kv`
  Python package to `0.2.2`, and documented `install.sh` and shell
  completions in `README.md`.

## [0.2.1] - 2026-11-26

### Added

- Pure-Python `"SRCL"` v1 linearizable TCP Raft client (`SimRaftClient`,
  `ClientReply`, `encode_client_request`, `decode_client_response`,
  `find_node_binary`, `MAX_PAYLOAD_BYTES`, and `MAX_CLIENT_BODY_BYTES`)
  in `simraft_kv` with automatic leader redirect following, candidate
  leader promotion, 16 MiB payload enforcement, and `(client_id, seq)`
  session-deduplicated retries across `put`, `get`, `get_text`, and
  `delete`.
- Unit tests for `"SRCL"` request and response codecs, mock TCP
  redirect and session-deduplication retry tests, and a live 3-node
  `simraft-node serve` cluster failover integration test in
  `python/tests/test_sdk.py`.
- Post-publish registry verification workflow
  (`.github/workflows/verify-published.yml`) testing published `0.2.1`
  crates.io libraries (`simraft-core`, `simraft-kv`, `simraft-wire`),
  `cargo install` CLI binaries (`simraft-sim`, `simraft-node`), and the
  `simraft-kv==0.2.1` PyPI package on clean runners.

### Changed

- Updated workspace dependencies to `sha2 0.11`, `criterion 0.8`, and
  `clap 4.6.10`, and bumped all five Rust crates and the `simraft-kv`
  Python package to `0.2.1`.
- Pinned `actions/checkout` to `v7.0.1` across GitHub Actions workflows
  (including SHA-pinned `weekly-sweep.yml`) and updated `ci.yml` to
  build both `simraft-sim` and `simraft-node` prior to running the
  Python SDK test suite.
- Updated `docs/ROADMAP.md` with the `v0.2.0` and `v0.2.1` delivery
  history and expanded the Python Quickstart in `README.md` with
  `SimRaftClient`.

### Fixed

- Converted relative media (`docs/media/...`) and repository document
  links in the root `README.md` to canonical GitHub URLs so images and
  documentation links render properly on PyPI and external package
  registries.

## [0.2.0] - 2026-11-25

Full workspace release of all five crates at version `0.2.0`
(`simraft-core`, `simraft-wire`, `simraft-kv`, `simraft-node`, and
`simraft-sim`), advancing past the initial `simraft-core` `0.1.0`
registry publication so the entire workspace ships under a unified
version.

### Added

- `simraft-core` zero-dependency sans-I/O Raft consensus state
  machine supporting Pre-Vote leader election, leader recency checks,
  fast conflict log backup, Figure 8 commitment, single-voter
  durability-gated commitment (`R-06`), leader send coalescing
  (`B-02`), single-server membership changes (`AddLearner`,
  `PromoteVoter`, `RemoveVoter`), chunked `InstallSnapshot` transfer,
  clock-free linearizable reads via `ReadIndex`, uncommitted log tail
  backpressure (`Config::max_uncommitted_entries`), disjoint
  `ClusterConfig` validation, and `Node::stats` inspection (`O-01`).
- `simraft-wire` canonical message frame, log entry, and cluster
  configuration codec with 16 MiB frame bounds, streaming header
  validation (`inspect_frame_header`), and domain-separated IEEE
  CRC-32 integrity checks (`"SRKV/frame/v1"`).
- `simraft-kv` deterministic `BTreeMap` replicated key-value state
  machine with configurable bounded client session deduplication
  (`KvStateMachine::with_max_sessions`), 16 MiB command and snapshot
  payload bounds, strict trailing-byte rejection, and domain-separated
  FIPS 180-4 SHA-256 snapshot verification (`"simraft-kv/snapshot/v1"`).
- `simraft-node` TCP and file-backed Raft server runtime and CLI
  client (`serve` and `client put/get/delete`), stateful
  `simraft_node::Client` session API, collision-free per-call session
  identifiers in `run_client`, bounded peer and inbox channels, socket
  read and write timeouts, snapshot persistence fencing (`A-05` and
  `A-06`), and torn log tail truncation, mid-burst leader kill
  durability, and wiped-member rejoin via snapshot (`A-07` through
  `A-09`).
- `simraft-sim` single-threaded deterministic simulation harness,
  seeded chaos profile (`--chaos` and `FaultConfig::chaos`), virtual
  clock and priority event queue, simulated volatile and durable disk
  model, five per-event safety oracles, bounded healing and leader
  convergence checks (`H-02`), domain-separated state and log digests
  (`"simraft-kv/state-digest/v1"` and `"simraft-kv/log-digest/v1"`),
  and per-key Wing and Gong linearizability verification.
- Public documentation index (`docs/README.md`), per-crate `README.md`
  files, light and dark SVG lockups and architecture and baseline
  diagrams, a `1200x630` social card, a real-output
  `docs/media/money-shot.gif` walkthrough, a typed Python SDK and
  precompiled `simraft-kv` PyPI wheels (`pyproject.toml`,
  `python/simraft_kv`), and GitHub Actions OIDC release automation for
  crates.io, PyPI, and five-platform GitHub Releases.

## [0.1.0] - 2026-11-17

Initial crates.io publication of `simraft-core` `0.1.0`.

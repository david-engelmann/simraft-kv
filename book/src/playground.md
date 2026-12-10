# Interactive WASM Chaos & Live Cluster Playground

Run real `simraft-core` clusters, the `simraft-sim` fault-injecting harness, safety oracles (`S-01..S-05`), and the Wing and Gong linearizability checker directly inside your browser via WebAssembly. Every consensus transition, live KV store, safety oracle check, and Porcupine-style SVG swimlane renders in pure Rust compiled to `wasm32-unknown-unknown`.

<p>
  <a href="./playground/index.html" target="_blank" rel="noopener">Open full-screen playground</a>
</p>

## What to test in 15 seconds

- **Chaos & Bug-Hunt Swimlane (Tab 1):** Pick a preset such as `Bug: Stale Local Read`, `Bug: Figure-8 Commit`, or `Bug: Respond Before Fsync` to watch the simulator catch a real planted Raft flaw and highlight the offending key history or safety oracle failure. Every CLI-reproducible scenario prints the exact `simraft-sim` command to replay locally.
- **Interactive Live Cluster (Tab 2):** Step ticks manually, write keys, crash/restart voters, isolate a leader across a partition, toggle `stale-local-read`, and query the stale leader directly to trigger a live linearizability violation.

<iframe
  src="./playground/index.html"
  title="simraft-kv WASM Chaos and Live Cluster Playground"
  style="width: 100%; height: 920px; border: 1px solid #30363d; border-radius: 8px; background: #0d1117;">
</iframe>

## Building or Running Locally

```sh
wasm-pack build playground --target web --out-dir ../book/src/playground/pkg --no-opt
bash book/sync-docs.sh
mdbook serve book
```

# Interactive WASM Chaos & Linearizability Playground

Run real `simraft-core` clusters, the `simraft-sim` fault-injecting harness, safety oracles (`S-01..S-05`), and the Wing and Gong linearizability checker directly inside your browser via WebAssembly. Every consensus transition and SVG swimlane is rendered in pure Rust compiled to `wasm32-unknown-unknown`.

<p>
  <a href="./playground/index.html" target="_blank" rel="noopener">Open full-screen playground</a>
</p>

<iframe
  src="./playground/index.html"
  title="simraft-kv WASM Chaos and Linearizability Playground"
  style="width: 100%; height: 820px; border: 1px solid #30363d; border-radius: 8px; background: #0d1117;">
</iframe>

## Building or Running Locally

```sh
wasm-pack build playground --target web --out-dir ../book/src/playground/pkg
bash book/sync-docs.sh
mdbook serve book
```

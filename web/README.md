# The simulator in a browser

`chronos-sim` compiled to WebAssembly, and a page that plays back what it prints.

```bash
rustup target add wasm32-wasip1
scripts/build-web.sh
python3 -m http.server --directory web 8000      # http://localhost:8000
```

A link looks like `#bug=get-from-memory&seed=136&run=d30c5a4783e6bf05`. `run` is the start of the run's digest. The page warns when the simulator gives another one, because then its code has changed since the link was made.

| File | Contents |
|---|---|
| `app.js` | Draws and plays a finished run |
| `worker.js` | Runs and searches seeds off the page's thread |
| `wasi.js` | The few system calls that the simulator makes |
| `bugs.js` | What each bug does, and a seed that shows it |
| `check.mjs` | Compares WebAssembly with native, byte for byte |

To publish it, start the `pages` workflow by hand. Design: [ADR-0006](../docs/adr/0006-simulator-in-the-browser.md).

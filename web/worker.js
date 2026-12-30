// Runs the simulator off the page's thread. The page stops a search by ending this worker.
import { run } from "./wasi.js";

const BATCH = 25;
const LAST_SEED = 2n ** 64n - 1n;

const compiled = fetch("chronos-sim.wasm").then((response) => {
  if (!response.ok) throw new Error(`chronos-sim.wasm: HTTP ${response.status}`);
  return WebAssembly.compileStreaming(response);
});
// Reported by whoever awaits it below.
compiled.catch(() => {});

self.onmessage = async ({ data }) => {
  try {
    const module = await compiled;
    if (data.recording) {
      const { code, out, err } = run(module, ["--rewind", "-", "--json", ...data.args], data.recording);
      if (code > 1) throw new Error(err.trim());
      self.postMessage({ rewound: JSON.parse(out), job: data.job });
      return;
    }
    const seed = data.find ? search(module, data) : data.seed;
    if (seed === null) {
      self.postMessage({ exhausted: true });
      return;
    }
    self.postMessage({ timeline: show(module, data.bug, seed) });
  } catch (error) {
    self.postMessage({ error: error.message });
  }
};

function show(module, bug, seed) {
  const { code, out, err } = run(module, [
    "--timeline",
    "--seed",
    seed,
    ...(bug ? ["--mutant", bug] : []),
  ]);
  if (code > 1) throw new Error(err.trim());
  return JSON.parse(out);
}

/** The first seed from `data.seed` on with which the bug is caught. */
function search(module, { bug, seed }) {
  const first = BigInt(seed);
  for (let start = first; start + BigInt(BATCH) <= LAST_SEED; start += BigInt(BATCH)) {
    const { out, err } = run(module, [
      "--mutant",
      bug,
      "--seeds",
      String(BATCH),
      "--start",
      String(start),
    ]);
    const found = out.match(/first_seed=(\d+|none)/)?.[1];
    if (!found) throw new Error(err.trim());
    if (found !== "none") return found;
    self.postMessage({ tried: Number(start - first) + BATCH });
  }
  return null;
}

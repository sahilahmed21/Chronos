// Compares the WebAssembly build with the native one, byte for byte, through the same code that
// the page uses. Usage: node web/check.mjs <native chronos-sim> <chronos-sim.wasm>
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { BUGS } from "./bugs.js";
import { run } from "./wasi.js";

const [native, wasm] = process.argv.slice(2);
const module = new WebAssembly.Module(readFileSync(wasm));
const bugs = BUGS.flatMap((group) => group.bugs);

function both(args, input) {
  const here = run(module, args, input);
  const there = spawnSync(native, args, { encoding: "utf8", maxBuffer: 1 << 28, input });
  assert.ifError(there.error);
  const name = args.join(" ");
  assert.equal(here.code, there.status, name);
  assert.equal(here.out, there.stdout, name);
  assert.equal(here.err, there.stderr, name);
  return here;
}

const known = both(["--timeline", "--seed", "0", "--mutant", "?"]).err.match(/\[(.*)\]/)[1];
assert.deepEqual(
  bugs.map(([name]) => name).sort(),
  known.replaceAll('"', "").split(", ").sort(),
  "bugs.js and the simulator list different bugs",
);

let runs = 0;
const show = (seed, bug) => {
  runs += 1;
  const args = ["--timeline", "--seed", String(seed), ...(bug ? ["--mutant", bug] : [])];
  return JSON.parse(both(args).out);
};
for (const [bug, seed] of bugs) {
  assert.ok(show(seed, bug).fail, `seed ${seed} no longer shows ${bug}`);
  for (let other = 0; other < 10; other++) show(other, bug);
}
for (let seed = 0; seed < 100; seed++) assert.equal(show(seed).fail, null);
assert.equal(show("18446744073709551615").seed, "18446744073709551615");
// The recording that rewind.html opens, run again as the page runs it.
const demo = readFileSync(new URL("demo.chronos", import.meta.url));
const rewind = (...more) => {
  runs += 1;
  const out = both(["--rewind", "-", "--json", "--from", "0", "--to", "9000", ...more], demo).out;
  return JSON.parse(out);
};
const then = rewind();
assert.equal(then.same, then.steps);
assert.ok(then.wrongs > 0);
const fixed = rewind("--fix");
assert.ok(fixed.changed);
assert.equal(fixed.wrongs, 0);
const heartbeat = then.told.find((t) => t.message && t.at > 1e9 && t.got.includes("heartbeat"));
assert.equal(rewind("--late", String(heartbeat.step), "--by", "1500").same, heartbeat.step);
console.log(`${runs} runs are the same in WebAssembly and native`);

// Draws a run that the simulator has already finished. The simulator decides what happened and
// what was wrong. This file only shows it.
import { BUGS } from "./bugs.js";
import { $, MS, heard, load, ms, pause, play, run, seek, tell, who } from "./player.js";

const DEMO = { bug: "get-from-memory", seed: "136" };
/** How much is played before a failure. */
const LEAD_IN = 300 * MS;
const LAST_SEED = 2n ** 64n - 1n;

const CHECKS = {
  Linearizability: "A client got an impossible answer",
  PersistBeforeSend: "A node voted before its vote was on disk",
  PersistBeforeAck: "A node confirmed what was not on its disk",
  CommitNotDurable: "An entry was called saved without a majority of disks",
  BaseNotDurable: "A log was cut before its replacement was on disk",
  BaseMismatch: "A base file holds the wrong data",
  CurrentTermCommit: "A leader committed an old entry by counting copies",
  Liveness: "The cluster did not recover",
};

const about = new Map(BUGS.flatMap((g) => g.bugs).map(([name, seed, text]) => [name, { seed, text }]));

let worker;

// ---- The run: from the link to the simulator and back ----

function readLink() {
  const link = new URLSearchParams(location.hash.slice(1));
  if (!link.has("seed")) return { ...DEMO };
  const bug = link.get("bug") ?? "";
  const seed = link.get("seed");
  if ((bug && !about.has(bug)) || !isSeed(seed)) {
    return { ...DEMO, notice: "That link names no bug or seed that exists. This is the opening example." };
  }
  return { bug, seed: String(BigInt(seed)), digest: link.get("run") };
}

function isSeed(text) {
  return /^\d{1,20}$/.test(text) && BigInt(text) <= LAST_SEED;
}

function linkTo({ bug, seed, digest }) {
  return `#${new URLSearchParams({ ...(bug && { bug }), seed, run: digest.slice(0, 16) })}`;
}

/** Gives the simulator one job. An unfinished one is dropped. */
function start(job, onDone) {
  worker?.terminate();
  worker = new Worker("worker.js", { type: "module" });
  const finish = (notice) => {
    worker.terminate();
    worker = null;
    busy(false);
    $("notice").textContent = notice ?? "";
  };
  worker.onerror = () => finish("The simulator could not be loaded.");
  worker.onmessage = ({ data }) => {
    if (data.tried) {
      $("notice").textContent = `Tried ${data.tried.toLocaleString()} seeds, none failed yet.`;
    } else if (data.exhausted) {
      finish("There are no more seeds to try.");
    } else if (data.error) {
      finish(`The simulator stopped: ${data.error}`);
    } else {
      finish();
      onDone(data.timeline);
    }
  };
  busy(job.find);
  $("notice").textContent = job.find ? "Searching." : "Running.";
  worker.postMessage(job);
}

function busy(searching) {
  $("find").textContent = searching ? "Stop" : "Find next failing seed";
  $("find").dataset.stop = searching ? "yes" : "";
  $("find").disabled = !searching && !$("bug").value;
}

function open({ bug, seed, digest, notice }) {
  $("bug").value = bug;
  $("seed").value = seed;
  describe();
  start({ bug, seed }, (timeline) => {
    show(timeline);
    if (digest && !timeline.digest.startsWith(digest)) {
      notice = "The simulator has changed since this link was made, so this may be a different run.";
    }
    if (notice) $("notice").textContent = notice;
  });
}

function describe() {
  $("about").textContent =
    about.get($("bug").value)?.text ?? "No bug is planted. The cluster should survive every seed.";
  busy(false);
}

// ---- Showing a finished run ----

function show(timeline) {
  $("run").hidden = false;
  const wrong = timeline.fail && timeline.fail.op !== null ? timeline.ops[timeline.fail.op] : null;
  load(timeline, wrong, wrong ? wrong.end : timeline.fail ? timeline.end : null);

  history.replaceState(null, "", linkTo({ bug: run.bug, seed: run.seed, digest: run.digest }));
  $("digest").textContent = run.digest;
  $("command").textContent =
    `cargo run --release -p chronos-sim --features mutants -- \\\n  --timeline --seed ${run.seed}` +
    (run.bug ? ` --mutant ${run.bug}` : "");
  showVerdict();
  pause();
  if (run.failedAt === null) {
    seek(0);
  } else if (matchMedia("(prefers-reduced-motion: reduce)").matches) {
    seek(run.failedAt);
  } else {
    seek(Math.max(0, run.failedAt - LEAD_IN));
    play();
  }
}

function showVerdict() {
  const { fail, wrong, because } = run;
  $("verdict").hidden = false;
  $("verdict").className = fail ? "failed" : "";
  $("jumps").replaceChildren();
  if (!fail) {
    $("verdict-title").textContent = run.bug ? "This seed does not show the bug" : "Every check passed";
    $("verdict-text").textContent = run.bug
      ? "The bug is there, but nothing went wrong in this run. That is why the real test runs try so many seeds."
      : `The cluster lived through ${run.events.filter((e) => e.t === "crash").length} crashes and ${run.events.filter((e) => e.t === "lost").length} lost messages, and every answer was right.`;
    $("verdict-detail").textContent = "";
    return;
  }
  $("verdict-title").textContent = CHECKS[fail.check] ?? "A check failed";
  if (wrong) {
    const story =
      wrong.do === "get"
        ? `At ${ms(wrong.end)}, ${who(wrong)} read “${wrong.key}” and was told ${heard(wrong.said)}.` +
          (because
            ? ` But the cluster had confirmed the write of “${because.value}” at ${ms(because.end)}, before this read began.`
            : "")
        : `At ${ms(wrong.end)}, ${who(wrong)} was told ${heard(wrong.said)} about its write of “${wrong.value}” to “${wrong.key}”` +
          ([undefined, wrong.value].includes(wrong.said.value) ? "." : ", which is the answer to another write.");
    $("verdict-text").textContent = `${story} No order of the requests can explain this answer.`;
    if (because) jump("Show the confirmed write", because.end);
    jump("Show the impossible answer", wrong.end);
  } else {
    $("verdict-text").textContent =
      `The simulator checks every node's disk and state after each event, and stopped the run at ${ms(run.end)}.`;
    jump("Show the last moments", run.end);
  }
  $("verdict-detail").textContent = `${fail.check}: ${fail.detail.replace(/(node )?NodeId\((\d+)\)/g, "node $2")}`;
}

function jump(label, at) {
  const button = document.createElement("button");
  button.type = "button";
  button.textContent = label;
  button.onclick = () => {
    pause();
    seek(at);
    $("transport").scrollIntoView({ block: "start" });
  };
  $("jumps").append(button);
}

// ---- Controls ----

$("bug").append(new Option("No bug", ""));
for (const { group, bugs } of BUGS) {
  const options = document.createElement("optgroup");
  options.label = group;
  options.append(...bugs.map(([name]) => new Option(name, name)));
  $("bug").append(options);
}

const chosen = () => {
  const bug = $("bug").value;
  const seed = $("seed").value.trim();
  if (isSeed(seed)) return { bug, seed: String(BigInt(seed)) };
  $("notice").textContent = "A seed is a whole number from 0 to 18446744073709551615.";
  $("seed").focus();
  return null;
};

$("controls").onsubmit = (event) => {
  event.preventDefault();
  const run = chosen();
  if (run) open(run);
};
$("bug").onchange = () => {
  const example = about.get($("bug").value);
  if (example) $("seed").value = example.seed;
  describe();
  const run = chosen();
  if (run) open(run);
};
$("find").onclick = () => {
  if ($("find").dataset.stop) {
    worker?.terminate();
    worker = null;
    busy(false);
    $("notice").textContent = "Stopped.";
    return;
  }
  const from = chosen();
  if (!from) return;
  // A seed that is already on the page is known, so go on after it.
  const known = run?.seed === from.seed && (run.bug ?? "") === from.bug;
  const seed = known && BigInt(from.seed) < LAST_SEED ? String(BigInt(from.seed) + 1n) : from.seed;
  start({ bug: from.bug, seed, find: true }, (timeline) => {
    $("seed").value = timeline.seed;
    show(timeline);
  });
};
$("share").onclick = async () => {
  try {
    await navigator.clipboard.writeText(location.href);
    $("notice").textContent = "Link copied.";
  } catch {
    $("notice").textContent = "Copy the address of this page: it is the link.";
  }
};
window.onhashchange = () => open(readLink());

open(readLink());

// Draws a run that the simulator has already finished. The simulator decides what happened and
// what was wrong. This file only shows it.
import { BUGS } from "./bugs.js";

const $ = (id) => document.getElementById(id);
const MS = 1e6;
const DEMO = { bug: "get-from-memory", seed: "136" };
/** How long a lost message stays in the picture, and how much is played before a failure. */
const LOST_FOR = 60 * MS;
const LEAD_IN = 300 * MS;
const LOG_LINES = 40;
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
let run = null;
let now = 0;
let playing = null;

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
  run = timeline;
  run.wrong = run.fail && run.fail.op !== null ? run.ops[run.fail.op] : null;
  run.because = run.wrong ? contradicted(run.wrong) : null;
  run.failedAt = run.wrong ? run.wrong.end : run.fail ? run.end : null;
  run.messages = run.events.filter((e) => e.t === "msg");
  run.lines = run.events.map((e) => ({ at: e.at, text: tell(e), wrong: isWrong(e) })).filter((l) => l.text);
  run.steps = [...new Set(run.lines.map((l) => l.at))];

  history.replaceState(null, "", linkTo({ bug: run.bug, seed: run.seed, digest: run.digest }));
  $("run").hidden = false;
  $("scrub").max = run.end;
  $("digest").textContent = run.digest;
  $("command").textContent =
    `cargo run --release -p chronos-sim --features mutants -- \\\n  --timeline --seed ${run.seed}` +
    (run.bug ? ` --mutant ${run.bug}` : "");
  showVerdict();
  drawOps();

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

/** The newest write of the same key that was confirmed before this read began. */
function contradicted(op) {
  if (op.do !== "get") return null;
  return run.ops
    .filter((o) => o.do === "put" && o.key === op.key && o.said?.value !== undefined && o.end < op.start)
    .reduce((best, o) => (best && best.end > o.end ? best : o), null);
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

const ms = (ns) => `${Math.round(ns / MS).toLocaleString()} ms`;
const who = (op) => (op.client === 0 ? "the final check" : `client ${op.client}`);

function heard(said) {
  if (said.value !== undefined) return `“${said.value}”`;
  if (said.session !== undefined) return `session ${said.session}`;
  return {
    NotFound: "“not found”",
    NotLeader: "“I do not lead”",
    Busy: "“too busy”",
    Expired: "“too old, outcome unknown”",
    Io: "“disk error, outcome unknown”",
    Invalid: "“invalid request”",
  }[said.error];
}

function wants(op) {
  if (op.do === "open") return "opens a session";
  return op.do === "get" ? `reads “${op.key}”` : `writes “${op.value}” to “${op.key}”`;
}

function isWrong(event) {
  return event.t === "answer" && run.wrong !== null && run.ops[event.op] === run.wrong && event.at === run.wrong.end;
}

/** One line for the list of what happened, or nothing for what only the picture shows. */
function tell(e) {
  switch (e.t) {
    case "crash": return `Node ${e.node} crashes`;
    case "start": return `Node ${e.node} starts`;
    case "bad-disk": return `The next disk write of node ${e.node} will fail`;
    case "bad-base": return `The base file of node ${e.node} is spoiled (${e.fault})`;
    case "link": return `Node ${e.from} ${e.up ? "can reach" : "can no longer reach"} node ${e.to}`;
    case "ask": {
      const op = run.ops[e.op];
      return `${op.client === 0 ? "The final check" : `Client ${op.client}`} ${wants(op)} at node ${e.node}`;
    }
    case "answer": return `Node ${e.node} tells ${who(run.ops[e.op])}: ${heard(e.said)}`;
    case "node": return e.up && e.role !== "follower" && newRole(e) ? `Node ${e.node} is ${e.role} in term ${e.term}` : "";
    default: return "";
  }
}

function newRole(event) {
  const before = run.events.slice(0, run.events.indexOf(event)).findLast((e) => e.t === "node" && e.node === event.node);
  return !before || before.role !== event.role || before.term !== event.term;
}

// ---- Time ----

function seek(at) {
  now = Math.min(Math.max(at, 0), run.end);
  $("scrub").value = now;
  $("clock").textContent = ms(now);
  drawCluster();
  drawLog();
  $("ops").querySelector(".cursor")?.setAttribute("transform", `translate(${opsX(now)} 0)`);
}

function play() {
  if (now >= run.end) seek(0);
  // Playing stops at the failure once. Play again to go on.
  const stopAt = run.failedAt !== null && now < run.failedAt ? run.failedAt : run.end;
  let last = performance.now();
  const frame = (time) => {
    const next = now + (time - last) * MS * Number($("speed").value);
    last = time;
    if (next >= stopAt) {
      pause();
      seek(stopAt);
      return;
    }
    seek(next);
    playing = requestAnimationFrame(frame);
  };
  playing = requestAnimationFrame(frame);
  $("play").textContent = "Pause";
}

function pause() {
  cancelAnimationFrame(playing);
  playing = null;
  $("play").textContent = "Play";
}

function step(forward) {
  pause();
  seek((forward ? run.steps.find((at) => at > now) : run.steps.findLast((at) => at < now)) ?? (forward ? run.end : 0));
}

// ---- Drawing ----

function svg(name, attributes, text) {
  const element = document.createElementNS("http://www.w3.org/2000/svg", name);
  for (const [key, value] of Object.entries(attributes)) element.setAttribute(key, value);
  if (text !== undefined) element.textContent = text;
  return element;
}

function place(node) {
  const angle = (2 * Math.PI * node) / run.nodes - Math.PI / 2;
  return [210 + 140 * Math.cos(angle), (run.nodes === 3 ? 188 : 172) + 122 * Math.sin(angle)];
}

/** A point on the way between two nodes. The two directions run side by side. */
function between(from, to, part) {
  const [ax, ay] = place(from);
  const [bx, by] = place(to);
  const length = Math.hypot(bx - ax, by - ay);
  const [ux, uy] = [(bx - ax) / length, (by - ay) / length];
  const along = 36 + (length - 72) * part;
  return [ax + ux * along - uy * 7, ay + uy * along + ux * 7];
}

function drawCluster() {
  const nodes = Array(run.nodes).fill({ up: false, role: "follower", term: 0, log: 0, disk: 0, commit: 0 });
  const cut = new Set();
  const lost = [];
  for (const e of run.events) {
    if (e.at > now) break;
    if (e.t === "node") nodes[e.node] = e;
    else if (e.t === "link") cut[e.up ? "delete" : "add"](`${e.from}-${e.to}`);
    else if (e.t === "lost" && e.at > now - LOST_FOR) lost.push(e);
  }

  const picture = [];
  for (let a = 0; a < run.nodes; a++) {
    for (let b = 0; b < run.nodes; b++) {
      if (a === b) continue;
      const [x1, y1] = between(a, b, 0);
      const [x2, y2] = between(a, b, 1);
      picture.push(svg("line", { x1, y1, x2, y2, class: cut.has(`${a}-${b}`) ? "link cut" : "link" }));
    }
  }
  for (const m of run.messages) {
    if (m.sent > now || (m.at <= now && m.fate !== "flying")) continue;
    // Nobody knows when a message arrives that was on its way when the run ended.
    const part = m.fate === "flying" ? 0.25 : (now - m.sent) / (m.at - m.sent);
    const [cx, cy] = between(m.from, m.to, part);
    picture.push(svg("circle", { cx, cy, r: 6, class: look(m) }));
  }
  for (const e of lost) {
    const [x, y] = between(e.from, e.to, 0.3);
    picture.push(svg("text", { x, y: y + 6, class: "lost" }, "×"));
  }
  nodes.forEach((n, i) => {
    const [cx, cy] = place(i);
    picture.push(svg("circle", { cx, cy, r: 32, class: `node ${n.up ? n.role : "down"}` }));
    picture.push(svg("text", { x: cx, y: cy - 2, class: "name" }, `Node ${i}`));
    picture.push(svg("text", { x: cx, y: cy + 15 }, n.up ? n.role : "down"));
  });
  $("cluster").replaceChildren(...picture);

  $("nodes").replaceChildren(
    ...nodes.map((n, i) => {
      const row = document.createElement("tr");
      const cells = n.up ? [i, n.role, n.term, n.log, n.disk, n.commit] : [i, "down", "", "", "", ""];
      row.append(...cells.map((text) => Object.assign(document.createElement("td"), { textContent: text })));
      return row;
    }),
  );
}

function look({ kind, entries }) {
  const reply = kind.endsWith("Resp") ? "hollow " : "";
  if (kind.startsWith("RequestVote")) return `${reply}vote`;
  if (kind.startsWith("InstallBase")) return `${reply}base`;
  return entries ? "entries" : `${reply}beat`;
}

function drawLog() {
  const seen = run.lines.filter((l) => l.at <= now).slice(-LOG_LINES);
  $("log").replaceChildren(
    ...seen.map((line) => {
      const item = document.createElement("li");
      const text = Object.assign(document.createElement("span"), { textContent: line.text });
      if (line.wrong) text.className = "wrong";
      item.append(Object.assign(document.createElement("time"), { textContent: ms(line.at) }), text);
      return item;
    }),
  );
}

const opsX = (at) => 8 + (at / run.end) * ($("ops").clientWidth - 16);

/** The requests of every client, one row for each that overlaps another. */
function drawOps() {
  if (!run) return;
  const key = run.wrong?.key;
  $("ops-title").textContent = key ? `Requests for “${key}”, by client` : "Requests, by client";
  const ops = run.ops.filter((o) => (key ? o.key === key : o.do !== "open"));
  const picture = [];
  let y = 0;
  for (const client of [...new Set(ops.map((o) => o.client))].sort()) {
    picture.push(svg("text", { x: 8, y: y + 14 }, client === 0 ? "Final check" : `Client ${client}`));
    y += 20;
    const rows = [];
    for (const op of ops.filter((o) => o.client === client)) {
      const x = opsX(op.start);
      const width = Math.max(6, opsX(op.end ?? run.end) - x);
      let row = rows.findIndex((free) => free < x);
      if (row < 0) row = rows.length;
      rows[row] = x + width + 2;
      const look = op === run.wrong ? "wrong" : op.end === undefined ? "open" : op === run.because ? `${op.do} because` : op.do;
      const group = svg("g", {});
      const said = op.said ? `, told ${heard(op.said)} at ${ms(op.end)}` : ", no final answer";
      group.append(
        svg("title", {}, `${ms(op.start)}: ${who(op)} ${wants(op)}${said}`),
        svg("rect", { x, y: y + row * 16, width, height: 11, rx: 2, class: look }),
      );
      group.onclick = () => {
        pause();
        seek(op.end ?? op.start);
      };
      picture.push(group);
    }
    y += rows.length * 16 + 6;
    picture.push(svg("line", { x1: 0, x2: $("ops").clientWidth, y1: y, y2: y, class: "lane" }));
    y += 4;
  }
  picture.push(svg("line", { y1: 0, y2: y, class: "cursor", transform: `translate(${opsX(now)} 0)` }));
  $("ops").setAttribute("height", y);
  $("ops").replaceChildren(...picture);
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
$("play").onclick = () => (playing === null ? play() : pause());
$("back").onclick = () => step(false);
$("next").onclick = () => step(true);
$("scrub").oninput = () => {
  pause();
  seek(Number($("scrub").value));
};
window.onhashchange = () => open(readLink());
new ResizeObserver(drawOps).observe($("ops"));

open(readLink());

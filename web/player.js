// Plays a finished run: the cluster, the list of what happened and the requests, at one moment.
// Used by the page for simulated runs (app.js) and the one for recorded clusters (rewind.js).

export const $ = (id) => document.getElementById(id);
export const MS = 1e6;
/** How long a lost message stays in the picture. */
const LOST_FOR = 60 * MS;
const LOG_LINES = 40;

export let run = null;
export let now = 0;
let playing = null;

/** Takes a run. `wrong` is the request with the wrong answer, and playing stops at `failedAt`. */
export function load(timeline, wrong, failedAt) {
  pause();
  run = timeline;
  run.start ??= 0;
  run.wrong = wrong;
  run.because = wrong ? contradicted(wrong) : null;
  run.failedAt = failedAt;
  run.messages = run.events.filter((e) => e.t === "msg");
  run.lines ??= run.events.map((e) => ({ at: e.at, text: tell(e), wrong: isWrong(e) })).filter((l) => l.text);
  run.steps = [...new Set(run.lines.map((l) => l.at))];
  $("scrub").min = run.start;
  $("scrub").max = run.end;
  drawOps();
}

/** The newest write of the same key that was confirmed before this read began. */
function contradicted(op) {
  if (op.do !== "get") return null;
  return run.ops
    .filter((o) => o.do === "put" && o.key === op.key && o.said?.value !== undefined && o.end < op.start)
    .reduce((best, o) => (best && best.end > o.end ? best : o), null);
}

/** A live cluster does much within one millisecond, a simulated one does not. */
export const ms = (ns) =>
  `${(ns / MS).toLocaleString("en", { minimumFractionDigits: run?.digits ?? 0, maximumFractionDigits: run?.digits ?? 0 })} ms`;
export const who = (op) => (op.client === 0 ? "the final check" : `client ${op.client}`);

export function heard(said) {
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
export function tell(e) {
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

export function seek(at) {
  now = Math.min(Math.max(at, run.start), run.end);
  $("scrub").value = now;
  $("clock").textContent = ms(now);
  drawCluster();
  drawLog();
  $("ops").querySelector(".cursor")?.setAttribute("transform", `translate(${opsX(now)} 0)`);
  run.onSeek?.(now);
}

export function play() {
  if (now >= run.end) seek(run.start);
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

export function pause() {
  cancelAnimationFrame(playing);
  playing = null;
  $("play").textContent = "Play";
}

function step(forward) {
  pause();
  seek((forward ? run.steps.find((at) => at > now) : run.steps.findLast((at) => at < now)) ?? (forward ? run.end : run.start));
}

// ---- Drawing ----

export function svg(name, attributes, text) {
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

const opsX = (at) => 8 + ((at - run.start) / (run.end - run.start)) * ($("ops").clientWidth - 16);

/** The requests of every client, one row for each that overlaps another. */
function drawOps() {
  if (!run) return;
  const key = run.wrong?.key;
  $("ops-title").textContent = key ? `Requests for “${key}”, by client` : "Requests, by client";
  const ops = run.ops.filter((o) => (key ? o.key === key : o.do !== "open"));
  const picture = [];
  let y = 0;
  for (const client of [...new Set(ops.map((o) => o.client))].sort((a, b) => a - b)) {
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

$("play").onclick = () => (playing === null ? play() : pause());
$("back").onclick = () => step(false);
$("next").onclick = () => step(true);
$("scrub").oninput = () => {
  pause();
  seek(Number($("scrub").value));
};
new ResizeObserver(drawOps).observe($("ops"));

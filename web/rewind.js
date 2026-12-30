// Draws a recording of a real cluster, replayed by the simulator. The simulator decides what
// happened and what was wrong. This file only shows it.
import { $, MS, load, ms, now, pause, run, seek, svg } from "./player.js";

/** A run this short is told whole. Of a longer one, this much around the moment looked at. */
const WHOLE = 30_000 * MS;
const WHOLE_STEPS = 5_000;
const AROUND = 1_000 * MS;

let bytes = null;
let name = "demo.chronos";
/** The run as it is shown now, and as it was recorded. Both are answers of the simulator. */
let shown = null;
let recorded = null;
let late = null; // { step, by } with `by` in milliseconds
let worker = null;
let job = 0;

// ---- Asking the simulator ----

/** One run of the simulator. A new question drops the unfinished one. */
function ask(args) {
  return new Promise((resolve, reject) => {
    worker ??= new Worker("worker.js", { type: "module" });
    const mine = ++job;
    const fail = (message) => {
      worker?.terminate();
      worker = null;
      reject(new Error(message));
    };
    worker.onerror = () => fail("The simulator could not be loaded.");
    worker.onmessage = ({ data }) => {
      if (data.job !== undefined && data.job !== mine) return;
      if (data.error) fail(data.error);
      else resolve(data.rewound);
    };
    worker.postMessage({ recording: bytes, args, job: mine });
  });
}

const changes = () => [
  ...($("fix").checked ? ["--fix"] : []),
  ...(late ? ["--late", String(late.step), "--by", String(late.by)] : []),
];

const part = ([from, to]) => ["--from", String(Math.floor(from / MS)), "--to", String(Math.ceil(to / MS))];

/** Runs the recording with the chosen changes and shows the part around `at`. */
async function update(at) {
  pause();
  $("notice").textContent = "Running.";
  try {
    if (!recorded) recorded = await ask([]);
    const whole = recorded.end <= WHOLE && recorded.steps <= WHOLE_STEPS;
    let changed = changes().length > 0 ? await ask(changes()) : recorded;
    at ??= changed.changed?.at ?? changed.wrong[0]?.at ?? 0;
    const window = whole ? [0, recorded.end] : [Math.max(0, at - AROUND), at + AROUND];
    const args = part(window);
    changed = await ask([...changes(), ...args]);
    const before = changes().length > 0 ? await ask(args) : changed;
    recorded = before;
    shown = changed;
    $("notice").textContent = "";
    draw(window, at);
  } catch (error) {
    $("notice").textContent = error.message;
    // What was asked for cannot be done, so go back to what is on the page.
    late = null;
    $("fix").checked = shown?.fix ?? false;
  }
}

function open(data, called) {
  bytes = data;
  name = called;
  recorded = shown = late = null;
  $("fix").checked = false;
  $("run").hidden = true;
  update();
}

async function demo() {
  $("notice").textContent = "Loading.";
  const response = await fetch("demo.chronos");
  if (!response.ok) {
    $("notice").textContent = `demo.chronos: HTTP ${response.status}`;
    return;
  }
  open(new Uint8Array(await response.arrayBuffer()), "web/demo.chronos");
}

// ---- Showing it ----

function draw([from, to], at) {
  $("run").hidden = false;
  $("fix").disabled = !shown.bug;
  $("about").textContent =
    `${shown.processes} processes, ${shown.nodes} nodes, ${shown.steps} steps, ${(shown.end / 1e9).toFixed(1)} s. ` +
    (shown.bug ? `The nodes ran with the planted bug ${shown.bug}.` : "No bug was planted.") +
    (shown.gap ? ` The recording is not complete: ${shown.gap}.` : "");

  const ops = [];
  for (const op of shown.ops) ops[op.id] = op;
  // The nodes as they were when the part that is told begins.
  const before = new Map();
  for (const mark of shown.marks) if (mark.at < from) before.set(mark.node, mark);
  const events = [...[...before.values()].map((mark) => ({ ...mark, t: "node", at: from })), ...shown.events];
  const wrong = shown.wrong.find((w) => w.at >= from && w.at <= to && ops[w.op]);
  const lines = shown.told.map((t) => ({
    at: t.at,
    text: `Node ${t.node} ${t.got}${t.did.length ? `: ${t.did.join(", ")}` : ""}`,
    wrong: false,
  }));
  const end = Math.min(to, shown.end);
  const timeline = { nodes: shown.nodes, start: from, end, events, ops: ops, lines, digits: 1, onSeek: showStep };
  load(timeline, wrong ? ops[wrong.op] : null, wrong?.at ?? null);

  drawOverview();
  showVerdict();
  $("command").textContent =
    `cargo run --release -p chronos-sim --features mutants -- \\\n  --rewind ${[name, ...changes()].join(" ")}`;
  seek(at);
}

/** Goes to a moment, and asks for another part first if this one is not on the page. */
function go(at) {
  if (at >= run.start && at <= run.end) {
    pause();
    seek(at);
  } else {
    update(at);
  }
}

function jump(label, at) {
  const button = Object.assign(document.createElement("button"), { type: "button", textContent: label });
  button.onclick = () => {
    go(at);
    $("transport").scrollIntoView({ block: "start" });
  };
  $("jumps").append(button);
}

function showVerdict() {
  const { changed, wrong, wrongs, same, steps, unjudged } = shown;
  const count = (n) => `${n} impossible answer${n === 1 ? "" : "s"}`;
  $("jumps").replaceChildren();
  $("verdict").className = wrongs > 0 ? "failed" : "";
  if (changed) {
    $("verdict-title").textContent = `History changes at ${ms(changed.at)}`;
    const was = recorded.told.find((t) => t.step === changed.step);
    $("verdict-text").textContent =
      `Node ${changed.node} ${changed.got}. ` +
      (was ? `Then it ${was.did.join(", and ") || "did nothing"}. ` : "") +
      `Now it ${changed.did.join(", and ") || "does nothing"}.`;
    $("verdict-detail").textContent =
      `${same} steps are as recorded, the rest is simulated. ${count(recorded.wrongs)} then, ${count(wrongs)} now.`;
    jump("Show the first change", changed.at);
  } else if (late) {
    // Nothing is compared step by step here: a later message alone shifts every step after it.
    const leaders = (run) => run.marks.filter((mark) => mark.up && mark.role === "leader").length;
    const same = leaders(shown) === leaders(recorded) && wrongs === recorded.wrongs;
    $("verdict-title").textContent = same ? "The late message did not change the story" : "The late message changes history";
    $("verdict-text").textContent =
      `A node became leader ${leaders(recorded)} times then, ${leaders(shown)} times now. ` +
      `${count(recorded.wrongs)} then, ${count(wrongs)} now.`;
    $("verdict-detail").textContent = `${shown.same} steps are as recorded, the rest is simulated.`;
  } else {
    $("verdict-title").textContent = wrongs > 0 ? `Clients got ${count(wrongs)}` : "Every answer was right";
    $("verdict-text").textContent = wrongs > 0 ? `${wrong[0].text.replace(/^c/, "C")}.` : "";
    $("verdict-detail").textContent = `${same} of ${steps} steps are the same as they were on the real cluster.`;
  }
  if (unjudged) $("verdict-detail").textContent += " Some answers could not be judged.";
  if (wrong[0]) jump("Show the first impossible answer", wrong[0].at);
}

/** Who led when, for what was recorded and for what is shown instead. */
function drawOverview() {
  const box = $("overview");
  const width = box.clientWidth;
  const x = (at) => 90 + (at / shown.end) * (width - 98);
  const picture = [];
  let y = 0;
  const lanes = changes().length > 0 ? [["Recorded", recorded], ["Changed", shown]] : [["Recorded", recorded]];
  for (const [title, told] of lanes) {
    picture.push(svg("text", { x: 0, y: y + 12 }, title));
    y += 18;
    for (let node = 0; node < told.nodes; node++, y += 16) {
      picture.push(svg("text", { x: 8, y: y + 10 }, `Node ${node}`));
      picture.push(svg("rect", { x: x(0), y: y + 5, width: width - 98, height: 1, class: "lane" }));
      const marks = told.marks.filter((mark) => mark.node === node);
      marks.forEach((mark, i) => {
        const look = !mark.up ? "open" : mark.role === "leader" ? "put" : null;
        const end = marks[i + 1]?.at ?? shown.end;
        if (look) {
          const size = Math.max(1, x(end) - x(mark.at));
          picture.push(svg("rect", { x: x(mark.at), y, width: size, height: 11, rx: 2, class: look }));
        }
      });
    }
    for (const w of told.wrong) {
      picture.push(svg("rect", { x: x(w.at), y, width: 2, height: 9, class: "wrong" }));
    }
    y += 16;
  }
  if (shown.changed) {
    picture.push(svg("line", { x1: x(shown.changed.at), x2: x(shown.changed.at), y1: 0, y2: y, class: "split" }));
  }
  picture.push(svg("line", { y1: 0, y2: y, class: "cursor" }));
  box.setAttribute("height", y);
  box.replaceChildren(...picture);
  box.onclick = (event) => {
    const part = (event.clientX - box.getBoundingClientRect().left - 90) / (width - 98);
    go(Math.min(Math.max(part, 0), 1) * shown.end);
  };
  box.place = (at) => box.querySelector(".cursor").setAttribute("transform", `translate(${x(at)} 0)`);
  // A resize draws this again, away from any step.
  box.place(now);
}

let step = null;

function showStep(at) {
  $("overview").place?.(at);
  step = shown.told.findLast((t) => t.at <= at) ?? null;
  $("step").textContent = step
    ? `Step ${step.step} at ${ms(step.at)}: node ${step.node} ${step.got}. ${step.did.length ? `It ${step.did.join(", and ")}.` : ""}`
    : "Nothing has happened yet.";
  // Only a step that happened as recorded can be made to happen later.
  $("delay").hidden = !(step?.message && (!shown.changed || step.step < shown.changed.step) && !late);
  $("late").hidden = !late;
  if (late) $("late").firstElementChild.textContent = `The message of step ${late.step} arrives ${late.by} ms late.`;
}

// ---- Controls ----

$("controls").onsubmit = (event) => event.preventDefault();
$("fix").onchange = () => {
  late = null;
  update();
};
$("delay").onsubmit = (event) => {
  event.preventDefault();
  const by = Number($("by").value);
  if (!step || !(by >= 0)) return;
  late = { step: step.step, by };
  update(step.at);
};
$("late").querySelector("button").onclick = () => {
  const at = shown.told.find((t) => t.step === late.step)?.at;
  late = null;
  update(at);
};
$("file").onchange = async () => {
  const file = $("file").files[0];
  if (file) open(new Uint8Array(await file.arrayBuffer()), file.name);
};
$("demo").onclick = demo;
new ResizeObserver(() => shown && drawOverview()).observe($("overview"));

demo();

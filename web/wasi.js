// The few system calls that chronos-sim makes. It gets arguments and input and prints text. There
// are no files, no clock and no randomness here, so a run depends on those alone.

const BAD_FILE = 8;
const NOT_SUPPORTED = 52;

class Exit extends Error {
  constructor(code) {
    super(`exit ${code}`);
    this.code = code;
  }
}

/** Runs the command once in a fresh instance. Throws if it crashes. */
export function run(module, args, input = new Uint8Array()) {
  const encoder = new TextEncoder();
  const argv = ["chronos-sim", ...args].map((arg) => encoder.encode(`${arg}\0`));
  const printed = { 1: [], 2: [] };
  let memory;
  let taken = 0;
  // The memory moves when it grows, so take a new view for every call.
  const view = () => new DataView(memory.buffer);
  const text = (fd) => new TextDecoder().decode(join(printed[fd]));

  const calls = {
    args_sizes_get(count, size) {
      view().setUint32(count, argv.length, true);
      view().setUint32(size, argv.reduce((sum, arg) => sum + arg.length, 0), true);
      return 0;
    },
    args_get(pointers, buffer) {
      for (const arg of argv) {
        view().setUint32(pointers, buffer, true);
        new Uint8Array(memory.buffer).set(arg, buffer);
        pointers += 4;
        buffer += arg.length;
      }
      return 0;
    },
    environ_sizes_get(count, size) {
      view().setUint32(count, 0, true);
      view().setUint32(size, 0, true);
      return 0;
    },
    environ_get: () => 0,
    fd_write(fd, parts, count, written) {
      if (!printed[fd]) return BAD_FILE;
      let total = 0;
      for (let i = 0; i < count; i++) {
        const start = view().getUint32(parts + 8 * i, true);
        const length = view().getUint32(parts + 8 * i + 4, true);
        printed[fd].push(new Uint8Array(memory.buffer).slice(start, start + length));
        total += length;
      }
      view().setUint32(written, total, true);
      return 0;
    },
    fd_read(fd, parts, count, read) {
      if (fd !== 0) return BAD_FILE;
      let total = 0;
      for (let i = 0; i < count; i++) {
        const start = view().getUint32(parts + 8 * i, true);
        const piece = input.subarray(taken, taken + view().getUint32(parts + 8 * i + 4, true));
        new Uint8Array(memory.buffer).set(piece, start);
        taken += piece.length;
        total += piece.length;
      }
      view().setUint32(read, total, true);
      return 0;
    },
    // Ends the list of directories that the program may open: there are none.
    fd_prestat_get: () => BAD_FILE,
    proc_exit(code) {
      throw new Exit(code);
    },
  };
  const imports = {};
  for (const { module: from, name } of WebAssembly.Module.imports(module)) {
    imports[from] ??= {};
    imports[from][name] = calls[name] ?? (() => NOT_SUPPORTED);
  }

  const instance = new WebAssembly.Instance(module, imports);
  memory = instance.exports.memory;
  let code = 0;
  try {
    instance.exports._start();
  } catch (error) {
    if (!(error instanceof Exit)) {
      throw new Error(text(2).trim() || error.message);
    }
    code = error.code;
  }
  return { code, out: text(1), err: text(2) };
}

function join(chunks) {
  const all = new Uint8Array(chunks.reduce((sum, chunk) => sum + chunk.length, 0));
  let at = 0;
  for (const chunk of chunks) {
    all.set(chunk, at);
    at += chunk.length;
  }
  return all;
}

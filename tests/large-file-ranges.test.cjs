// 大附件按范围读取：雜湊、上传都不整份读入内存；模拟各平台对 Range 请求的不同应答（无网络、不写盘）
// Large attachments are read in ranges, for hashing and for uploading, never loaded whole. The platforms'
// different answers to Range requests are simulated (no network, nothing written to disk).
const fs = require("node:fs");
const vm = require("node:vm");
const path = require("node:path");
const assert = require("node:assert/strict");
const ts = require("typescript");

const root = path.join(__dirname, "..");
const MiB = 1024 * 1024;
const noop = () => {};
const compile = (file) => ts.transpileModule(fs.readFileSync(path.join(root, file), "utf8"), {
  compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022 },
}).outputText;

let respond; // (offset, length) => Response
let requests = [];
let fireTimers = false;
const windowStub = {
  setTimeout: (fn, ms) => (ms > 0 ? (fireTimers ? setTimeout(fn, 5) : 0) : setImmediate(fn)),
  clearTimeout: (id) => { if (id) clearTimeout(id); },
};
const run = (file, requireStub) => {
  const mod = { exports: {} };
  vm.runInNewContext(compile(file), {
    module: mod, exports: mod.exports, console, window: windowStub, AbortController, TextEncoder, TextDecoder,
    Uint8Array, ArrayBuffer, DataView, Error, Promise, require: requireStub,
  });
  return mod.exports;
};
const bypass = {
  dump: noop, dumpError: noop,
  nativeFetch: async (_url, init) => {
    const [, from, to] = /bytes=(\d+)-(\d+)/.exec(init.headers.Range);
    requests.push([Number(from), Number(to) - Number(from) + 1]);
    return respond(Number(from), Number(to) - Number(from) + 1, init.signal);
  },
};
const helpers = run("src/lib/utils/helpers.ts", (id) => {
  if (id === "../helpers_obsidian_bypass") return bypass;
  return new Proxy({}, { get: (_t, k) => (k === "__esModule" ? true : class {}) });
});

const makeFile = (size) => {
  const bytes = new Uint8Array(size);
  let x = 12345;
  for (let i = 0; i < size; i++) { x = (x * 1103515245 + 12345) & 0x7fffffff; bytes[i] = x >> 16; }
  return bytes;
};
const roll = (parts) => {
  let hash = 0;
  for (const p of parts) for (let i = 0; i < p.length; i++) hash = ((hash << 5) - hash + p[i]) | 0;
  return String(hash);
};
const streamOf = (bytes, step, stats) => {
  let at = 0;
  return new ReadableStream({
    pull(c) {
      if (at >= bytes.length) return c.close();
      const chunk = bytes.slice(at, at + step);
      at += step;
      if (stats) stats.sent += chunk.length;
      c.enqueue(chunk);
    },
  }, { highWaterMark: 0 });
};
const platforms = {
  "range with status 206": (b) => (o, n) => new Response(streamOf(b.subarray(o, o + n), 700_001), {
    status: 206, headers: { "Content-Range": `bytes ${o}-${o + n - 1}/${b.length}` },
  }),
  "range with status 200 (desktop)": (b) => (o, n) => new Response(streamOf(b.subarray(o, o + n), 700_001), { status: 200 }),
  "whole file with status 200 (iOS)": (b) => () => new Response(streamOf(b, 700_001), { status: 200 }),
  "whole file in one piece": (b) => () => new Response(streamOf(b, b.length), { status: 200 }),
  "whole file, no stream support": (b) => () => ({ status: 200, body: null, headers: new Headers(), arrayBuffer: async () => b.slice().buffer }),
  "range longer than requested": (b) => (o, n) => new Response(b.slice(o, o + n + 9), { status: 206 }),
};
const appFor = (bytes, extra = {}) => ({
  vault: {
    adapter: {
      stat: async () => ({ type: "file", size: bytes.length, mtime: 1 }),
      getResourcePath: (p) => "app://" + p,
      readBinary: async () => { throw new Error("must not read the whole file"); },
    },
    readBinary: async () => { throw new Error("must not read the whole file"); },
    ...extra,
  },
});

(async () => {
  const S = 5 * MiB;
  for (const size of [10 * MiB + 1, 12 * MiB, 19 * MiB + 262_833]) {
    const bytes = makeFile(size);
    const mid = Math.floor(size / 2) - Math.floor(S / 2);
    const expected = roll([bytes.subarray(0, S), bytes.subarray(mid, mid + S), bytes.subarray(size - S)]);
    assert.equal(await helpers.hashArrayBuffer(bytes.buffer), expected);
    for (const [name, server] of Object.entries(platforms)) {
      requests = [];
      respond = server(bytes);
      assert.equal(await helpers.hashFileAsync(appFor(bytes), "a.pdf"), expected, `${name}, ${size} bytes`);
      if (name.startsWith("whole") && size > 15 * MiB) assert.equal(requests.length, 1, `${name}: one request is enough`);
    }
  }
  const bytes = makeFile(19 * MiB + 262_833);

  // 读取失败、文件变短、超时：抛错，不退回整份读取 / Failure, a shortened file, a timeout: throw, no whole-file fallback
  for (const [name, server] of Object.entries({
    "error status": () => new Response(null, { status: 404 }),
    "wrong range": (o, n) => new Response(bytes.slice(0, n), { status: 206, headers: { "Content-Range": `bytes 0-${n - 1}/9` } }),
    "shorter file": () => new Response(bytes.slice(0, 11 * MiB), { status: 200 }),
  })) {
    respond = server;
    if (name === "wrong range") respond = (o, n) => server(o, n);
    await assert.rejects(helpers.hashFileAsync(appFor(bytes), "a.pdf"), (e) => !/whole file/.test(e.message), name);
  }
  fireTimers = true;
  let aborted = false;
  respond = (_o, _n, signal) => { signal.addEventListener("abort", () => { aborted = true; }); return new Promise(noop); };
  await assert.rejects(helpers.hashFileAsync(appFor(bytes), "a.pdf"), /Timed out/);
  assert.equal(aborted, true);
  fireTimers = false;

  { // 逐片读取：整个文件的应答只请求一次，且不会提前读完；中断后重新请求
    // Chunk by chunk: a whole-file reply is requested once and not drained ahead; a broken stream is requested again
    const stats = { sent: 0 };
    requests = [];
    respond = () => new Response(streamOf(bytes, 300_000, stats), { status: 200 });
    const reader = new helpers.FileRangeReader(appFor(bytes), "a.pdf");
    assert.deepEqual(Buffer.from(await reader.read(0, MiB)), Buffer.from(bytes.subarray(0, MiB)));
    assert.ok(stats.sent < 2 * MiB, "the rest is not read ahead");
    assert.deepEqual(Buffer.from(await reader.read(MiB, MiB)), Buffer.from(bytes.subarray(MiB, 2 * MiB)));
    assert.equal(requests.length, 1);
    reader.next = async () => { throw new Error("stream lost"); };
    reader.rest = new Uint8Array(0);
    assert.deepEqual(Buffer.from(await reader.read(2 * MiB, MiB)), Buffer.from(bytes.subarray(2 * MiB, 3 * MiB)));
    assert.equal(requests.length, 2);
    reader.close();
  }

  // --- operator_file: 上传与改时间 / uploading and setting times ---
  class TFile { constructor(p, size) { this.path = p; this.stat = { size, mtime: 1, ctime: 1 }; } }
  const platform = { isMobile: true };
  const ops = run("src/lib/sync/operator_file.ts", (id) => {
    if (id === "obsidian") return { TFile, normalizePath: (p) => p, Platform: platform };
    if (id === "../utils/helpers") {
      return {
        ...helpers, dump: noop, dumpError: noop, sleep: async () => {}, isLargeBinarySyncRisk: () => false, isPathExcluded: () => false,
        logMemorySnapshot: noop, hashContent: (p) => p,
      };
    }
    if (id.includes("sync_log_manager")) return { SyncLogManager: { getInstance: () => ({ addLog: noop, addOrUpdateLog: noop }) } };
    return {};
  });
  const pluginFor = (content, vaultExtra) => {
    const file = new TFile("a.pdf", content.length);
    const done = {};
    done.promise = new Promise((resolve) => { done.resolve = resolve; });
    const plugin = {
      settings: { syncEnabled: true }, frames: [], done,
      app: { ...appFor(content, { getFileByPath: () => file, getName: () => "v", ...vaultExtra }), loadLocalStorage: () => null, saveLocalStorage: noop },
      syncState: { pendingFilePushPageIndex: new Map(), announcedUploads: new Map() }, pendingUploadHashes: new Map(),
      totalChunksToUpload: 0, uploadedChunksCount: 0, fileSyncTasks: { failed: 0 }, lastSyncMtime: new Map(),
      recordSyncCompleted: () => done.resolve(), addIgnoredFile: noop, removeIgnoredFile: noop,
      lockManager: { withLock: async (_p, fn) => fn() },
      localStorageManager: { savePending: noop, getMetadata: () => 0, setMetadata: noop, loadPending: () => new Map() },
      fileHashManager: { setFileHash: noop },
      concurrencyLimiter: { waitForSlot: async () => true, releaseSlot: noop },
      websocket: {
        SendBinary: async (frame, _prefix, before, after) => {
          if (before()) return "cancelled";
          plugin.frames.push(frame);
          after();
          const index = new DataView(frame.buffer).getUint32(36);
          if ((index + 1) * MiB >= content.length) setImmediate(done.resolve);
          return "sent";
        },
      },
    };
    return plugin;
  };
  const message = { path: "a.pdf", pathHash: "ph", sessionId: "s".repeat(36), chunkSize: MiB };
  const received = (plugin) => Buffer.concat(plugin.frames.map((f) => Buffer.from(f.subarray(40))));
  for (const name of ["range with status 200 (desktop)", "whole file with status 200 (iOS)"]) {
    respond = platforms[name](bytes);
    const plugin = pluginFor(bytes);
    await ops.receiveFileUpload(message, plugin);
    await plugin.done.promise;
    assert.equal(plugin.frames.length, 20);
    assert.ok(received(plugin).equals(Buffer.from(bytes)), `uploaded content is identical: ${name}`);
  }
  { // 逐片读取期间文件变化：不发最后一片，改为重新询问 / Changed while it is read: the last chunk is held back and the file is announced again
    respond = platforms["range with status 200 (desktop)"](bytes);
    const plugin = pluginFor(bytes);
    let mtime = 1;
    const announced = [];
    plugin.app.vault.adapter.stat = async () => ({ type: "file", size: bytes.length, mtime });
    plugin.syncState.announcedUploads.set("a.pdf", { hash: await helpers.hashFileAsync(plugin.app, "a.pdf"), mtime: 1, size: bytes.length });
    plugin.pendingFileDeleteAcks = new Set();
    Object.assign(plugin.fileHashManager, { getPathHash: () => null, getValidHash: () => null });
    plugin.websocket.SendMessage = (action, data) => announced.push([action, data.mtime]);
    const send = plugin.websocket.SendBinary;
    plugin.websocket.SendBinary = async (...args) => { mtime = 2; return send(...args); };
    await ops.receiveFileUpload(message, plugin);
    await plugin.done.promise;
    for (let i = 0; i < 200 && !announced.length; i++) await new Promise((r) => setTimeout(r, 5));
    assert.equal(plugin.frames.length, 19);
    assert.deepEqual(announced, [["FileUploadCheck", 2]]);
  }
  { // 小文件仍一次读入 / Small files are still read at once
    const small = makeFile(2 * MiB + 5);
    const plugin = pluginFor(small, { readBinary: async () => small.slice().buffer });
    plugin.app.vault.adapter.readBinary = async () => small.slice().buffer;
    respond = () => { throw new Error("no range request expected"); };
    await ops.receiveFileUpload(message, plugin);
    await plugin.done.promise;
    assert.ok(received(plugin).equals(Buffer.from(small)));
  }
  { // 桌面端改时间不读写内容 / Desktop sets the times without reading or writing the content
    platform.isMobile = false;
    const calls = [];
    const plugin = pluginFor(bytes, {
      append: async (file, data, options) => calls.push([file.path, data, { ...options }]),
      modifyBinary: async () => { throw new Error("must not rewrite"); },
    });
    await ops.receiveFileSyncMtime({ path: "a.pdf", mtime: 77, ctime: 66, lastTime: 5 }, plugin);
    assert.deepEqual(calls, [["a.pdf", "", { ctime: 66, mtime: 77 }]]);
    assert.equal(plugin.fileSyncTasks.failed, 0);
  }
  console.log("large file range tests passed");
})().catch((e) => { console.error(e); process.exitCode = 1; });

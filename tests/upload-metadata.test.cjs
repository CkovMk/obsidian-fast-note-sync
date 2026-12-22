// 服务端记录的哈希、大小、修改时间必须与上传内容出自同一时刻（内存 Vault，无网络）
// The hash, size and mtime the server records must belong to the content that is uploaded (in-memory vault, no network)
const fs = require("node:fs");
const vm = require("node:vm");
const path = require("node:path");
const assert = require("node:assert/strict");
const ts = require("typescript");

const root = path.join(__dirname, "..");
const noop = () => {};
class TFile { constructor(p, stat) { this.path = p; this.stat = { ctime: 1, ...stat }; } }
const load = (file, requireStub) => {
  const mod = { exports: {} };
  const code = ts.transpileModule(fs.readFileSync(path.join(root, file), "utf8"), {
    compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022 },
  }).outputText;
  vm.runInNewContext(code, {
    module: mod, exports: mod.exports, console, Uint8Array, ArrayBuffer, DataView, TextEncoder, TextDecoder, AbortController,
    window: { setTimeout: (fn, delay) => delay === 60000 ? null : setImmediate(fn), clearTimeout: clearImmediate },
    require: requireStub,
  });
  return mod.exports;
};
const helpers = load("src/lib/utils/helpers.ts", (id) => id === "../helpers_obsidian_bypass"
  ? { dump: noop, dumpError: noop }
  : new Proxy({}, { get: (_t, k) => (k === "__esModule" ? true : class {}) }));
const ops = load("src/lib/sync/operator_file.ts", (id) => {
  if (id === "obsidian") return { TFile, normalizePath: (p) => p, Platform: { isMobile: false } };
  if (id === "../utils/helpers") {
    return {
      ...helpers, dump: noop, dumpError: noop, sleep: async () => {}, isLargeBinarySyncRisk: () => false, isPathExcluded: () => false,
      logMemorySnapshot: noop, hashContent: (p) => "ph:" + p, getSafeCtime: () => 1,
    };
  }
  if (id.includes("sync_log_manager")) return { SyncLogManager: { getInstance: () => ({ addLog: noop, addOrUpdateLog: noop }) } };
  return {};
});

const bytes = (text) => new TextEncoder().encode(text);
const hashOf = (text) => helpers.hashArrayBuffer(bytes(text).slice().buffer);

function fixture(text) {
  ops.clearUploadQueue();
  const disk = { data: bytes(text), mtime: 100, onRead: null };
  const file = new TFile("a.xlsx", { size: disk.data.length, mtime: 100 });
  const cache = new Map();
  const base = new Map();
  const f = { disk, file, cache, base, checks: [], uploads: [], records: [] };
  const read = async () => {
    const data = disk.data;
    if (disk.onRead) disk.onRead();
    return data.slice().buffer;
  };
  f.write = (next, mtime, indexed = true) => {
    disk.data = bytes(next);
    disk.mtime = mtime;
    if (indexed) Object.assign(file.stat, { size: disk.data.length, mtime });
  };
  f.plugin = {
    settings: { syncEnabled: true, vault: "v" },
    app: {
      vault: {
        getFileByPath: () => file, getName: () => "v", readBinary: read,
        adapter: { stat: async () => ({ type: "file", size: disk.data.length, mtime: disk.mtime, ctime: 1 }), readBinary: read },
      },
      loadLocalStorage: () => null, saveLocalStorage: noop,
    },
    syncState: { pendingFilePushPageIndex: new Map(), announcedUploads: new Map() },
    pendingUploadHashes: new Map(), pendingFileDeleteAcks: new Set(), lastSyncMtime: new Map(),
    totalChunksToUpload: 0, uploadedChunksCount: 0, fileSyncTasks: { failed: 0 },
    addIgnoredFile: noop, removeIgnoredFile: noop, recordSyncCompleted: noop, isIgnoredFile: () => false,
    lockManager: { withLock: async (_p, fn) => fn() },
    localStorageManager: { savePending: noop, loadPending: () => new Map(), getMetadata: () => 0, setMetadata: noop },
    fileHashManager: {
      getPathHash: (p) => base.get(p) ?? null,
      getValidHash: (p, mtime, size) => { const c = cache.get(p); return c && c.mtime === mtime && c.size === size ? c.hash : null; },
      setFileHash: (p, hash, mtime, size) => { cache.set(p, { hash, mtime, size }); base.set(p, hash); },
      bulkSetFromScanned: (map) => map.forEach((v, p) => cache.set(p, v)),
    },
    concurrencyLimiter: { waitForSlot: async () => true, releaseSlot: noop },
    websocket: {
      // 简化的服务端：收到询问即要求上传，收齐后按询问时的数据记录 / Minimal server: asks for the upload, records what it was told
      SendMessage: (action, data, _before, after) => {
        if (action === "FileUploadCheck") f.checks.push({ ...data });
        after?.();
      },
      SendBinary: async (frame, _prefix, before, after) => {
        if (before()) return "cancelled";
        after();
        const told = f.checks.at(-1);
        f.records.push({ hash: told.contentHash, size: told.size, mtime: told.mtime, content: new TextDecoder().decode(frame.subarray(40)) });
        return "sent";
      },
    },
  };
  f.settle = async () => { for (let i = 0; i < 40; i++) await new Promise(setImmediate); };
  f.upload = async () => {
    await ops.receiveFileUpload({ path: "a.xlsx", pathHash: "ph", sessionId: "s".repeat(36), chunkSize: 1 << 20 }, f.plugin);
    await f.settle();
  };
  f.consistent = async (text) => {
    const r = f.records.at(-1);
    assert.deepEqual(r, { hash: await hashOf(text), size: text.length, mtime: f.disk.mtime, content: text });
  };
  return f;
}

(async () => {
  { // 正常上传：询问、内容、确认后的缓存一致 / Normal upload: announcement, content and the cache after the Ack agree
    const f = fixture("first");
    await ops.fileModify(f.file, f.plugin);
    await f.upload();
    await f.consistent("first");
    ops.receiveFileUploadAck({ path: "a.xlsx" }, f.plugin);
    assert.deepEqual({ ...f.cache.get("a.xlsx") }, { hash: await hashOf("first"), mtime: 100, size: 5 });
    assert.equal(f.plugin.syncState.announcedUploads.size, 0);
  }
  { // Obsidian 的文件索引落后于磁盘：以磁盘为准 / Obsidian's file index lags behind the disk: the disk counts
    const f = fixture("a much longer old version");
    f.write("short", 200, false);
    await ops.fileModify(f.file, f.plugin);
    assert.deepEqual([f.checks[0].size, f.checks[0].mtime, f.checks[0].contentHash], [5, 200, await hashOf("short")]);
  }
  { // 计算哈希期间文件变化：重算 / The file changes while it is hashed: hashed again
    const f = fixture("before");
    f.disk.onRead = () => { f.disk.onRead = null; f.write("after it", 200); };
    await ops.fileModify(f.file, f.plugin);
    assert.deepEqual([f.checks[0].size, f.checks[0].contentHash], [8, await hashOf("after it")]);
    await f.upload();
    ops.receiveFileUploadAck({ path: "a.xlsx" }, f.plugin);
    f.write("changes again", 300);
    f.disk.onRead = () => f.write("x".repeat(f.disk.data.length + 1), f.disk.mtime + 1);
    await assert.rejects(ops.fileModify(f.file, f.plugin), /keeps changing/);
    assert.equal(f.checks.length, 1, "nothing is announced while the file keeps changing");
  }
  { // 询问之后、上传之前改了文件：不上传，重新询问 / Changed between the check and the upload: not uploaded, announced again
    const f = fixture("first");
    await ops.fileModify(f.file, f.plugin);
    f.write("second version", 200, false);
    await ops.fileModify(f.file, f.plugin);
    assert.equal(f.checks.length, 1, "only one check for the path is in flight");
    await f.upload();
    assert.equal(f.records.length, 0, "new content is not stored under the old hash and size");
    assert.equal(f.checks.length, 2);
    await f.upload();
    await f.consistent("second version");
    assert.equal(f.plugin.totalChunksToUpload, 1);
  }
  { // 读取内容期间改了文件 / Changed while the content is being read
    const f = fixture("first");
    await ops.fileModify(f.file, f.plugin);
    f.disk.onRead = () => { f.disk.onRead = null; f.write("later", 200); };
    await f.upload();
    assert.equal(f.records.length, 0);
    await f.upload();
    await f.consistent("later");
  }
  { // 缓存的哈希有误（旧版算法）：改正后重新询问，不会反复 / A wrong cached hash (older algorithm) is corrected and announced once
    const f = fixture("first");
    f.cache.set("a.xlsx", { hash: "wrong", mtime: 100, size: 5 });
    await ops.fileModify(f.file, f.plugin);
    assert.equal(f.checks[0].contentHash, "wrong");
    await f.upload();
    assert.equal(f.records.length, 0);
    await f.upload();
    await f.consistent("first");
    assert.equal(f.checks.length, 2);
  }
  { // 等待确认期间又改了：旧哈希不得配上新的时间和大小 / Changed before the Ack: the old hash must not get the new mtime and size
    const f = fixture("first");
    await ops.fileModify(f.file, f.plugin);
    await f.upload();
    f.write("again", 300);
    await ops.fileModify(f.file, f.plugin);
    assert.equal(f.checks.length, 1, "the next edit waits for the current upload's acknowledgement");
    ops.receiveFileUploadAck({ path: "a.xlsx" }, f.plugin);
    await f.settle();
    assert.equal(f.plugin.fileHashManager.getValidHash("a.xlsx", 300, 5), null);
    assert.equal(f.base.get("a.xlsx"), await hashOf("first"));
    assert.equal(f.checks.at(-1).contentHash, await hashOf("again"));
  }
  console.log("upload metadata tests passed");
})().catch((e) => { console.error(e); process.exitCode = 1; });

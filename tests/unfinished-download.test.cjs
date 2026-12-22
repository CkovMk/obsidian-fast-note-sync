// 下载失败、断线或重启后，未完成的附件会在下一轮同步结束后重新请求（内存 Vault，无网络）
// After a failure, a lost connection or a restart, unfinished attachments are requested again once the next
// sync round has finished (in-memory vault, no network).
const fs = require("node:fs");
const vm = require("node:vm");
const path = require("node:path");
const assert = require("node:assert/strict");
const ts = require("typescript");

const root = path.join(__dirname, "..");
const source = fs.readFileSync(path.join(root, "src/lib/sync/operator_file.ts"), "utf8") +
  "\nexport { handleFileChunkDownloadComplete as testComplete };\n";
const code = ts.transpileModule(source, {
  compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2020 },
}).outputText;

const noop = () => {};
class TFile {
  constructor(p, size, mtime) { this.path = p; this.stat = { size, mtime, ctime: 1 }; }
}
let clock = 1_000_000;
class FakeDate extends Date { static now() { return clock; } }
let timers = [];
const runTimers = () => { const due = timers; timers = []; due.forEach((fn) => fn()); };

const load = () => {
  const mod = { exports: {} };
  vm.runInNewContext(code, {
    module: mod, exports: mod.exports, console, Date: FakeDate, Uint8Array, ArrayBuffer,
    window: { setTimeout: (fn) => timers.push(fn), clearTimeout: noop },
    require: (id) => {
      if (id === "obsidian") return { TFile, normalizePath: (p) => p, Platform: { isMobile: false } };
      if (id === "../utils/helpers") {
        return {
          dump: noop, dumpError: noop, sleep: async () => {}, isLargeBinarySyncRisk: () => false, isPathExcluded: () => false,
          checkAndNotifyCaseConflict: () => false, hashContent: (p) => "ph:" + p, getPluginDir: () => ".plugin",
          logMemorySnapshot: noop, vaultDelete: async (vault, file) => vault.trash(file),
          vaultTrash: async (vault, file) => vault.trash(file), hashFileAsync: async () => "local",
        };
      }
      if (id === "./remote_path_guard") return { blockAliasedRemoteMutation: () => false };
      if (id.includes("sync_log_manager")) return { SyncLogManager: { getInstance: () => ({ addLog: noop, addOrUpdateLog: noop }) } };
      return {};
    },
  });
  return mod.exports;
};

function fixture(store = new Map(), files = new Map()) {
  const ops = load();
  const sent = [];
  const vault = {
    getFileByPath: (p) => files.get(p) ?? null,
    getFolderByPath: () => ({}),
    getName: () => "v",
    createBinary: async (p, buf, o) => { files.set(p, new TFile(p, buf.byteLength, o?.mtime ?? clock)); },
    modifyBinary: async (f, buf, o) => { Object.assign(f.stat, { size: buf.byteLength }, o); },
    append: async (f, _text, o) => { Object.assign(f.stat, o); },
    rename: async (f, p) => { files.delete(f.path); f.path = p; files.set(p, f); },
    readBinary: async (f) => new ArrayBuffer(f.stat.size),
    trash: async (f) => { files.delete(f.path); },
    adapter: { exists: async () => false, stat: async (p) => { const f = files.get(p); return f ? { type: "file", ...f.stat } : null; } },
  };
  const plugin = {
    settings: { syncEnabled: true, cloudPreviewEnabled: false, vault: "v" },
    app: { vault, saveLocalStorage: noop },
    syncState: { activeSyncContext: "c", pendingFilePushPageIndex: new Map(), announcedUploads: new Map() },
    pendingUploadHashes: new Map(), pendingFileDeleteAcks: new Map(), pendingDeleteFilePaths: new Set(), pendingFileRenames: [],
    fileDownloadSessions: new Map(), lastSyncMtime: new Map(), lastSyncPathDeleted: new Set(), lastSyncPathRenamed: new Set(),
    totalFilesToDownload: 0, downloadedFilesCount: 0, fileSyncTasks: { failed: 0 },
    lockManager: { withLock: async (_p, fn) => fn() },
    addIgnoredFile: noop, removeIgnoredFile: noop, isIgnoredFile: () => false, recordSyncCompleted: noop,
    localStorageManager: {
      getMetadata: () => 0, setMetadata: noop,
      loadPending: (k) => new Map(store.get(k) || []),
      savePending: (k, map) => store.set(k, [...map]),
      clearPending: (k) => store.delete(k),
    },
    fileHashManager: { setFileHash: noop, removeFileHash: noop, getPathHash: () => null, getValidHash: () => null },
    concurrencyLimiter: { waitForSlot: async () => true, releaseSlot: noop, releaseFifoSlot: noop },
    websocket: { SendMessage: (action, data) => sent.push([action, data.path]) },
  };
  const requests = () => sent.filter((x) => x[0] === "FileChunkDownload").map((x) => x[1]);
  const offer = (p) => ops.receiveFileSyncUpdate({ vault: "v", path: p, pathHash: "ph:" + p, contentHash: "h", size: 3, mtime: 500, ctime: 1, lastTime: 10, pageIndex: 1 }, plugin);
  // 服务端回应并送达（complete）或在写盘前失败 / The server answers and delivers, or the download fails before writing
  const finish = async (p, complete = true) => {
    const temp = plugin.fileDownloadSessions.get("temp_" + p);
    plugin.fileDownloadSessions.delete("temp_" + p);
    const session = { ...temp, sessionId: "s", totalChunks: 1, tempDir: undefined, chunks: new Map(complete ? [[0, new ArrayBuffer(3)]] : []) };
    plugin.fileDownloadSessions.set("s", session);
    await ops.testComplete(session, plugin);
    plugin.fileDownloadSessions.delete("s");
  };
  return { ops, plugin, files, store, sent, requests, offer, finish };
}

(async () => {
  { // 失败后下一轮重新请求，成功后不再请求 / Requested again after a failure, not after a success
    const f = fixture();
    await f.offer("a.pdf");
    await f.finish("a.pdf", false);
    assert.equal(f.plugin.fileSyncTasks.failed, 1);
    assert.equal(await f.ops.retryUnfinishedDownloads(f.plugin), 1);
    assert.deepEqual(f.requests(), ["a.pdf", "a.pdf"]);
    assert.equal(await f.ops.retryUnfinishedDownloads(f.plugin), 0, "not requested twice while running");
    await f.finish("a.pdf");
    assert.ok(f.files.has("a.pdf"));
    assert.equal(await f.ops.retryUnfinishedDownloads(f.plugin), 0);
    runTimers();
    assert.equal(f.store.has("unfinishedDownloads"), false);
  }
  { // 断线清空会话、App 重启之后仍会请求 / Still requested after a lost connection and an app restart
    const first = fixture();
    await first.offer("a.pdf");
    await first.offer("b.pdf");
    assert.equal(timers.length, 1, "writes are batched");
    runTimers();
    const again = fixture(first.store, first.files);
    assert.equal(await again.ops.retryUnfinishedDownloads(again.plugin), 2);
    assert.deepEqual(again.requests(), ["a.pdf", "b.pdf"]);
  }
  { // 三次之后停止，一天后再试 / Stops after three tries, starts again a day later
    const f = fixture();
    await f.offer("a.pdf");
    for (let i = 0; i < 5; i++) { await f.finish("a.pdf", false).catch(noop); await f.ops.retryUnfinishedDownloads(f.plugin); }
    assert.equal(f.requests().length, 4, "one offer and three retries");
    clock += f.ops.DOWNLOAD_RECOVERY_COOLDOWN_MS;
    assert.equal(await f.ops.retryUnfinishedDownloads(f.plugin), 1);
  }
  { // 服务端删除、用户改过、用户删除：都不再下载 / Server deletion, user change, user deletion: no download any more
    const cases = {
      "server deletion": async (f) => f.ops.receiveFileSyncDelete({ path: "a.pdf" }, f.plugin),
      "user change": async (f) => { Object.assign(f.files.get("a.pdf").stat, { size: 9, mtime: 9000 }); },
      "user deletion": async (f) => { const file = f.files.get("a.pdf"); f.files.delete("a.pdf"); await f.ops.fileDelete(file, f.plugin); },
      "upload acknowledged": async (f) => f.ops.receiveFileUploadAck({ path: "a.pdf" }, f.plugin),
    };
    for (const [name, act] of Object.entries(cases)) {
      const f = fixture(new Map(), new Map([["a.pdf", new TFile("a.pdf", 2, 100)]]));
      await f.offer("a.pdf");
      await f.finish("a.pdf", false);
      await act(f);
      assert.equal(await f.ops.retryUnfinishedDownloads(f.plugin), 0, name);
      assert.equal(f.requests().length, 1, name);
    }
  }
  { // 服务端改名：旧内容跟着改名，新路径继续等待下载 / Server rename: the outdated local copy moves, the new path is still downloaded
    const f = fixture(new Map(), new Map([["a.pdf", new TFile("a.pdf", 2, 100)]]));
    await f.offer("a.pdf");
    await f.finish("a.pdf", false);
    await f.ops.receiveFileSyncRename({ oldPath: "a.pdf", path: "b.pdf", contentHash: "h", mtime: 500 }, f.plugin);
    assert.equal(await f.ops.retryUnfinishedDownloads(f.plugin), 1);
    assert.deepEqual(f.requests(), ["a.pdf", "b.pdf"]);
  }
  { // 设置已改为不下载：记录随之清除 / Settings no longer want the file: the record goes away
    const f = fixture();
    await f.offer("a.pdf");
    await f.finish("a.pdf", false);
    f.plugin.settings.cloudPreviewEnabled = true;
    await f.ops.retryUnfinishedDownloads(f.plugin);
    f.plugin.settings.cloudPreviewEnabled = false;
    assert.equal(await f.ops.retryUnfinishedDownloads(f.plugin), 0);
    f.ops.clearAllDownloadCommits(f.plugin);
  }
  console.log("unfinished download tests passed");
})().catch((e) => { console.error(e); process.exitCode = 1; });

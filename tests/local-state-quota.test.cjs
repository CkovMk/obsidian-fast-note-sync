// localStorage 空间不足时，下次启动不得读回旧数据，而应读镜像文件（无网络）
// When localStorage is full, the next start must read the mirror file, not the old value (no network)
const fs = require("node:fs");
const vm = require("node:vm");
const path = require("node:path");
const assert = require("node:assert/strict");
const ts = require("typescript");

const root = path.join(__dirname, "..");
const noop = () => {};
class TFile {}
class TFolder {}
const timers = new Set();
const window = { setTimeout: (fn) => { timers.add(fn); return fn; }, clearTimeout: (fn) => timers.delete(fn) };
const load = (file, requireStub) => {
  const mod = { exports: {} };
  const code = ts.transpileModule(fs.readFileSync(path.join(root, file), "utf8"), {
    compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022 },
  }).outputText;
  vm.runInNewContext(code, { module: mod, exports: mod.exports, console, window, require: requireStub, TextEncoder, TextDecoder, crypto });
  return mod.exports;
};
const any = () => new Proxy(function () {}, { get: (_t, k) => (k === "then" ? undefined : any()), apply: () => any(), construct: () => ({}) });
const helpers = load("src/lib/utils/helpers.ts", (id) => (id === "obsidian" ? { TFile, TFolder, normalizePath: (p) => p, Platform: {}, Notice: class {} } : any()));
const versionedHashStore = load("src/lib/storage/versioned_hash_store.ts", () => helpers);
const requireStub = (id) => {
  if (id === "obsidian") return { TFile, TFolder, normalizePath: (p) => p };
  if (id === "./versioned_hash_store") return versionedHashStore;
  if (id.includes("utils/helpers")) return {
    ...helpers, dump: noop, dumpError: noop, showSyncNotice: () => ({ setMessage: noop, hide: noop }),
  };
  return any();
};
const managers = {
  folder: load("src/lib/storage/folder_snapshot_manager.ts", requireStub).FolderSnapshotManager,
  file: load("src/lib/storage/file_hash_manager.ts", requireStub).FileHashManager,
  config: load("src/lib/storage/config_hash_manager.ts", requireStub).ConfigHashManager,
};

(async () => {
  for (const [kind, set, has] of [
    ["folder", (m, p) => m.setFolderMtime(p, 1), (m, p) => m.getMtime(p) !== null],
    ["file", (m, p) => m.setFileHash(p, "h", 1, 1), (m, p) => m.getPathHash(p) !== null && m.getValidHash(p, 1, 1) !== null],
    ["config", (m, p) => m.setFileHash(p, "h", 1, 1), (m, p) => m.getPathHash(p) !== null],
  ]) {
    const store = new Map();
    const disk = new Map();
    let quota = Infinity;
    const used = (skip) => [...store].reduce((n, [k, v]) => n + (k === skip ? 0 : k.length + v.length), 0);
    const plugin = {
      manifest: { id: "fns", dir: "fns" }, settings: {},
      localStorageManager: { getMetadata: (key) => key === "isInitSync" },
      app: {
        // 与 Obsidian 1.15.1 的实现相同：异常被吞掉 / Same as Obsidian 1.15.1: errors are swallowed
        saveLocalStorage: (k, v) => {
          if (!v) { store.delete(k); return; }
          const text = JSON.stringify(v);
          if (used(k) + k.length + text.length <= quota) store.set(k, text);
        },
        loadLocalStorage: (k) => (store.has(k) ? JSON.parse(store.get(k)) : null),
        vault: {
          configDir: ".obsidian", getName: () => "v", getFiles: () => [], getAllLoadedFiles: () => [],
          adapter: { exists: async (p) => disk.has(p), read: async (p) => disk.get(p), write: async (p, d) => { disk.set(p, d); } },
        },
      },
    };
    // 更旧版本留下的键，不得因此被读到 / A key left by an older version must not be picked up either
    const legacy = { folder: "fns-v-folderSnapshot", file: "fns-v-fileHashMap", config: "fns-v-configHashMap" }[kind];
    store.set(legacy, JSON.stringify(JSON.stringify({ legacy: 1 })));
    const start = async () => { timers.clear(); const m = new managers[kind](plugin); await m.initialize(); return m; };
    const stop = async (m) => { m.flush(); await new Promise(setImmediate); };

    let m = await start();
    set(m, "old");
    await stop(m);
    quota = used() + 10;
    m = await start();
    for (let i = 0; i < 20; i++) set(m, `new folder/${i}`);
    await stop(m);
    m = await start();
    assert.ok(has(m, "old") && has(m, "new folder/19"), `${kind}: current state after a restart`);
    quota = Infinity;
    set(m, "later");
    await stop(m);
    disk.clear();
    m = await start();
    assert.ok(has(m, "later") && has(m, "new folder/19"), `${kind}: back in localStorage once there is room`);
  }
  console.log("local state quota tests passed");
})().catch((e) => { console.error(e); process.exitCode = 1; });

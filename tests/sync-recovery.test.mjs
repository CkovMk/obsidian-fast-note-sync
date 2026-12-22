import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import ts from 'typescript';
import { baselinePath, cachePath, fixture as hashStateFixture } from './helpers/hash-state.mjs';

const noop = () => {};
class MockFile {}
const helpers = { dump: noop, dumpError: noop, isPathExcluded: () => false,
  hashContent: x => x, hashContentAsync: async x => x, getPluginDir: () => '.plugin',
  checkAndNotifyCaseConflict: () => false };
const logs = { addLog: noop, addOrUpdateLog: noop, logReceivedMessage: noop };
function load(file, extra = {}, globals = {}) {
  const module = { exports: {} };
  const code = ts.transpileModule(fs.readFileSync(file, 'utf8'), {
    compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2020 }
  }).outputText;
  vm.runInNewContext(code, { module, exports: module.exports, console,
    window: { setTimeout: fn => { fn(); return 1; }, clearTimeout: noop },
    ...globals,
    require: id => id === 'obsidian' ? { normalizePath: x => x, TFile: MockFile, TFolder: class {}, Platform: { isMobile: false } }
      : id.includes('helpers') ? helpers
      : id.includes('sync_log_manager') ? { SyncLogManager: { getInstance: () => logs } }
      : extra[id] || (id.endsWith('i18n/lang') ? { $: key => key }
        : id.includes('operator_file') ? { sweepStalledDownloadSessions: async () => 0 } : {}) });
  return module.exports;
}
const { ConcurrencyLimiter } = load('src/lib/sync/concurrency_limiter.ts');
{
  const statuses = [];
  const fail = () => { throw new Error('unfinished sync must not be reset or completed'); };
  const { checkSyncCompletion } = load('src/lib/sync/operator.ts', {
    '../../i18n/lang': { $: key => key }
  }, { WebSocket: { OPEN: 1 } });
  const p = {
    syncState: { activeSyncContext: 'long-running' }, isSyncing: true,
    settings: { syncEnabled: true, configSyncEnabled: true },
    websocket: { ws: { readyState: 1, bufferedAmount: 0 } },
    fileDownloadSessions: new Map(),
    // Counters move each check so the stall watchdog sees progress, not a stall.
    noteSyncTasks: { completed: 0, failed: 0 }, fileSyncTasks: { completed: 0, failed: 0 },
    folderSyncTasks: { completed: 0 }, configSyncTasks: { completed: 0 },
    uploadedChunksCount: 0, downloadedChunksCount: 0,
    concurrencyLimiter: { activeKeys: new Set(['busy']), queue: [] },
    progressTracker: { isTypeFullyDone: () => false, getOverallPct: () => 100,
      getDetailText: () => 'pending uploads', forceComplete: fail },
    resetSyncTasks: fail,
    updateStatusBar: (...args) => statuses.push(args)
  };
  for (const elapsed of [300001, 6 * 60 * 60 * 1000]) {
    checkSyncCompletion(p, undefined, Date.now() - elapsed, 'long-running');
    assert.equal(p.syncState.activeSyncContext, 'long-running');
    assert.equal(p.isSyncing, true);
    assert.equal(statuses.at(-1)[1], 99);
  }
  const count = statuses.length;
  checkSyncCompletion(p, undefined, Date.now() - 360000, 'old-context');
  assert.equal(statuses.length, count, 'stale timer cannot update current sync');
}
const limiter = new ConcurrencyLimiter({ settings: { concurrencyControlEnabled: true, maxConcurrentUploads: 1 } });
await limiter.waitForSlot('first');
const queued = Array.from({ length: 30 }, (_, i) => limiter.waitForSlot('queued-' + i));
limiter.clear();
assert.ok((await Promise.all(queued)).every(acquired => acquired === false), 'cancelled waiters must not start reading attachments');
assert.equal(limiter.activeKeys.size, 0, 'disconnect must not reintroduce all queued keys');
await limiter.waitForSlot('after-reconnect');
assert.equal(limiter.activeKeys.size, 1);
limiter.releaseSlot('after-reconnect');
assert.equal(limiter.activeKeys.size, 0);

const note = load('src/lib/sync/operator_note.ts');
function fixture(content = 'same', base = 'same', pending = true) {
  const file = { path: 'test.md', stat: { mtime: 20, size: content.length } };
  const completed = [], released = [], writes = [], hashes = [];
  const p = {
    settings: { syncEnabled: true },
    syncState: { pendingNotePushPageIndex: new Map([['test.md', 3]]), conflictedPaths: new Set(), newConflictedPathsThisRound: new Set() },
    pendingNoteModifies: new Map(pending ? [['test.md', content]] : []), pendingNoteDeleteAcks: new Set(),
    lastSyncMtime: new Map([['test.md', 10]]),
    concurrencyLimiter: { releaseSlot: path => released.push(path) },
    recordSyncCompleted: (type, page) => completed.push([type, page]),
    localStorageManager: { savePending: noop, setConflictedPaths: noop, getMetadata: () => 0, setMetadata: noop },
    lockManager: { withLock: async (_, fn) => fn() }, addIgnoredFile: noop, removeIgnoredFile: noop,
    statusBarManager: { updateConflictBadge: noop }, noteSyncTasks: { failed: 0 },
    fileHashManager: { getPathHash: () => base, getValidHash: () => content, setFileHash: (...a) => hashes.push(a) },
    app: { vault: { getFileByPath: () => file, read: async () => content,
      modify: async (_, text) => { writes.push(text); }, adapter: { exists: async () => true, write: async (path, text) => writes.push([path,text]) } } }
  };
  return { p, completed, released, writes, hashes };
}
{
  const f = fixture();
  await note.receiveNoteSyncMtime({ path: 'test.md', mtime: 30, ctime: 1 }, f.p);
  assert.deepEqual(f.released, ['test.md']);
  assert.deepEqual(f.completed, [['note', 3]]);
  assert.equal(f.p.syncState.pendingNotePushPageIndex.size, 0);
  assert.equal(f.p.pendingNoteModifies.size, 0);
}
{
  const f = fixture('same', 'old');
  await note.receiveNoteSyncModify({ path: 'test.md', content: 'same', contentHash: 'same', mtime: 30, ctime: 1, pageIndex: 4 }, f.p);
  assert.equal(f.p.syncState.conflictedPaths.size, 0, 'identical pending content is not a conflict');
  assert.deepEqual(f.writes, ['same']);
  assert.equal(f.p.pendingNoteModifies.size, 0);
}
{
  const f = fixture('local-edit', 'base');
  await note.receiveNoteSyncModify({ path: 'test.md', content: 'base', contentHash: 'base', mtime: 30, ctime: 1 }, f.p);
  assert.equal(f.p.syncState.conflictedPaths.size, 0, 'unchanged server baseline is not a conflict');
  assert.equal(f.writes.length, 0, 'local edit must survive baseline replay');
  assert.equal(f.p.pendingNoteModifies.get('test.md'), 'local-edit');
}
{
  const f = fixture('local-edit', 'base');
  await note.receiveNoteSyncModify({ path: 'test.md', content: 'remote-edit', contentHash: 'remote-edit', mtime: 30, ctime: 1 }, f.p);
  assert.equal(f.p.syncState.conflictedPaths.size, 1, 'true two-sided edits remain conflicts');
  assert.ok(f.writes.some(x => Array.isArray(x) && x[1] === 'remote-edit'));
  assert.ok(!f.writes.includes('remote-edit'), 'must not overwrite local edit');
}
{
  const received = [];
  const actions = new Proxy({}, { get: (_, key) => key });
  const { WebSocketManager } = load('src/lib/sync/websocket_manager.ts', {
    './websocket_action': actions,
    './operator': { receiveOperators: new Map([['NoteSyncMtime', x => received.push(x)]]) }
  });
  const manager = Object.create(WebSocketManager.prototype);
  manager.client = { notifyActivity: noop };
  manager.plugin = { settings: { vault: 'test' }, syncState: { activeSyncContext: 'current' }, pendingNoteModifies: new Map([['test.md', 'hash']]) };
  manager.handleStructuredMessage('NoteSyncMtime', { code: 200, vault: 'test', data: { path: 'test.md' } });
  assert.equal(received.length, 1, 'legacy contextless ACK for pending upload must be accepted');
  manager.handleStructuredMessage('NoteSyncMtime', { code: 200, context: 'old', data: { path: 'test.md' } });
  manager.handleStructuredMessage('NoteSyncMtime', { code: 200, data: { path: 'unrelated.md' } });
  manager.handleStructuredMessage('NoteSyncMtime', { code: 200, vault: 'other', data: { path: 'test.md' } });
  assert.equal(received.length, 1, 'stale contexts, unrelated paths and other vaults must stay rejected');
}
console.log('PASS: queue recovery, mtime ACK release/page attribution/context routing, identical replay, baseline replay, true conflict protection');

{
  let opened = 0, closed = 0;
  class Channel {
    constructor() {
      opened += 2;
      this.port1 = { onmessage: null, close: () => closed++ };
      this.port2 = { close: () => closed++, postMessage: () => queueMicrotask(() => this.port1.onmessage()) };
    }
  }
  const realHelpers = load('src/lib/utils/helpers.ts', {}, { MessageChannel: Channel });
  for (let i = 0; i < 100; i++) await realHelpers.yieldToMain();
  assert.equal(opened, 200);
  assert.equal(closed, opened, 'every scan yield must close both MessagePorts');
  console.log('PASS: 100 scan yields release all 200 MessagePorts');
}

{
  const actions = new Proxy({}, { get: (_, key) => key });
  const received = [];
  const { WebSocketManager } = load('src/lib/sync/websocket_manager.ts', {
    './websocket_action': actions,
    './operator': { receiveOperators: new Map([['FileSyncUpdate', x => received.push(x)]]) }
  });
  const manager = Object.create(WebSocketManager.prototype);
  manager.client = { notifyActivity: noop };
  manager.plugin = { settings: { vault: 'test' }, syncState: { activeSyncContext: 'one' } };
  const packet = { code: 200, context: 'one', pageIndex: 16, data: { path: 'file.png' } };
  for (let i = 0; i < 1000; i++) manager.handleStructuredMessage('FileSyncUpdate', packet);
  assert.equal(received.length, 1, '1000 retransmissions must enqueue one download');
  manager.handleStructuredMessage('FileSyncUpdate', { ...packet, pageIndex: 0 });
  assert.equal(received.length, 2, 'live updates are not discarded');
  manager.plugin.syncState.activeSyncContext = 'two';
  manager.handleStructuredMessage('FileSyncUpdate', { ...packet, context: 'two' });
  assert.equal(received.length, 3, 'new context must process same path again');
}
{
  const actions = new Proxy({}, { get: (_, key) => key });
  const { WebSocketManager } = load('src/lib/sync/websocket_manager.ts', {
    './websocket_action': actions,
    './operator': { receiveOperators: new Map([['FileSyncEnd', async () => { throw new Error('end calculation failed'); }]]) },
  }, { Error });
  const manager = Object.create(WebSocketManager.prototype);
  manager.client = { notifyActivity: noop };
  manager.plugin = { settings: { vault: 'test' }, syncState: { activeSyncContext: 'current' } };
  const messages = [];
  helpers.dump = (...args) => messages.push(args);
  try {
    manager.handleStructuredMessage('FileSyncEnd', { code: 200, context: 'current', data: {} });
    await new Promise(resolve => setImmediate(resolve));
    assert.deepEqual(messages.at(-1), ['Sync handler failed', 'FileSyncEnd', 'Error: end calculation failed']);
  } finally {
    helpers.dump = noop;
  }
}
{
  Object.assign(helpers, { isLargeBinarySyncRisk: () => false, logMemorySnapshot: noop,
    hashFileAsync: async () => 'hash', hashArrayBuffer: async () => 'hash', sleep: async () => {}, getSafeCtime: () => 1 });
  const timers = new Map(); let timerId = 0;
  const fileOps = load('src/lib/sync/operator_file.ts', {}, {
    TextEncoder, window: { setTimeout: fn => { timers.set(++timerId, fn); return timerId; },
      clearTimeout: id => timers.delete(id) }
  });
  const file = Object.assign(new MockFile(), { path: 'file.png', stat: { size: 3, mtime: 2, ctime: 1 } });
  const sends = [], completed = [];
  const p = {
    settings: { syncEnabled: true, concurrencyControlEnabled: true, maxConcurrentUploads: 1 },
    syncState: { activeSyncContext: 'one', pendingFilePushPageIndex: new Map(), announcedUploads: new Map() },
    app: { vault: { getFileByPath: () => file, getName: () => 'test', readBinary: async () => new Uint8Array([1,2,3]).buffer,
      adapter: { stat: async () => file.stat } },
      loadLocalStorage: noop, saveLocalStorage: noop },
    pendingUploadHashes: new Map(), pendingFileDeleteAcks: new Set(), lastSyncMtime: new Map(),
    fileHashManager: { getPathHash: () => null, getValidHash: () => 'hash', setFileHash: noop },
    localStorageManager: { savePending: noop, getMetadata: () => 0, setMetadata: noop },
    lockManager: { withLock: async (_, fn) => fn() }, addIgnoredFile: noop, removeIgnoredFile: noop,
    totalChunksToUpload: 0, uploadedChunksCount: 0, fileSyncTasks: { failed: 0 },
    recordSyncCompleted: (type, page) => completed.push([type, page]),
    websocket: { isOpen: true, SendMessage: async (...args) => sends.push(args),
      SendBinary: async (_frame, _prefix, before, after) => { if (!before()) after(); } }
  };
  p.concurrencyLimiter = new ConcurrencyLimiter(p);
  const flush = async () => { for (let i=0; i<30; i++) await Promise.resolve(); };
  await fileOps.receiveFileUpload({ path: file.path, pathHash: 'pathhash', sessionId: 'a'.repeat(36), pageIndex: 15 }, p);
  await flush();
  fileOps.receiveFileUploadSessionNotFound('a'.repeat(36), p);
  await flush();
  assert.equal(sends.length, 1, 'late expired-session error must renew the upload');
  assert.equal(sends[0][0], 'FileUploadCheck');
  assert.equal(completed.length, 0, 'expired session must not count as successful completion');
  await fileOps.receiveFileUpload({ path: file.path, pathHash: 'pathhash', sessionId: 'b'.repeat(36) }, p);
  await flush();
  assert.equal(p.concurrencyLimiter.queue.length, 0, 'upload check hands off its slot without deadlocking at capacity');
  fileOps.receiveFileUploadAck({ path: file.path, pathHash: 'pathhash' }, p);
  assert.deepEqual(completed, [['file', 15]], 'renewal preserves original page attribution');
  assert.equal(timers.size, 0, 'ACK clears watchdog');
  assert.equal(p.concurrencyLimiter.activeKeys.size, 0);
  fileOps.receiveFileUploadSessionNotFound('a'.repeat(36), p);
  await flush();
  assert.equal(sends.length, 1, 'late old-session errors are inert');
  await fileOps.receiveFileUpload({ path: file.path, pathHash: 'pathhash', sessionId: 'c'.repeat(36), pageIndex: 16 }, p);
  await flush();
  for (let i = 0; i < 3; i++) {
    const [id, callback] = timers.entries().next().value;
    timers.delete(id);
    callback();
    await flush();
  }
  assert.equal(p.fileSyncTasks.failed, 1, 'missing ACK must stop after two recovery attempts');
  assert.equal(p.concurrencyLimiter.activeKeys.size, 0, 'retry exhaustion releases capacity');
  assert.equal(timers.size, 0, 'retry exhaustion leaves no watchdog loop');
  assert.deepEqual(completed.at(-1), ['file', 16]);
  fileOps.clearUploadQueue();
}

{
  const timers = new Map();
  let nextTimer = 0;
  const window = {
    setTimeout: fn => { timers.set(++nextTimer, fn); return nextTimer; },
    clearTimeout: id => timers.delete(id),
  };
  const fileOps = load('src/lib/sync/operator_file.ts', {}, { window });
  const actions = load('src/lib/sync/websocket_action.ts');
  const { receiveOperators, checkSyncCompletion } = load('src/lib/sync/operator.ts', {
    './operator_file': fileOps, './websocket_action': actions, '../../i18n/lang': { $: key => key },
  }, { window, WebSocket: { OPEN: 1 } });
  const { SyncProgressTracker } = load('src/lib/sync/sync_progress_tracker.ts', {}, { window });
  const tracker = new SyncProgressTracker();
  tracker.reset(['file']);
  tracker.setDownloadTotal('file', 1);
  tracker.recordUploadComplete('file');
  tracker.recordPageProgress('file', 0, 1, true, true);

  const path = 'already-on-server.png';
  const file = Object.assign(new MockFile(), { path, stat: { size: 3, mtime: 2, ctime: 1 } });
  const sent = [];
  const metadata = new Map([['isInitSync', true]]);
  const pending = new Map();
  const stats = () => ({ needUpload: 0, needModify: 0, needSyncMtime: 0, needDelete: 0, failed: 0 });
  const p = {
    isSyncing: true, settings: { syncEnabled: true, concurrencyControlEnabled: true, maxConcurrentUploads: 1 },
    syncState: { activeSyncContext: 'recovering', currentSyncType: 'full', revalidatingHashState: true,
      pendingFilePushPageIndex: new Map([[path, 0]]), newConflictedPathsThisRound: new Set(), announcedUploads: new Map() },
    fileDownloadSessions: new Map(), syncPageStateMap: new Map(), progressTracker: tracker,
    fileSyncTasks: stats(), noteSyncTasks: stats(), configSyncTasks: stats(), folderSyncTasks: stats(),
    pendingUploadHashes: pending, pendingNoteModifies: new Map(), pendingConfigModifies: new Map(),
    pendingFileDeleteAcks: new Set(), lastSyncMtime: new Map(),
    app: { vault: { getFileByPath: () => file, adapter: { stat: async () => diskStat },
      append: async (_, _text, times) => { file.stat.mtime = diskStat.mtime = times.mtime; } } },
    fileHashManager: { getPathHash: () => null, getValidHash: () => 'same-hash', setFileHash: noop, flush: noop },
    localStorageManager: { loadPending: () => new Map(), savePending: noop,
      getMetadata: key => metadata.get(key), setMetadata: (key, value) => metadata.set(key, value) },
    lockManager: { withLock: async (_, run) => run() }, addIgnoredFile: noop, removeIgnoredFile: noop,
    recordSyncCompleted: (type, page) => tracker.recordCompleted(type, page),
    resetSyncTasks: noop, updateStatusBar: noop, statusBarManager: { updateConflictBadge: noop },
    websocket: { ws: { readyState: 1, bufferedAmount: 0 }, SendMessage: async (action, data, _, after) => {
      sent.push([action, data.contentHash]);
      after?.();
    } },
  };
  const diskStat = { ...file.stat };
  p.concurrencyLimiter = new ConcurrencyLimiter(p);
  await fileOps.fileModify(file, p, false, true);
  assert.deepEqual(sent, [['FileUploadCheck', 'same-hash']]);
  await receiveOperators.get(actions.FileSyncMtime)({ path, mtime: 3, ctime: 1, lastTime: 20, context: 'recovering' }, p);
  await checkSyncCompletion(p);
  assert.equal(p.isSyncing, false, 'a server mtime response settles the checked upload and lets recovery finish');
  assert.deepEqual(sent, [['FileUploadCheck', 'same-hash']], 'the matching attachment is not sent again');

  p.syncState.activeSyncContext = 'next-round';
  p.fileHashManager.getValidHash = (_, mtime) => mtime === 4 ? 'earlier-edit' : 'latest-edit';
  file.stat.mtime = diskStat.mtime = 4;
  await fileOps.fileModify(file, p, false, true);
  diskStat.mtime = 5; // Obsidian's index still shows the earlier mtime.
  await fileOps.fileModify(file, p, false, true);
  assert.deepEqual(sent.slice(1), [['FileUploadCheck', 'earlier-edit']], 'only one check per path can await an unversioned response');
  await receiveOperators.get(actions.FileSyncMtime)({ path, mtime: 4, ctime: 1, context: 'next-round' }, p);
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(diskStat.mtime, 5, 'the earlier response cannot rewrite the newer local edit');
  assert.deepEqual(sent.at(-1), ['FileUploadCheck', 'latest-edit'], 'the newer edit gets its own check');
  fileOps.clearUploadQueue();
}

{
  Object.assign(helpers, { isLargeBinarySyncRisk: () => false, logMemorySnapshot: noop,
    hashFileAsync: async () => 'hash', hashArrayBuffer: async () => 'hash', sleep: async () => {}, getSafeCtime: () => 1 });
  const timers = new Map(); let timerId = 0;
  const fileOps = load('src/lib/sync/operator_file.ts', {}, {
    TextEncoder, window: { setTimeout: fn => { timers.set(++timerId, fn); return timerId; },
      clearTimeout: id => timers.delete(id) }
  });
  const file = Object.assign(new MockFile(), { path: 'deleted.png', stat: { size: 3, mtime: 2, ctime: 1 } });
  const completed = [], saved = [];
  let finishChunk;
  let notifyChunkStarted;
  const chunkStarted = new Promise(resolve => { notifyChunkStarted = resolve; });
  const p = {
    settings: { syncEnabled: true, concurrencyControlEnabled: true, maxConcurrentUploads: 1 },
    syncState: { activeSyncContext: 'delete-test', pendingFilePushPageIndex: new Map(), announcedUploads: new Map() },
    app: { vault: { getFileByPath: () => file, getName: () => 'test',
      readBinary: async () => new Uint8Array([1, 2, 3]).buffer },
      loadLocalStorage: () => undefined,
      saveLocalStorage: (...args) => saved.push(args) },
    pendingUploadHashes: new Map(), pendingFileDeleteAcks: new Set(), lastSyncMtime: new Map(),
    lastSyncPathDeleted: new Set(),
    fileHashManager: { getPathHash: () => null, getValidHash: () => 'hash', setFileHash: noop, removeFileHash: noop },
    localStorageManager: { savePending: noop, getMetadata: () => 0, setMetadata: noop },
    lockManager: { withLock: async (_, fn) => fn() }, addIgnoredFile: noop, removeIgnoredFile: noop,
    totalChunksToUpload: 0, uploadedChunksCount: 0, fileSyncTasks: { failed: 0 },
    recordSyncCompleted: (type, page) => completed.push([type, page]),
    websocket: { isOpen: true, SendMessage: async () => {},
      SendBinary: async (_frame, _prefix, before, after) => {
        if (before()) return 'cancelled';
        notifyChunkStarted();
        return new Promise(resolve => { finishChunk = () => { after(); resolve('sent'); }; });
      } }
  };
  p.concurrencyLimiter = new ConcurrencyLimiter(p);
  await fileOps.receiveFileUpload({ path: file.path, pathHash: 'pathhash', sessionId: 'd'.repeat(36),
    chunkSize: 1, pageIndex: 27 }, p);
  for (let i = 0; i < 30; i++) await Promise.resolve();
  await chunkStarted;
  assert.equal(p.concurrencyLimiter.activeKeys.size, 1);
  let queuedAcquired = false;
  const queuedTask = p.concurrencyLimiter.waitForSlot('next-upload').then(acquired => { queuedAcquired = acquired; });

  await fileOps.fileDelete(file, p);
  await queuedTask;
  assert.equal(queuedAcquired, true, 'deleting an in-flight upload releases capacity for the next file');
  assert.equal(p.concurrencyLimiter.activeKeys.has('next-upload'), true);
  assert.deepEqual(completed, [['file', 27]], 'the deleted upload settles its original sync-page item once');
  assert.equal(p.syncState.pendingFilePushPageIndex.has(file.path), false);
  assert.equal(p.pendingUploadHashes.has(file.path), false);
  finishChunk();
  for (let i = 0; i < 30; i++) await Promise.resolve();
  assert.deepEqual(completed, [['file', 27]], 'the cancelled send does not complete the page twice');
  assert.equal(p.concurrencyLimiter.activeKeys.has('next-upload'), true, 'old upload cleanup preserves the next file slot');
  assert.deepEqual(saved.at(-1), ['fns-test-uploadSession-pathhash', null],
    'a delayed chunk callback cannot restore the deleted upload checkpoint');
  fileOps.clearUploadQueue();
}
console.log('PASS: retransmission deduplication, late session errors, renewal, slot handoff and ACK cleanup');

{
  const realHelpers = load('src/lib/utils/helpers.ts');
  const { SyncState } = load('src/lib/sync/sync_state.ts');
  Object.assign(helpers, {
    isLargeBinarySyncRisk: realHelpers.isLargeBinarySyncRisk,
    getConfigSyncCustomDirs: () => [],
    generateUUID: () => 'inventory-round',
  });
  const { handleSync } = load('src/lib/sync/operator.ts', {
    '../../i18n/lang': { $: key => key },
    './operator_file': {
      hasPendingDownloadCommit: (_, path) => path === 'interrupted.zip',
      inspectDownloadCommit: async () => 'held',
    },
  }, { sleep: async () => {}, window: { setInterval: () => 1 } });
  const MiB = 1024 * 1024;
  const files = [['at-limit.zip', 50 * MiB], ['over-limit.zip', 50 * MiB + 1], ['interrupted.zip', 51 * MiB]]
    .map(([path, size]) => Object.assign(new MockFile(), { path, extension: 'zip', stat: { size, mtime: 1, ctime: 1 } }));
  async function inventory(binarySyncLimitEnabled, incremental = false) {
    const syncState = new SyncState();
    const sent = [];
    await handleSync({
      ...syncState, syncState, syncPageStateMap: new Map(),
      settings: { syncEnabled: true, binarySyncLimitEnabled, attachmentSyncLimit: 50 },
      app: { vault: { getAllLoadedFiles: () => files, adapter: { exists: async () => false } } },
      menuManager: { ribbonIconStatus: true },
      progressTracker: { reset: noop, recordHashProgress: noop },
      localStorageManager: { getMetadata: () => 2, savePending: noop },
      fileHashManager: { getValidHash: path => `hash:${path}`, getPathHash: path => `hash:${path}`, getAllPaths: () => [] },
      folderSnapshotManager: { isReady: () => true, getAllPaths: () => [], setFolderMtimes: noop },
      resetSyncTasks: noop, updateStatusBar: noop,
      websocket: { SendMessage: (action, payload, _before, after) => {
        if (action === 'FileSync') sent.push(payload);
        after?.();
      } },
    }, incremental);
    assert.equal(sent.length, 1, 'scan emitted one FileSync request');
    return sent[0];
  }
  const full = await inventory(false);
  assert.equal(full.lastTime, 0);
  assert.deepEqual(Array.from(full.files, file => [file.path, file.contentHash]), [
    ['at-limit.zip', 'hash:at-limit.zip'], ['over-limit.zip', 'hash:over-limit.zip'],
  ], 'when the limit is off, advertise already acknowledged files larger than the configured cutoff');
  const limited = await inventory(true);
  assert.deepEqual(Array.from(limited.files, file => file.path), ['at-limit.zip']);
  const partial = await inventory(false, true);
  assert.equal(partial.lastTime, 2);
  assert.equal(partial.files.length, 0, 'unchanged acknowledged files still respect the incremental cursor');
}
console.log('PASS: full-sync inventory and downloads share the attachment size switch');

{
  const { SyncState } = load('src/lib/sync/sync_state.ts', {}, { window: { clearInterval: noop } });
  const realHelpers = load('src/lib/utils/helpers.ts');
  Object.assign(helpers, { isLargeBinarySyncRisk: realHelpers.isLargeBinarySyncRisk,
    hashFileAsync: realHelpers.hashFileAsync, hashFileWithStat: realHelpers.hashFileWithStat,
    hashArrayBuffer: realHelpers.hashArrayBuffer,
    getConfigSyncCustomDirs: () => [], generateUUID: () => 'recover-hashes' });
  const { LocalStorageManager } = load('src/lib/storage/local_storage_manager.ts');
  const actions = load('src/lib/sync/websocket_action.ts');
  const fileOps = load('src/lib/sync/operator_file.ts', { '../../i18n/lang': { $: key => key } }, {
    TextEncoder, window: { setTimeout: () => 1, clearTimeout: noop },
  });
  const { handleSync, receiveOperators, checkSyncCompletion, cancelSync } = load('src/lib/sync/operator.ts', {
    '../../i18n/lang': { $: key => key }, './operator_file': fileOps, './operator_note': note, './websocket_action': actions,
  }, { sleep: async () => {}, window: { setTimeout: () => 1, setInterval: () => 1, clearInterval: noop }, WebSocket: { OPEN: 1 } });
  const { WebSocketManager } = load('src/lib/sync/websocket_manager.ts', {
    './websocket_action': actions, './operator': { receiveOperators },
  });

  const path = 'same.zip';
  const file = Object.assign(new MockFile(), { path, extension: 'zip', stat: { size: 1, mtime: 1, ctime: 1 } });
  const serverPages = [];
  const sent = [];
  let localReads = 0;
  async function recover(storage, localFiles = [file]) {
    const vault = storage.plugin.app.vault;
    vault.getAllLoadedFiles = () => localFiles;
    vault.getFileByPath = candidate => localFiles.find(local => local.path === candidate) ?? null;
    vault.read = async () => 'A';
    vault.adapter.stat = async candidate => {
      const local = vault.getFileByPath(candidate);
      return local ? { type: 'file', ...local.stat } : null;
    };
    vault.adapter.readBinary = async () => { localReads++; return new Uint8Array([65]).buffer; };
    const syncState = new SyncState();
    Object.assign(storage.plugin, syncState, {
      syncState, syncPageStateMap: new Map(),
      fileSyncTasks: syncState.fileSyncTasks, noteSyncTasks: syncState.noteSyncTasks,
      configSyncTasks: syncState.configSyncTasks, folderSyncTasks: syncState.folderSyncTasks,
      settings: { ...storage.plugin.settings, syncEnabled: true, offlineDeleteSyncEnabled: true },
      fileHashManager: storage.open(),
      menuManager: { ribbonIconStatus: true },
      progressTracker: { reset: noop, recordHashProgress: noop, setDownloadTotal: noop,
        recordUploadComplete: noop, getTypeTaskTotal: () => 0, isTypeFullyDone: () => true,
        getOverallPct: () => 100, forceComplete: noop },
      folderSnapshotManager: { isReady: () => true, getAllPaths: () => [], setFolderMtimes: noop },
      localStorageManager: new LocalStorageManager(storage.plugin),
      concurrencyLimiter: new ConcurrencyLimiter(storage.plugin),
      resetSyncTasks: () => syncState.resetSession(), updateStatusBar: noop, statusBarManager: { updateConflictBadge: noop },
      recordSyncCompleted: noop,
      websocket: { ws: { readyState: 1, bufferedAmount: 0 },
        SendMessage: (action, data, _, after) => { sent.push([action, data]); after?.(); },
        SendBinary: () => assert.fail('an identical attachment must not send any binary data') },
      api: { getFileList: async page => {
        serverPages.push(page);
        return { list: [{ path, size: 1, mtime: 1, contentHash: '65' }], pager: { page, totalPages: 1 } };
      } },
    });
    Object.defineProperty(storage.plugin, 'currentSyncType', {
      get: () => syncState.currentSyncType, set: value => { syncState.currentSyncType = value; },
    });
    await storage.plugin.fileHashManager.initialize();
    await handleSync(storage.plugin, true);
  }

  const original = hashStateFixture({ files: new Map([[baselinePath, '{}'], [cachePath, '{}']]),
    local: new Map([['fns-isInitSync', 'true'], ['fns-lastFileSyncTime', '20'], ['fns-lastNoteSyncTime', '20']]) });
  await recover(original);
  assert.equal(localReads, 1, 'a missing content hash is calculated from the attachment');
  assert.deepEqual(serverPages, [1], 'recovery checks content through the read-only server listing');
  assert.equal(sent.find(([action]) => action === 'FileSync')[1].files[0].contentHash, '65');
  assert.equal(original.plugin.localStorageManager.getMetadata('lastFileSyncTime'), 20, 'an attachment match must not advance the cursor');

  // The server can send SyncEnd before processing finishes. Kill there and recover from the mirrors.
  await receiveOperators.get(actions.FileSyncEnd)({ lastTime: 21, needUploadCount: 1 }, original.plugin);
  assert.equal(original.plugin.localStorageManager.getMetadata('lastFileSyncTime'), 20,
    'an interrupted revalidation must retain its committed cursor');
  const localAfterRestart = new Map(original.local);
  localAfterRestart.delete('fns-syncHashMap');
  localAfterRestart.delete('fns-fileHashMap');
  const reopened = hashStateFixture({ files: new Map(original.files), local: localAfterRestart });
  await recover(reopened);
  assert.equal(localReads, 1, 'the verified hash is reusable after a cold restart');
  assert.deepEqual(serverPages, [1], 'a confirmed attachment is not checked against the listing again');
  assert.equal(reopened.plugin.fileHashManager.getPathHash(path), '65');
  assert.ok(sent.filter(([action]) => action === 'FileSync').every(([, data]) => data.delFiles.length === 0));

  await receiveOperators.get(actions.FileSyncEnd)({ lastTime: 22 }, reopened.plugin);
  await checkSyncCompletion(reopened.plugin);
  assert.equal(reopened.plugin.localStorageManager.getMetadata('lastFileSyncTime'), 22,
    'a successful revalidation advances the cursor');
  const completed = hashStateFixture({ files: new Map(reopened.files), local: new Map(reopened.local) });
  await recover(completed);
  const [, nextInventory] = sent.filter(([action]) => action === 'FileSync').at(-1);
  assert.equal(nextInventory.lastTime, 22);
  assert.equal(nextInventory.files.length, 0, 'the following incremental request omits the verified unchanged attachment');
  reopened.plugin.fileHashManager.flush();

  const uploaded = Object.assign(new MockFile(), { path: 'just-uploaded.zip', extension: 'zip', stat: { size: 1, mtime: 19, ctime: 1 } });
  const savedNote = Object.assign(new MockFile(), { path: 'just-uploaded.md', extension: 'md', stat: { size: 1, mtime: 19, ctime: 1 } });
  await completed.plugin.fileHashManager.flushVerified();
  const running = hashStateFixture({ files: new Map(completed.files), local: new Map(completed.local),
    maySave: key => key !== 'fns-syncHashMap' && key !== 'fns-fileHashMap' });
  await recover(running, [file, uploaded, savedNote]);
  running.plugin.pendingUploadHashes.set(uploaded.path, '65');
  running.plugin.pendingNoteModifies.set(savedNote.path, '65');
  await receiveOperators.get(actions.FileUploadAck)({ path: uploaded.path, lastTime: 23 }, running.plugin);
  await receiveOperators.get(actions.NoteModifyAck)({ path: savedNote.path, lastTime: 24 }, running.plugin);
  assert.equal(running.plugin.localStorageManager.getMetadata('lastFileSyncTime'), 22,
    'a single acknowledged attachment cannot advance the cursor for the whole incomplete round');
  const stoppedContext = running.plugin.syncState.activeSyncContext;
  let releaseMirror;
  const mirrorBlocked = new Promise(resolve => { releaseMirror = resolve; });
  let mirrorStarted;
  const waitingForMirror = new Promise(resolve => { mirrorStarted = resolve; });
  const write = running.plugin.app.vault.adapter.write;
  running.plugin.app.vault.adapter.write = async (target, value) => {
    if (target === baselinePath || target === baselinePath.replace('.json', '.previous.json')) {
      mirrorStarted();
      await mirrorBlocked;
    }
    await write(target, value);
  };
  const stopping = cancelSync(running.plugin);
  await Promise.race([waitingForMirror, stopping.then(() => assert.fail('cancel reported before starting the baseline write'))]);
  let stopped = false;
  void stopping.then(() => { stopped = true; });
  await Promise.resolve();
  assert.equal(stopped, false, 'cancel waits for the mirror write and read-back');
  releaseMirror();
  assert.equal(await stopping, true);
  const savedCursor = running.plugin.localStorageManager.getMetadata('lastFileSyncTime');
  const socket = Object.create(WebSocketManager.prototype);
  socket.plugin = running.plugin;
  socket.client = { notifyActivity: noop };
  socket.handleStructuredMessage(actions.FileSyncEnd, {
    context: stoppedContext, vault: running.plugin.settings.vault, code: 200, data: { lastTime: 999 },
  });
  assert.equal(running.plugin.localStorageManager.getMetadata('lastFileSyncTime'), savedCursor,
    'a cancelled sync context cannot change the cursor after its checkpoint was saved');

  const afterCancel = hashStateFixture({ files: new Map(running.files), local: new Map(running.local) });
  await recover(afterCancel, [file, uploaded, savedNote]);
  assert.equal(afterCancel.plugin.fileHashManager.getPathHash(uploaded.path), '65', 'cancel saves the acknowledged attachment to the verified mirror');
  assert.equal(afterCancel.plugin.fileHashManager.getPathHash(savedNote.path), '65', 'cancel saves the acknowledged note to the verified mirror');
  const [, resumedFiles] = sent.filter(([action]) => action === 'FileSync').at(-1);
  const [, resumedNotes] = sent.filter(([action]) => action === 'NoteSync').at(-1);
  assert.ok(!resumedFiles.files.some(entry => entry.path === uploaded.path), 'the next incremental request omits the confirmed attachment');
  assert.ok(!resumedNotes.notes.some(entry => entry.path === savedNote.path), 'the next incremental request omits the confirmed note');
  // The committed cursor predates this upload, so the server can advertise it on replay.
  const sentBeforeReplay = sent.length;
  await receiveOperators.get(actions.FileSyncUpdate)({ path: uploaded.path, pathHash: 'uploaded',
    contentHash: '65', size: 1, mtime: 19, ctime: 1, lastTime: 23 }, afterCancel.plugin);
  assert.ok(!sent.slice(sentBeforeReplay).some(([action]) => action === 'FileChunkDownload'),
    'a replay of a confirmed local version must not download its bytes again');
  await afterCancel.plugin.fileHashManager.flushVerified();

  const unconfirmed = Object.assign(new MockFile(), { path: 'unconfirmed.zip', extension: 'zip', stat: { size: 1, mtime: 19, ctime: 1 } });
  const awaitingAck = hashStateFixture({ files: new Map(afterCancel.files), local: new Map(afterCancel.local) });
  await recover(awaitingAck, [file, unconfirmed]);
  awaitingAck.plugin.app.vault.readBinary = awaitingAck.plugin.app.vault.adapter.readBinary;
  const sentChunk = new Promise(resolve => {
    awaitingAck.plugin.websocket.SendBinary = async () => { resolve(); return 'sent'; };
  });
  await receiveOperators.get(actions.FileUpload)({ path: unconfirmed.path, pathHash: 'unconfirmed',
    sessionId: 'a'.repeat(36), chunkSize: 1 }, awaitingAck.plugin);
  await sentChunk;
  await cancelSync(awaitingAck.plugin);

  const unconfirmedRestart = hashStateFixture({ files: new Map(awaitingAck.files), local: new Map(awaitingAck.local) });
  await recover(unconfirmedRestart, [file, unconfirmed]);
  const [, unchecked] = sent.filter(([action]) => action === 'FileSync').at(-1);
  assert.ok(unchecked.files.some(entry => entry.path === unconfirmed.path), 'a sent but unacknowledged attachment still needs to be compared');
  await unconfirmedRestart.plugin.fileHashManager.flushVerified();

  const normal = hashStateFixture({ files: new Map(afterCancel.files), local: new Map(afterCancel.local),
    maySave: key => key !== 'fns-syncHashMap' && key !== 'fns-fileHashMap' });
  await recover(normal, [file, unconfirmed]);
  // The upload can finish after the server took the inventory snapshot.
  normal.plugin.pendingUploadHashes.set(unconfirmed.path, '65');
  await receiveOperators.get(actions.FileSyncEnd)({ lastTime: 26 }, normal.plugin);
  assert.equal(normal.plugin.fileHashManager.getPathHash(unconfirmed.path), null,
    'FileSyncEnd does not acknowledge the upload');
  await receiveOperators.get(actions.FileUploadAck)({ path: unconfirmed.path, lastTime: 29 }, normal.plugin);
  await checkSyncCompletion(normal.plugin);
  assert.equal(normal.plugin.isSyncing, false);
  const afterCompletion = hashStateFixture({ files: new Map(normal.files), local: new Map(normal.local) });
  await recover(afterCompletion, [file, unconfirmed]);
  const [, next] = sent.filter(([action]) => action === 'FileSync').at(-1);
  assert.equal(next.lastTime, 26, 'the completed round saves the baseline covering the committed cursor before returning');
  assert.ok(!next.files.some(entry => entry.path === unconfirmed.path));
  await afterCompletion.plugin.fileHashManager.flushVerified();
}
console.log('PASS: cancellation and restart preserve acknowledged hashes and keep unacknowledged content eligible');

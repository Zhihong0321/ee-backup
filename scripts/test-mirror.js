'use strict';

/**
 * Tests for the second copies on the Mac mini: the real hub routes and the real
 * Mac program over HTTP. Postgres and pg_dump are stand-ins: no real database.
 */

const assert = require('node:assert/strict');
const crypto = require('node:crypto');
const fs = require('node:fs');
const http = require('node:http');
const os = require('node:os');
const path = require('node:path');
const { PGlite } = require('@electric-sql/pglite');
const B = require('../src/backup');
const { createApp } = require('../src/app');
const M = require('../mac-mirror/mirror');

const KEY = 'k'.repeat(40);
const AGENT_KEY = 'erp-agent-key-123';
const TARGET = 'postgresql://play:s3cret@play.internal:5432/railway';
const quiet = { log() {}, warn() {}, error() {} };
const HOUR = 3600000;
const AT = Date.UTC(2026, 11, 21, 19, 5, 0); // 22 Dec 2026 03:05 Malaysia time
const nameAt = (ms) => `backup_${B.runId(ms)}`;
const OK = { status: 'success', tables: 196, dump_mb: 1 };
const tests = [];
const test = (name, fn) => tests.push({ name, fn });

/** A hub and a Mac with a shared clock. */
async function setup(names, opt = {}) {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mirror-test-'));
  const s = { clock: AT, dbs: {}, dumps: [], saved: new Map(), ranges: [], root };
  for (const [n, label] of Object.entries(names)) s.dbs[n] = { size: 1048576, label };
  const noop = async () => {};
  const ops = {
    clusterId: async (url) => new URL(url).hostname,
    listDatabases: async () => { if (s.down) throw new Error(`cannot reach ${TARGET}`); return { ...s.dbs }; },
    createDatabase: async (a, n) => { s.dbs[n] = { size: 1, label: {} }; },
    dropDatabase: async (a, n) => { delete s.dbs[n]; },
    renameDatabase: async (a, from, to) => { s.dbs[to] = s.dbs[from]; delete s.dbs[from]; },
    labelDatabase: async (a, n, label) => { s.dbs[n].label = label; },
    listTables: async () => new Set(['public.a']),
    allowConnections: noop, ensureLog: noop, saveRun: noop, loadRuns: async () => [], loadOldRuns: async () => [],
    saveMirror: async (t, r) => { s.saved.set(r.device, r); },
    loadMirrors: async () => [...s.saved.values()],
    runCommand: async (cmd, args) => {
      if (cmd === 'pg_dump') {
        s.dumps.push(args[args.length - 1]);
        if (s.failDump) return { code: 1, stderr: `no connection to ${TARGET}` };
        fs.writeFileSync(args[args.indexOf('-f') + 1], crypto.randomBytes(3000000));
      }
      return { code: 0, stderr: '' };
    },
  };
  const env = { BACKUP_SOURCE_URL: 'postgresql://prod:s3cret@prod.internal/railway', BACKUP_TARGET_URL: TARGET, BACKUP_MIRROR_KEY: KEY, SECURITY_AGENT_KEY: AGENT_KEY, ...opt.env };
  s.newHub = () => { s.backup = B.createBackup({ env, ops, logger: quiet, now: () => s.clock, mirrorDir: path.join(root, 'hub'), tmpDir: root }); };
  s.newHub();
  const { app } = createApp({ pool: new PGlite(), env, logger: quiet, backup: { mirror: new Proxy({}, { get: (_, k) => s.backup.mirror[k] }) } });
  const server = http.createServer((req, res) => {
    if (/\/file/.test(req.url)) {
      s.ranges.push(req.headers.range || null);
      if (s.cut) { // the connection breaks part of the way
        s.cut -= 1;
        const write = res.write.bind(res);
        let sent = 0;
        res.write = (chunk, ...rest) => { sent += chunk.length; if (sent > 1000000) { res.destroy(); return false; } return write(chunk, ...rest); };
      }
    }
    app(req, res);
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  s.base = `http://127.0.0.1:${server.address().port}`;
  s.copies = path.join(root, 'mac', 'copies');
  s.mac = M.createMirror({
    dir: path.join(root, 'mac'), hub: s.base, key: KEY, device: 'Mac mini', log() {}, now: () => s.clock, sleep: () => new Promise((r) => setTimeout(r, 5)),
  });
  s.files = () => fs.readdirSync(s.copies).filter((f) => f.endsWith('.dump')).map((f) => f.slice(0, -5)).sort();
  s.page = async () => (await s.backup.status()).mirror.devices[0];
  s.close = () => { server.closeAllConnections(); server.close(); fs.rmSync(root, { recursive: true, force: true }); };
  return s;
}
const using = (names, fn, opt) => async () => { const s = await setup(names, opt); try { await fn(s); } finally { s.close(); } };

test('a new hub backup reaches the Mac without reading production again, and is reported', using({}, async (s) => {
  const r = await (await s.backup.run()).done;
  assert.equal(r.status, 'success');
  assert.deepEqual((await s.mac.sync()).error, null);
  assert.deepEqual(s.files(), [r.copy]);
  assert.equal(s.dumps.length, 1);
  const d = await s.page();
  assert.equal(d.level, 'ok');
  assert.deepEqual(d.holding.map((h) => [h.name, h.ok, h.on_hub]), [[r.copy, true, true]]);
}));
test('after a hub restart older copies are made from the playground server, never from production', using(
  { [nameAt(AT)]: OK, [nameAt(AT - 24 * HOUR)]: OK, [nameAt(AT - 48 * HOUR)]: { status: 'incomplete' } }, async (s) => {
    assert.equal((await s.mac.sync()).error, null);
    assert.deepEqual(s.files(), [nameAt(AT - 24 * HOUR), nameAt(AT)]);
    assert.equal(s.dumps.length, 2);
    for (const url of s.dumps) assert.match(url, /play\.internal.*\/backup_/);
    await s.mac.sync();
    assert.equal(s.dumps.length, 2, 'nothing is downloaded twice');
  }));
test('seven days: only 3 days stay on the Mac', using({}, async (s) => {
  for (let i = 0; i < 7; i += 1) {
    await (await s.backup.run()).done;
    s.clock += 10 * 60000;
    assert.equal((await s.mac.sync()).error, null);
    s.clock += 24 * HOUR - 10 * 60000;
  }
  assert.deepEqual(s.files(), [4, 5, 6].map((d) => nameAt(AT + d * 24 * HOUR)));
  assert.equal(fs.readdirSync(s.copies).length, 6);
}));
test('when the hub stops making copies the newest one is kept', using({ [nameAt(AT)]: OK, [nameAt(AT - 24 * HOUR)]: OK }, async (s) => {
  await s.mac.sync();
  s.clock += 10 * 24 * HOUR;
  s.down = true;
  assert.match((await s.mac.sync()).error, /503/);
  assert.deepEqual(s.files(), [nameAt(AT)]);
}));
test('a damaged newest copy does not push out the intact one', () => {
  const held = [{ name: nameAt(AT), ok: false }, { name: nameAt(AT - 24 * HOUR), ok: true }];
  assert.deepEqual(M.expired(held, AT + 240 * HOUR), [nameAt(AT)]);
});
test('a broken download continues where it stopped', using({ [nameAt(AT)]: OK }, async (s) => {
  s.cut = 1;
  assert.equal((await s.mac.sync()).error, null);
  assert.equal(s.ranges[0], null);
  assert.match(s.ranges[1], /^bytes=[1-9]\d*-$/);
  assert.equal((await s.page()).level, 'ok');
}));
test('a file that changes on the Mac is reported as damaged, then replaced', using({ [nameAt(AT)]: OK }, async (s) => {
  await s.mac.sync();
  const file = path.join(s.copies, `${nameAt(AT)}.dump`);
  fs.writeFileSync(file, crypto.randomBytes(3000000));
  s.clock += 25 * HOUR;
  assert.equal((await s.mac.holding())[0].ok, false);
  assert.equal((await s.mac.sync()).error, null);
  assert.equal((await s.mac.holding())[0].ok, true);
}));
test('a dump that fails is reported, without a password', using({ [nameAt(AT)]: OK }, async (s) => {
  s.failDump = true;
  assert.match((await s.mac.sync()).error, /could not make the file/);
  s.clock += 3 * HOUR;
  await s.mac.sync();
  const d = await s.page();
  assert.equal(d.level, 'danger');
  assert.match(d.reason, /Does not have the newest copy/);
  assert.ok(!JSON.stringify(d).includes('s3cret'));
}));
test('a silent Mac shows as a problem, also after a hub restart', using({ [nameAt(AT)]: OK }, async (s) => {
  await s.mac.sync();
  s.newHub();
  s.clock += 2 * HOUR;
  const d = await s.page();
  assert.equal(d.level, 'danger');
  assert.match(d.reason, /No report for 2 hours/);
  assert.equal(d.holding.length, 1);
}));
test('keys: none, wrong and the ERP agent key are refused; a short key on the hub is not used', async () => {
  const routes = [['GET', '/copies'], ['POST', '/prepare'], ['GET', `/copies/${nameAt(AT)}/file`], ['POST', '/report']];
  for (const [env, expected] of [[{}, 401], [{ BACKUP_MIRROR_KEY: 'short' }, 503]]) {
    const s = await setup({ [nameAt(AT)]: OK }, { env });
    try {
      for (const [method, p] of routes) {
        for (const h of [{}, { 'x-backup-mirror-key': 'short' }, { 'x-backup-mirror-key': AGENT_KEY }, { 'x-security-agent-key': AGENT_KEY }]) {
          assert.equal((await fetch(`${s.base}/mirror/v1${p}`, { method, headers: h })).status, expected);
        }
      }
    } finally { s.close(); }
  }
});
test('only recovery copies can be asked for', using({ railway: OK, [nameAt(AT)]: { status: 'incomplete' } }, async (s) => {
  const headers = { 'x-backup-mirror-key': KEY, 'content-type': 'application/json' };
  for (const name of ['railway', nameAt(AT), '../../etc/passwd', '']) {
    assert.equal((await fetch(`${s.base}/mirror/v1/prepare`, { method: 'POST', headers, body: JSON.stringify({ name }) })).status, 409);
    assert.equal((await fetch(`${s.base}/mirror/v1/copies/${encodeURIComponent(name || 'x')}/file`, { headers })).status, 409);
  }
  assert.equal(s.dumps.length, 0);
}));
test('the hub address must be https', () => {
  assert.equal(M.checkedUrl('https://hub.example/x'), 'https://hub.example');
  assert.throws(() => M.checkedUrl('http://hub.example'), /https/);
});

(async () => {
  let failed = 0;
  for (const t of tests) {
    try { await t.fn(); console.log(`PASS ${t.name}`); } catch (err) { failed += 1; console.log(`FAIL ${t.name}\n     ${err && err.stack}`); }
  }
  console.log(`\n${tests.length - failed} passed, ${failed} failed, ${tests.length} total`);
  process.exit(failed ? 1 : 0);
})();

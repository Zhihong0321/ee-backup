'use strict';

/**
 * Tests for the database backup. The two Postgres servers and pg_dump /
 * pg_restore are stand-ins in memory: no real database is touched.
 */

const assert = require('node:assert/strict');
const http = require('node:http');
const { PGlite } = require('@electric-sql/pglite');
const B = require('../src/backup');
const { createApp } = require('../src/app');

const SOURCE = 'postgresql://prod:s3cret@prod.internal:5432/railway';
const TARGET = 'postgresql://play:s3cret@play.internal:5432/railway';
const PASSWORD = 'test-admin-password-1';
const quiet = { log() {}, warn() {}, error() {} };
const AT = Date.UTC(2026, 11, 21, 19, 5, 0); // 22 Dec 2026 03:05 Malaysia time
const HOUR = 3600000;

const tests = [];
const test = (name, fn) => tests.push({ name, fn });
const nameOf = (url) => new URL(url).pathname.slice(1);

function fake(names, opt = {}) {
  const s = { dbs: {}, runs: new Map(), old: [], commands: [] };
  for (const [n, label] of Object.entries(names)) s.dbs[n] = { size: 1048576, label, allowConnections: true };
  s.ops = {
    clusterId: async (url) => (opt.sameCluster ? 'same' : new URL(url).hostname),
    listDatabases: async () => { if (opt.down) throw new Error(`cannot reach ${TARGET}`); return { ...s.dbs }; },
    createDatabase: async (a, n) => { s.dbs[n] = { size: 1, label: {}, allowConnections: true }; },
    dropDatabase: async (a, n) => { delete s.dbs[n]; },
    allowConnections: async (a, n, v) => { s.dbs[n].allowConnections = v; },
    renameDatabase: async (a, from, to) => {
      assert.ok(!s.dbs[to], `${to} already exists`);
      if (opt.failRename && opt.failRename(from, to)) throw new Error('rename failed');
      s.dbs[to] = s.dbs[from]; delete s.dbs[from];
    },
    labelDatabase: async (a, n, label) => { s.dbs[n].label = label; },
    listTables: async (url) => new Set((opt.tables || {})[nameOf(url)] || ['public.a', 'public.b']),
    cloneDatabase: async (a, from, to) => { assert.ok(s.dbs[from]); s.dbs[to] = { size: 1, label: {}, allowConnections: true }; },
    loadOldRuns: async () => s.old,
    ensureLog: async () => {},
    saveRun: async (t, r) => { s.runs.set(r.id, JSON.parse(JSON.stringify(r))); },
    loadRuns: async (t, n) => {
      if (opt.down) throw new Error(`cannot reach ${TARGET}`);
      return [...s.runs.values()].sort((x, y) => (x.id < y.id ? 1 : -1)).slice(0, n);
    },
    runCommand: async (cmd, args, env) => {
      s.commands.push({ cmd, args, env });
      return (cmd === 'pg_dump' ? opt.dump : opt.restore) || { code: 0, stderr: '' };
    },
    readColumns: async () => [{ table_name: 'invoice', name: 'id', type: 'integer', nullable: false, is_key: true, refers_to: null }],
  };
  s.clock = { t: AT };
  s.make = (env = { BACKUP_SOURCE_URL: SOURCE, BACKUP_TARGET_URL: TARGET }) => B.createBackup({
    env, ops: s.ops, logger: quiet, now: () => s.clock.t,
    sleep: async (ms) => { s.clock.t += ms; if (opt.onSleep) opt.onSleep(s); },
  });
  return s;
}
const go = async (s, b = s.make(), ...args) => (await b.run('test', ...args)).done;
const rec = (ms, extra) => ({ id: B.runId(ms), started: B.mytText(ms), kind: 'copy', host: B.HOST, status: 'success', ...extra });
const copyName = (ms) => `backup_${B.runId(ms)}`;
const backups = (s) => Object.keys(s.dbs).filter((n) => n.startsWith('backup_')).sort();
const PLAY = { railway: { note: 'play' }, railway_previous: { note: 'prev' }, playground_original: { note: 'orig' } };
const OK = { status: 'success', tables: 196, dump_mb: 600 };

test('five days: 3 newest copies are kept and the playground is never touched', async () => {
  const s = fake({ ...PLAY, backup_mine: {}, other: {} });
  for (let i = 0; i < 5; i += 1) { assert.equal((await go(s)).status, 'success'); s.clock.t += 24 * HOUR; }
  assert.deepEqual(backups(s), [2, 3, 4].map((d) => copyName(AT + d * 24 * HOUR)).concat('backup_mine'));
  for (const n of Object.keys(PLAY)) assert.deepEqual(s.dbs[n].label, PLAY[n]);
  assert.ok(s.dbs.other && !s.dbs[B.LOADING_DB]);
});
test('a failed run removes nothing and shows no password', async () => {
  const s = fake({ ...PLAY, [copyName(AT - 48 * HOUR)]: OK, [copyName(AT - 24 * HOUR)]: OK }, { dump: { code: 1, stderr: `could not connect to ${SOURCE}` } });
  const r = await go(s);
  assert.equal(r.status, 'failed');
  assert.equal(backups(s).length, 2);
  assert.ok(!JSON.stringify(r).includes('s3cret'));
  assert.equal((await s.make().status()).health.level, 'danger');
});
test('restore errors: the copy is kept and labelled', async () => {
  const s = fake({ [copyName(AT - 24 * HOUR)]: OK }, {
    restore: { code: 1, stderr: 'pg_restore: error: role x missing\npg_restore: warning: errors ignored on restore: 1' },
    tables: { [copyName(AT - 24 * HOUR)]: ['public.a', 'public.only_here'] },
  });
  const r = await go(s);
  assert.equal(r.status, 'completed with errors');
  assert.deepEqual(r.missing_tables, ['public.only_here']);
  const st = await s.make().status();
  assert.equal(st.health.level, 'warning');
  assert.equal(st.copies.length, 2);
});
test('incomplete copies never push out the good ones', async () => {
  const s = fake({ [copyName(AT - 72 * HOUR)]: OK, [copyName(AT - 48 * HOUR)]: OK, [copyName(AT - 24 * HOUR)]: { status: 'incomplete' } },
    { restore: { code: 1, stderr: 'pg_restore: error: connection lost' } });
  assert.equal((await go(s)).status, 'incomplete');
  assert.deepEqual(backups(s), [copyName(AT - 72 * HOUR), copyName(AT - 48 * HOUR), copyName(AT)]);
});
test('a restore that loads nothing is a failed run and keeps the copies', async () => {
  const s = fake({ [copyName(AT - 24 * HOUR)]: OK }, { restore: { code: 1, stderr: 'error: lost' } });
  s.ops.listTables = async () => new Set();
  assert.equal((await go(s)).status, 'failed');
  assert.equal(backups(s).length, 1);
});
test('put in playground: uses the chosen copy, keeps the copy and the original', async () => {
  const name = copyName(AT - 24 * HOUR);
  const s = fake({ ...PLAY, [name]: { ...OK, taken: 'T' } });
  assert.equal((await go(s, s.make(), 'refresh', name)).status, 'success');
  assert.equal(s.dbs.railway.label.taken, 'T');
  assert.deepEqual(s.dbs.railway_previous.label, { note: 'play' });
  assert.deepEqual(s.dbs.playground_original.label, { note: 'orig' });
  assert.ok(s.dbs[name]);
  assert.equal(s.commands.length, 0);
});
test('put in playground: a name that is not a copy changes nothing', async () => {
  const s = fake({ ...PLAY });
  for (const n of ['railway_previous', 'x"; DROP', undefined]) assert.equal((await go(s, s.make(), 'refresh', n)).status, 'failed');
  for (const n of Object.keys(PLAY)) assert.deepEqual(s.dbs[n].label, PLAY[n]);
});
test('put in playground: a swap that breaks half way puts the playground back', async () => {
  const name = copyName(AT - 24 * HOUR);
  const s = fake({ ...PLAY, [name]: OK }, { failRename: (from) => from === B.LOADING_DB });
  assert.equal((await go(s, s.make(), 'refresh', name)).status, 'failed');
  assert.deepEqual(s.dbs.railway.label, { note: 'play' });
});
test('production is never written to', async () => {
  const same = fake({}, { sameCluster: true });
  const addr = fake({});
  const env = { BACKUP_SOURCE_URL: SOURCE, BACKUP_TARGET_URL: 'postgresql://x:y@prod.internal/other' };
  for (const [s, b] of [[same, same.make()], [addr, addr.make(env)]]) {
    assert.match((await go(s, b)).message, /destroy production/);
    assert.equal(s.commands.length, 0);
    assert.equal(Object.keys(s.dbs).length, 0);
  }
});
test('passwords are not on the command line', async () => {
  const s = fake({});
  await go(s);
  assert.equal(s.commands.length, 2);
  for (const c of s.commands) { assert.ok(!c.args.join(' ').includes('s3cret')); assert.equal(c.env.PGPASSWORD, 's3cret'); }
});
test('next copy: 03:05 daily; at once when there is no recent good copy; an hour after a failed try', async () => {
  const noon = AT + 9 * HOUR;
  const due = async (names, runs = []) => {
    const s = fake(names); s.clock.t = noon; runs.forEach((r) => s.runs.set(r.id, r));
    return B.mytText(await s.make().nextDue());
  };
  assert.equal(await due({ [copyName(AT)]: OK }), '2026-12-23 03:05:00 MYT');
  assert.equal(await due({}), '2026-12-22 12:06:00 MYT');
  assert.equal(await due({ [copyName(AT - 48 * HOUR)]: OK }), '2026-12-22 12:06:00 MYT');
  assert.equal(await due({}, [rec(noon - 10 * 60000, { status: 'failed' })]), '2026-12-22 12:55:00 MYT');
  assert.equal(B.mytText(await fake({}, { down: true }).make().nextDue()), '2026-12-23 03:05:00 MYT');
});
test('automatic copy lets a running ee-backup finish, then makes its own', async () => {
  let sleeps = 0;
  const s = fake({ ...PLAY }, { onSleep: (x) => { sleeps += 1; if (sleeps === 4) x.old[0].status = 'success'; } });
  s.old = [rec(AT - 5 * 60000, { host: undefined, status: 'running' })];
  assert.equal((await s.make().scheduledRun()).started, true);
  assert.equal(sleeps, 4);
  assert.equal(backups(s).length, 1);
});
test('two jobs at once: the second is told one is running', async () => {
  const b = fake({}).make();
  const [x, y] = await Promise.all([b.run(), b.run()]);
  assert.deepEqual([x.started, y.started], [true, false]);
  await x.done;
});
test('restart marks cut-off runs as failed and does not touch a swap of ee-backup', async () => {
  const s = fake({ railway_previous: {} });
  const mine = rec(AT - 2 * 60000, { status: 'running' });
  s.runs.set(mine.id, mine);
  s.old = [rec(AT - 60000, { host: undefined, status: 'running' })];
  await s.make().markInterrupted();
  assert.equal(s.runs.get(mine.id).status, 'failed');
  assert.ok(s.dbs.railway_previous);
  s.old = [];
  await s.make().markInterrupted();
  assert.ok(s.dbs.railway, 'missing playground is put back');
});
test('health: ok, too old, failed last run, smaller, none, unreadable', () => {
  const c = (h, label) => ({ [copyName(AT - h * HOUR)]: { size: 1, label: { ...OK, ...label } } });
  const h = (dbs, runs, err) => B.assessHealth(B.copiesFrom(dbs), runs, AT, err);
  assert.equal(h(c(1), [rec(AT - HOUR)]).level, 'ok');
  assert.match(h(c(30)).reasons[0], /30 hours old/);
  assert.equal(h(c(5), [rec(AT, { status: 'failed' })]).level, 'danger');
  assert.equal(h({ ...c(1, { dump_mb: 100 }), ...c(25) }).level, 'warning');
  assert.equal(h({}, [null, {}, 5]).level, 'danger');
  assert.equal(h(null, null, 'down').level, 'danger');
  assert.equal(h({ [copyName(AT)]: null }).level, 'danger');
});
test('backup server down: status still answers, labelled, no password', async () => {
  const st = await fake({}, { down: true }).make().status();
  assert.equal(st.health.level, 'danger');
  assert.ok(!JSON.stringify(st).includes('s3cret'));
});
test('http: login needed; status, copy and tables work; missing settings are labelled', async () => {
  const s = fake({ ...PLAY });
  const pool = new PGlite();
  const J = { 'content-type': 'application/json' };
  for (const backup of [s.make(), s.make({})]) {
    const { app } = createApp({ pool, env: { ADMIN_PASSWORD: PASSWORD }, logger: quiet, backup });
    const server = http.createServer(app);
    await new Promise((r) => server.listen(0, '127.0.0.1', r));
    const base = `http://127.0.0.1:${server.address().port}`;
    try {
      for (const [m, p] of [['GET', '/api/backup'], ['POST', '/api/backup/run'], ['GET', '/api/schema']]) {
        assert.equal((await fetch(base + p, { method: m })).status, 401);
      }
      const login = await fetch(`${base}/api/login`, { method: 'POST', headers: J, body: JSON.stringify({ password: PASSWORD }) });
      const cookie = login.headers.get('set-cookie').split(';')[0];
      const get = async (p) => (await fetch(base + p, { headers: { cookie } })).json();
      const post = (body, h) => fetch(`${base}/api/backup/run`, { method: 'POST', headers: { cookie, ...J, ...h }, body });
      assert.ok((await get('/api/backup')).health.level);
      assert.equal((await post('{}', { origin: 'https://evil.example' })).status, 403);
      assert.equal((await (await post('{"action":"copy"}')).json()).ok, true);
      const schema = await get('/api/schema');
      assert.ok(schema.tables.length === 1 || /not set/.test(schema.error));
      assert.equal((await fetch(`${base}/schema`, { headers: { cookie } })).status, 200);
    } finally { server.closeAllConnections(); server.close(); }
  }
  assert.equal(backups(s).length, 1);
});
test('the columns query runs on a real Postgres engine', async () => {
  const db = new PGlite();
  await db.exec('CREATE TABLE a (id int PRIMARY KEY, n text); CREATE TABLE b (id int PRIMARY KEY, a_id int NOT NULL REFERENCES a(id));');
  const src = B.serverOps.readColumns.toString();
  const sql = src.slice(src.indexOf('`') + 1, src.lastIndexOf('`'));
  const { rows } = await db.query(sql);
  assert.equal(rows.length, 4);
  const fk = rows.find((r) => r.name === 'a_id');
  assert.deepEqual([fk.refers_to, fk.nullable, fk.is_key], ['a', false, false]);
  assert.equal(rows.find((r) => r.name === 'n').nullable, true);
});

(async () => {
  let failed = 0;
  for (const t of tests) {
    try { await t.fn(); console.log(`PASS ${t.name}`); } catch (err) { failed += 1; console.log(`FAIL ${t.name}\n     ${err && err.stack}`); }
  }
  console.log(`\n${tests.length - failed} passed, ${failed} failed, ${tests.length} total`);
  process.exit(failed ? 1 : 0);
})();

'use strict';

/**
 * Tests for the ee-security hub. Runs the real SQL against an in-memory
 * Postgres (PGlite) and the real web server on a random local port.
 * Never touches a real database.
 *
 *   npm test
 */

const assert = require('node:assert/strict');
const http = require('node:http');
const { PGlite } = require('@electric-sql/pglite');

const { createApp } = require('../src/app');
const { createStore, cleanRow, MAX_ROWS_PER_SYNC } = require('../src/store');
const { createAuth } = require('../src/auth');
const { suspicionReasons, cleanAppId, LEVELS } = require('../src/rules');

const ADMIN_PASSWORD = 'test-admin-password-1';
const AGENT_KEY = 'test-agent-key-1';

const tests = [];
function test(name, fn) {
  tests.push({ name, fn });
}

function quietLogger() {
  return { warn() {}, log() {}, error() {} };
}

function pglitePool() {
  const db = new PGlite();
  const pool = { fail: false, db, async query(text, params) { if (pool.fail) throw new Error('db down postgres://u:pw@host/db'); return db.query(text, params); } };
  return pool;
}

function hourIso(ms) {
  return new Date(Math.floor(ms / 3600000) * 3600000).toISOString();
}

function row(ip, extra = {}) {
  const now = Date.now();
  return {
    hour: hourIso(now), ip, hits: 1, s2xx: 1, last_path: '/domestic', last_user_agent: 'Mozilla/5.0',
    last_seen: new Date(now).toISOString(), ...extra,
  };
}

async function withServer(fn, options = {}) {
  const pool = options.pool || pglitePool();
  const env = { ADMIN_PASSWORD, SECURITY_AGENT_KEY: AGENT_KEY, ...(options.env || {}) };
  const { app, store } = createApp({ pool, env, logger: quietLogger() });
  await store.refreshBrakes();
  const server = http.createServer(app);
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const base = `http://127.0.0.1:${server.address().port}`;
  const call = async (method, path, { body, headers = {}, cookie } = {}) => {
    const res = await fetch(base + path, {
      method,
      redirect: 'manual',
      headers: {
        ...(body !== undefined ? { 'content-type': 'application/json' } : {}),
        ...(cookie ? { cookie } : {}),
        ...headers,
      },
      body: body !== undefined ? JSON.stringify(body) : undefined,
    });
    const text = await res.text();
    let json = null;
    try { json = JSON.parse(text); } catch (_) { /* not JSON */ }
    return { status: res.status, json, text, headers: res.headers };
  };
  const login = async () => {
    const res = await call('POST', '/api/login', { body: { password: ADMIN_PASSWORD } });
    return String(res.headers.get('set-cookie') || '').split(';')[0];
  };
  const agent = (body) => call('POST', '/agent/v1/sync', { body, headers: { 'x-security-agent-key': AGENT_KEY } });
  try {
    await fn({ call, login, agent, store, pool, base });
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
}

// ---------- pure ----------

test('rules: four levels, quiet caller has no warning, each rule gives a reason', () => {
  assert.equal(LEVELS.length, 4);
  assert.deepEqual(suspicionReasons({ hits: 900, auth_fail: 2 }), []);
  assert.deepEqual(suspicionReasons(null), []);
  assert.equal(suspicionReasons({
    probe_hits: 1, sensitive_hits: 1, rate_limited: 1, auth_fail: 20, not_found: 50, login_hits: 60, peak_hour_hits: 3000,
  }).length, 7);
});

test('cleanAppId: safe id only', () => {
  assert.equal(cleanAppId('Calculator'), 'calculator');
  assert.equal(cleanAppId("ee-admin'; DROP TABLE x;--"), 'ee-admindroptablex--');
  assert.equal(cleanAppId(''), 'unknown');
  assert.equal(cleanAppId(null), 'unknown');
});

test('cleanRow: bad rows are dropped, values are capped, a future hour is pulled back', () => {
  const now = Date.parse('2026-12-21T04:30:00Z');
  assert.equal(cleanRow('a', null, now), null);
  assert.equal(cleanRow('a', { hour: 'nope', ip: '1.1.1.1' }, now), null);
  assert.equal(cleanRow('a', { hour: '2026-12-21T04:00:00Z', ip: '' }, now), null);
  const cleaned = cleanRow('a', {
    hour: '2026-12-21T04:17:00Z', ip: '1.1.1.1', hits: -5, s2xx: '7', s4xx: 1e12, auth_fail: 'x',
    last_path: 'p'.repeat(999), last_user_agent: 'u'.repeat(999), last_seen: 'bad',
  }, now);
  assert.equal(cleaned.hour, '2026-12-21T04:00:00.000Z');
  assert.equal(cleaned.hits, 0);
  assert.equal(cleaned.s2xx, 7);
  assert.equal(cleaned.s4xx, 100000000);
  assert.equal(cleaned.auth_fail, 0);
  assert.equal(cleaned.last_path.length, 160);
  assert.equal(cleaned.last_user_agent.length, 200);
  const future = cleanRow('a', { hour: '2030-01-01T00:00:00Z', ip: '1.1.1.1' }, now);
  assert.equal(future.hour, '2026-12-21T04:00:00.000Z');
});

// ---------- store on real SQL ----------

test('store: counts from two reports of the same IP add up, per app', async () => {
  const store = createStore({ pool: pglitePool(), logger: quietLogger() });
  await store.refreshBrakes();
  await store.sync({ app: 'calculator', rows: [row('1.1.1.1', { hits: 3, s2xx: 3 }), row('2.2.2.2')] });
  await store.sync({ app: 'calculator', rows: [row('1.1.1.1', { hits: 2, s2xx: 1, s4xx: 1, not_found: 1 })] });
  await store.sync({ app: 'ee-admin', rows: [row('1.1.1.1', { hits: 10, s2xx: 10 })] });
  const all = await store.totals(24, null);
  assert.equal(all.hits, 16);
  assert.equal(all.callers, 2);
  const calc = await store.totals(24, 'calculator');
  assert.equal(calc.hits, 6);
  assert.equal(calc.not_found, 1);
  const top = await store.top(24, null);
  assert.equal(top.items[0].ip, '1.1.1.1');
  assert.equal(top.items[0].hits, 15);
  assert.equal(top.items[0].apps, 'calculator, ee-admin');
});

test('store: the same IP twice in one report is merged, not an error', async () => {
  const store = createStore({ pool: pglitePool(), logger: quietLogger() });
  const out = await store.sync({ app: 'calculator', rows: [row('1.1.1.1'), row('1.1.1.1'), row('1.1.1.1')] });
  assert.equal(out.received, 3);
  assert.equal((await store.totals(24, 'calculator')).hits, 3);
  assert.equal(store.getStatus().last_write_ok, true);
});

test('store: suspicious list carries plain reasons, quiet callers are left out', async () => {
  const store = createStore({ pool: pglitePool(), logger: quietLogger() });
  await store.sync({
    app: 'calculator',
    rows: [
      row('9.9.9.9', { hits: 4, s4xx: 4, not_found: 4, probe_hits: 4, last_probe_path: '/.env' }),
      row('8.8.8.8', { hits: 30, s4xx: 30, auth_fail: 30 }),
      row('7.7.7.7', { hits: 500, s2xx: 500 }),
    ],
  });
  const out = await store.suspicious(24, null);
  const ips = out.items.map((r) => r.ip);
  assert.deepEqual(ips, ['9.9.9.9', '8.8.8.8']);
  assert.match(out.items[0].reasons[0], /\.env/);
  assert.match(out.items[1].reasons[0], /30 requests refused/);
});

test('store: timeline by hour for short periods, by day for long ones', async () => {
  const store = createStore({ pool: pglitePool(), logger: quietLogger() });
  await store.sync({ app: 'calculator', rows: [row('1.1.1.1', { hits: 5 })] });
  const hourly = await store.timeline(24, null);
  assert.equal(hourly.unit, 'hour');
  assert.equal(hourly.items[0].hits, 5);
  const daily = await store.timeline(168, null);
  assert.equal(daily.unit, 'day');
  assert.equal(daily.items[0].hits, 5);
});

test('store: too many rows in one report are cut and counted, the rest are stored', async () => {
  const store = createStore({ pool: pglitePool(), logger: quietLogger() });
  const rows = [];
  for (let i = 0; i < MAX_ROWS_PER_SYNC + 25; i += 1) rows.push(row(`10.${Math.floor(i / 65536)}.${Math.floor(i / 256) % 256}.${i % 256}`));
  const out = await store.sync({ app: 'calculator', rows });
  assert.equal(out.received, MAX_ROWS_PER_SYNC);
  assert.equal(store.getStatus().rows_rejected, 25);
  assert.equal((await store.totals(24, null)).hits, MAX_ROWS_PER_SYNC);
});

test('store: a report full of rubbish never throws and still answers', async () => {
  const store = createStore({ pool: pglitePool(), logger: quietLogger() });
  await store.refreshBrakes();
  for (const payload of [null, undefined, {}, { app: 5, rows: 'x' }, { app: 'a', rows: [null, 1, 'x', {}, []] }, { rows: [{ hour: {}, ip: [] }] }]) {
    const out = await store.sync(payload);
    assert.equal(out.ok, true);
    assert.equal(out.received, 0);
  }
});

test('store: database down keeps the counts and writes them when it is back', async () => {
  const pool = pglitePool();
  const store = createStore({ pool, logger: quietLogger() });
  await store.sync({ app: 'calculator', rows: [row('1.1.1.1')] });
  pool.fail = true;
  const out = await store.sync({ app: 'calculator', rows: [row('1.1.1.1', { hits: 4 }), row('2.2.2.2')] });
  assert.equal(out.ok, true);
  assert.equal(store.getStatus().waiting_for_retry, 2);
  assert.equal(store.getStatus().last_write_ok, false);
  assert.ok(!/pw@host/.test(store.getStatus().last_error), 'connection string is not shown');
  pool.fail = false;
  await store.tick();
  assert.equal(store.getStatus().waiting_for_retry, 0);
  assert.equal((await store.totals(24, null)).hits, 6);
});

test('brake: before the database is read the hub answers "unknown", so agents keep their level', async () => {
  const pool = pglitePool();
  pool.fail = true;
  const store = createStore({ pool, logger: quietLogger() });
  await store.refreshBrakes();
  const out = await store.sync({ app: 'calculator', rows: [] });
  assert.equal(out.brake, null);
  pool.fail = false;
  await store.refreshBrakes();
  assert.equal((await store.sync({ app: 'calculator', rows: [] })).brake.level, 0);
});

test('brake: a level set on one hub is read by a restarted hub', async () => {
  const pool = pglitePool();
  const first = createStore({ pool, logger: quietLogger() });
  await first.refreshBrakes();
  const result = await first.setBrake('calculator', 2, { label: 'admin', ip: '1.2.3.4', note: 'attack' });
  assert.equal(result.ok, true);
  assert.equal(result.saved, true);
  const second = createStore({ pool, logger: quietLogger() });
  await second.refreshBrakes();
  const out = await second.sync({ app: 'calculator', rows: [] });
  assert.equal(out.brake.level, 2);
  assert.ok(out.brake.frozen_at);
  assert.equal((await second.sync({ app: 'ee-admin', rows: [] })).brake.level, 0, 'other app untouched');
  const history = await second.history(null);
  assert.equal(history.items.length, 1);
  assert.equal(history.items[0].note, 'attack');
});

test('brake: freeze time is kept between levels and cleared on release; bad levels are refused', async () => {
  const store = createStore({ pool: pglitePool(), logger: quietLogger() });
  await store.refreshBrakes();
  const one = await store.setBrake('calculator', 1, {});
  const three = await store.setBrake('calculator', '3', {});
  assert.equal(three.brake.frozen_at, one.brake.frozen_at);
  assert.equal((await store.setBrake('calculator', 0, {})).brake.frozen_at, null);
  for (const bad of [4, -1, 'x', 1.5, null, undefined, true, '']) {
    assert.equal((await store.setBrake('calculator', bad, {})).ok, false);
  }
  assert.equal(store.brakeView('calculator').level, 0);
});

test('brake: database down still applies the level in memory, labelled not saved, saved later', async () => {
  const pool = pglitePool();
  const store = createStore({ pool, logger: quietLogger() });
  await store.refreshBrakes();
  pool.fail = true;
  const result = await store.setBrake('calculator', 3, {});
  assert.equal(result.ok, true);
  assert.equal(result.saved, false);
  assert.equal((await store.sync({ app: 'calculator', rows: [] })).brake.level, 3);
  pool.fail = false;
  await store.tick();
  assert.equal(store.brakeView('calculator').saved, true);
});

test('apps: both ERPs are listed before reporting; contact and applied level are tracked', async () => {
  const store = createStore({ pool: pglitePool(), logger: quietLogger() });
  await store.refreshBrakes();
  let apps = store.listApps();
  assert.deepEqual(apps.map((a) => a.app).sort(), ['calculator', 'ee-admin']);
  assert.equal(apps[0].agent.ever_reported, false);
  await store.setBrake('calculator', 1, {});
  await store.sync({ app: 'calculator', applied_level: 0, rows: [], stats: { blocked: 3, refused_logins: 2 } });
  let calc = store.listApps().find((a) => a.app === 'calculator');
  assert.equal(calc.agent.connected, true);
  assert.equal(calc.agent.level_applied, false);
  await store.sync({ app: 'calculator', applied_level: 1, rows: [], stats: { blocked: 3, refused_logins: 2 } });
  calc = store.listApps().find((a) => a.app === 'calculator');
  assert.equal(calc.agent.level_applied, true);
  assert.equal(calc.agent.refused_logins_since_change, 2);
});

test('live: the last five minutes, filtered by app', async () => {
  const store = createStore({ pool: pglitePool(), logger: quietLogger() });
  await store.sync({ app: 'calculator', rows: [row('1.1.1.1', { hits: 5 })] });
  await store.sync({ app: 'ee-admin', rows: [row('2.2.2.2', { hits: 2 })] });
  assert.equal(store.getLive(null).requests, 7);
  assert.equal(store.getLive('ee-admin').requests, 2);
  assert.equal(store.getLive('ee-admin').items[0].apps, 'ee-admin');
});

// ---------- login ----------

test('auth: wrong password is refused, 10 wrong tries lock that IP only', () => {
  const auth = createAuth({ env: { ADMIN_PASSWORD } });
  assert.equal(auth.login('1.1.1.1', 'nope').status, 401);
  assert.equal(auth.login('1.1.1.1', '').status, 401);
  assert.equal(auth.login('1.1.1.1', undefined).status, 401);
  for (let i = 0; i < 10; i += 1) auth.login('5.5.5.5', 'wrong');
  assert.equal(auth.login('5.5.5.5', ADMIN_PASSWORD).status, 429);
  assert.equal(auth.login('6.6.6.6', ADMIN_PASSWORD).ok, true);
});

test('auth: a missing or short ADMIN_PASSWORD lets nobody in', () => {
  assert.equal(createAuth({ env: {} }).login('1.1.1.1', '').status, 503);
  assert.equal(createAuth({ env: { ADMIN_PASSWORD: 'short' } }).login('1.1.1.1', 'short').status, 503);
});

test('auth: an expired or forged session is not accepted', () => {
  let now = Date.now();
  const auth = createAuth({ env: { ADMIN_PASSWORD }, now: () => now });
  const cookie = auth.login('1.1.1.1', ADMIN_PASSWORD).cookie;
  const req = (value) => ({ headers: { cookie: `sec_session=${encodeURIComponent(value)}` } });
  assert.equal(auth.isLoggedIn(req(cookie)), true);
  assert.equal(auth.isLoggedIn(req(`${Date.now() + 9e9}.deadbeef`)), false);
  assert.equal(auth.isLoggedIn(req('rubbish')), false);
  assert.equal(auth.isLoggedIn({ headers: {} }), false);
  now += 13 * 60 * 60 * 1000;
  assert.equal(auth.isLoggedIn(req(cookie)), false);
});

// ---------- web server ----------

test('http: health is open; the page and its data need a login', async () => {
  await withServer(async ({ call }) => {
    assert.equal((await call('GET', '/health')).status, 200);
    const page = await call('GET', '/');
    assert.equal(page.status, 302);
    assert.equal(page.headers.get('location'), '/login');
    assert.equal((await call('GET', '/api/overview')).status, 401);
    assert.equal((await call('POST', '/api/brake', { body: { app: 'all', level: 3 } })).status, 401);
    assert.equal((await call('GET', '/login')).status, 200);
  });
});

test('http: an agent needs the key; a report is stored and the brake comes back', async () => {
  await withServer(async ({ call, agent, store }) => {
    assert.equal((await call('POST', '/agent/v1/sync', { body: { app: 'calculator' } })).status, 401);
    assert.equal((await call('POST', '/agent/v1/sync', { body: {}, headers: { 'x-security-agent-key': 'wrong' } })).status, 401);
    const out = await agent({ app: 'calculator', applied_level: 0, rows: [row('1.1.1.1')] });
    assert.equal(out.status, 200);
    assert.equal(out.json.received, 1);
    assert.equal(out.json.brake.level, 0);
    assert.equal((await store.totals(24, 'calculator')).hits, 1);
  });
});

test('http: no agent key set on the hub means no agent is accepted', async () => {
  await withServer(async ({ call }) => {
    const out = await call('POST', '/agent/v1/sync', { body: {}, headers: { 'x-security-agent-key': '' } });
    assert.equal(out.status, 503);
  }, { env: { SECURITY_AGENT_KEY: '' } });
});

test('http: login, pull the brake for one ERP, the agent receives it, then all ERPs, then release', async () => {
  await withServer(async ({ call, login, agent }) => {
    assert.equal((await call('POST', '/api/login', { body: { password: 'wrong' } })).status, 401);
    const cookie = await login();
    assert.match(cookie, /^sec_session=/);
    assert.equal((await call('GET', '/', { cookie })).status, 200);

    const one = await call('POST', '/api/brake', { cookie, body: { app: 'calculator', level: 2, note: 'test' } });
    assert.equal(one.status, 200);
    assert.equal(one.json.saved, true);
    assert.equal((await agent({ app: 'calculator', rows: [] })).json.brake.level, 2);
    assert.equal((await agent({ app: 'ee-admin', rows: [] })).json.brake.level, 0);

    const all = await call('POST', '/api/brake', { cookie, body: { app: 'all', level: 3 } });
    assert.equal(all.json.results.length, 2);
    assert.equal((await agent({ app: 'ee-admin', rows: [] })).json.brake.level, 3);

    assert.equal((await call('POST', '/api/brake', { cookie, body: { app: 'all', level: 9 } })).status, 400);
    assert.equal((await call('POST', '/api/brake', { cookie, body: { level: 1 } })).status, 400);

    await call('POST', '/api/brake', { cookie, body: { app: 'all', level: 0 } });
    assert.equal((await agent({ app: 'calculator', rows: [] })).json.brake.level, 0);

    const overview = await call('GET', '/api/overview?hours=24&app=all', { cookie });
    assert.equal(overview.status, 200);
    assert.equal(overview.json.history.items.length, 5);
    assert.equal(overview.json.apps.items.length, 2);
  });
});

test('http: a brake request sent from another site is refused', async () => {
  await withServer(async ({ call, login }) => {
    const cookie = await login();
    const out = await call('POST', '/api/brake', {
      cookie, body: { app: 'all', level: 3 }, headers: { origin: 'https://evil.example' },
    });
    assert.equal(out.status, 403);
  });
});

test('http: with the database down the page data still comes back, each broken part labelled', async () => {
  const pool = pglitePool();
  await withServer(async ({ call, login }) => {
    const cookie = await login();
    pool.fail = true;
    const overview = await call('GET', '/api/overview', { cookie });
    assert.equal(overview.status, 200);
    assert.match(overview.json.totals.error, /not available/);
    assert.match(overview.json.top.error, /not available/);
    assert.ok(Array.isArray(overview.json.apps.items), 'brake section still works from memory');
    assert.ok(!JSON.stringify(overview.json).includes('pw@host'));
    const brake = await call('POST', '/api/brake', { cookie, body: { app: 'calculator', level: 3 } });
    assert.equal(brake.status, 200);
    assert.equal(brake.json.saved, false);
  }, { pool });
});

test('http: a report that is not JSON gets an error answer, not a crash', async () => {
  await withServer(async ({ base }) => {
    const res = await fetch(`${base}/agent/v1/sync`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-security-agent-key': AGENT_KEY },
      body: '{not json',
    });
    assert.equal(res.status, 400);
    assert.equal((await fetch(`${base}/health`)).status, 200);
  });
});

// ---------- runner ----------

(async () => {
  let passed = 0;
  let failed = 0;
  // A test that never settles counts as failed instead of ending the run early.
  const withTimeout = (fn, name) => Promise.race([
    Promise.resolve().then(fn),
    new Promise((_, reject) => setTimeout(() => reject(new Error(`timed out: ${name}`)), 30000)),
  ]);
  for (const t of tests) {
    try {
      await withTimeout(t.fn, t.name);
      passed += 1;
      console.log(`PASS ${t.name}`);
    } catch (err) {
      failed += 1;
      console.log(`FAIL ${t.name}\n     ${err && err.message ? err.message : err}`);
    }
  }
  console.log(`\n${passed} passed, ${failed} failed, ${tests.length} total`);
  process.exit(failed || passed !== tests.length ? 1 : 0);
})();

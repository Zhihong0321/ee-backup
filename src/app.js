'use strict';

/**
 * src/app.js
 * The hub's web server.
 *
 *   GET  /health                 platform health check
 *   POST /agent/v1/sync          an ERP's agent reports traffic and reads its brake level
 *   GET  /login, POST /api/login, POST /api/logout
 *   GET  /                       Security and Defence page (admin)
 *   GET  /api/overview?app=&hours=   data for the page (admin)
 *   POST /api/brake {app, level, note}   change the brake of one app, or "all" (admin)
 *   GET  /api/backup             recovery copies, their health and the runs (admin)
 *   POST /api/backup/run         make a copy now, or put a copy in the playground (admin)
 *   GET  /mirror/v1/copies       recovery copies the Mac mini can download (mirror key)
 *   POST /mirror/v1/prepare {name}   make the file of one copy ready
 *   GET  /mirror/v1/copies/:name/file?sha256=   the file; can be resumed
 *   POST /mirror/v1/report       which copies the Mac mini is holding
 *   GET  /schema, GET /api/schema    tables and columns of production (admin)
 */

const path = require('path');
const express = require('express');
const { createStore } = require('./store');
const { createAuth } = require('./auth');
const { createBackup } = require('./backup');
const { LEVELS, RULES, safeMessage, cleanAppId } = require('./rules');

const PUBLIC_DIR = path.join(__dirname, '..', 'public');

function clampHours(value) {
  const n = parseInt(value, 10);
  if (!Number.isFinite(n)) return 24;
  return Math.min(720, Math.max(1, n));
}

function createApp(options = {}) {
  const env = options.env || process.env;
  const store = options.store || createStore({ pool: options.pool, now: options.now, logger: options.logger });
  const auth = options.auth || createAuth({ env, now: options.now });

  const backup = options.backup || createBackup({ env, now: options.now, logger: options.logger });

  const app = express();
  app.disable('x-powered-by');
  app.set('trust proxy', 1);

  app.use((req, res, next) => {
    res.set('X-Content-Type-Options', 'nosniff');
    res.set('X-Frame-Options', 'DENY');
    res.set('Referrer-Policy', 'no-referrer');
    res.set('Content-Security-Policy', "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'; form-action 'self'");
    next();
  });

  app.get('/health', (req, res) => res.json({ ok: true }));

  // Runs one section of the overview. A failure becomes an error label for
  // that section only; the rest of the page is still returned.
  async function section(fn) {
    try {
      return await fn();
    } catch (err) {
      return { error: `not available: ${safeMessage(err)}` };
    }
  }

  // ---------- agents ----------

  app.post('/agent/v1/sync', auth.requireAgent, express.json({ limit: '4mb' }), async (req, res) => {
    const result = await store.sync(req.body || {});
    res.json(result);
  });

  // ---------- login ----------

  app.get('/login', (req, res) => {
    if (auth.isLoggedIn(req)) return res.redirect('/');
    res.set('Cache-Control', 'no-store');
    return res.sendFile(path.join(PUBLIC_DIR, 'login.html'));
  });

  app.post('/api/login', auth.sameOriginOnly, express.json({ limit: '10kb' }), (req, res) => {
    const result = auth.login(String(req.ip || 'unknown'), req.body ? req.body.password : '');
    if (!result.ok) return res.status(result.status).json({ ok: false, error: result.error });
    res.set('Set-Cookie', auth.cookieHeader(req, result.cookie, Math.floor(auth.SESSION_MS / 1000)));
    return res.json({ ok: true });
  });

  app.post('/api/logout', auth.sameOriginOnly, (req, res) => {
    res.set('Set-Cookie', auth.cookieHeader(req, '', 0));
    res.json({ ok: true });
  });

  // ---------- page ----------

  app.get('/', auth.requireAdminPage, (req, res) => {
    res.set('Cache-Control', 'no-store');
    res.sendFile(path.join(PUBLIC_DIR, 'index.html'));
  });

  app.get('/api/overview', auth.requireAdminApi, async (req, res) => {
    try {
      const hours = clampHours(req.query.hours);
      const rawApp = String(req.query.app || '').trim();
      const appFilter = rawApp && rawApp !== 'all' ? cleanAppId(rawApp) : null;
      res.set('Cache-Control', 'no-store');
      res.json({
        generated_at: new Date().toISOString(),
        hours,
        app: appFilter,
        levels: LEVELS,
        rules: RULES,
        my_ip: String(req.ip || ''),
        setup: await section(async () => auth.setupStatus()),
        apps: await section(async () => ({ items: store.listApps() })),
        live: await section(async () => store.getLive(appFilter, 15)),
        totals: await section(() => store.totals(hours, appFilter)),
        suspicious: await section(() => store.suspicious(hours, appFilter)),
        top: await section(() => store.top(hours, appFilter)),
        timeline: await section(() => store.timeline(hours, appFilter)),
        history: await section(() => store.history(appFilter, 50)),
        hub: await section(async () => store.getStatus()),
      });
    } catch (err) {
      res.status(500).json({ error: `overview unavailable: ${safeMessage(err)}` });
    }
  });

  app.post('/api/brake', auth.requireAdminApi, auth.sameOriginOnly, express.json({ limit: '10kb' }), async (req, res) => {
    try {
      const body = req.body || {};
      const target = String(body.app || '').trim();
      if (!target) return res.status(400).json({ ok: false, error: 'app is required (an app id, or "all")' });
      const actor = { label: 'admin', ip: req.ip, note: body.note };
      const targets = target === 'all' ? store.listApps().map((a) => a.app) : [cleanAppId(target)];
      const results = [];
      for (const appId of targets) results.push(await store.setBrake(appId, body.level, actor));
      const failed = results.find((r) => !r.ok);
      if (failed) return res.status(400).json({ ok: false, error: failed.error, results });
      return res.json({ ok: true, saved: results.every((r) => r.saved), results });
    } catch (err) {
      return res.status(500).json({ ok: false, error: `brake not changed: ${safeMessage(err)}` });
    }
  });

  // ---------- database backup ----------

  app.get('/api/backup', auth.requireAdminApi, async (req, res) => {
    res.set('Cache-Control', 'no-store');
    res.json(await section(() => backup.status()));
  });

  app.post('/api/backup/run', auth.requireAdminApi, auth.sameOriginOnly, express.json({ limit: '10kb' }), async (req, res) => {
    const body = req.body || {};
    const out = await section(() => backup.run('manual', body.action === 'refresh' ? 'refresh' : 'copy', body.copy));
    res.json({ ok: Boolean(out.started), message: out.message || `Backup not started: ${out.error || 'unknown reason'}` });
  });

  // ---------- second copies on the Mac mini ----------

  const noStore = (req, res, next) => { res.set('Cache-Control', 'no-store'); next(); };
  const mirrorCall = (fn) => async (req, res) => {
    try {
      await fn(req, res);
    } catch (err) {
      if (!res.headersSent) res.status(503).json({ ok: false, error: `not available: ${safeMessage(err)}` });
    }
  };
  app.use('/mirror/v1', noStore, auth.requireMirror, express.json({ limit: '64kb' }));

  app.get('/mirror/v1/copies', mirrorCall(async (req, res) => {
    res.json({ ok: true, ...await backup.mirror.list() });
  }));

  app.post('/mirror/v1/prepare', mirrorCall(async (req, res) => {
    const out = await backup.mirror.prepare(String((req.body || {}).name || ''));
    res.status(out.ok ? 202 : 409).json({ ok: out.ok, message: out.message });
  }));

  app.get('/mirror/v1/copies/:name/file', (req, res, next) => {
    const file = backup.mirror.file(req.params.name, String(req.query.sha256 || ''));
    if (!file) return res.status(409).json({ ok: false, error: 'That file is not ready. Read the list again.' });
    return res.sendFile(file, { cacheControl: false, headers: { 'Content-Type': 'application/octet-stream' } }, (err) => {
      if (err && !res.headersSent) next(err);
    });
  });

  app.post('/mirror/v1/report', mirrorCall(async (req, res) => {
    const out = await backup.mirror.report(req.body);
    res.status(out.ok ? 200 : 400).json(out);
  }));

  app.get('/schema', auth.requireAdminPage, (req, res) => {
    res.set('Cache-Control', 'no-store');
    res.sendFile(path.join(PUBLIC_DIR, 'schema.html'));
  });

  app.get('/api/schema', auth.requireAdminApi, async (req, res) => {
    res.set('Cache-Control', 'no-store');
    res.json(await section(() => backup.schema()));
  });

  app.use(express.static(PUBLIC_DIR, { index: false, maxAge: 0 }));

  app.use((req, res) => res.status(404).json({ error: 'not found' }));
  // eslint-disable-next-line no-unused-vars
  app.use((err, req, res, next) => {
    if (res.headersSent) return;
    const status = err && err.status >= 400 && err.status < 500 ? err.status : 500;
    res.status(status).json({ ok: false, error: status === 500 ? 'server error' : safeMessage(err) });
  });

  return { app, store, auth, backup };
}

module.exports = { createApp, clampHours };

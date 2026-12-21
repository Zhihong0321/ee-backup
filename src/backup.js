'use strict';

/**
 * src/backup.js
 * Emergency-recovery copies of the production database. Took over from the
 * ee-backup app.
 *
 * Every day at 03:05 (Malaysia time) pg_dump reads production (read only) and
 * the copy is loaded into its own database, named by date (backup_YYYYMMDD_HHMMSS),
 * on the playground Postgres server. The newest 3 copies are kept. Because each
 * copy is loaded, it is proven to restore and can be opened at once.
 *
 * The playground database is not touched, except when someone presses "Put in
 * playground" on the page. Run history: database ee_backup_log, table copy_runs.
 *
 * A machine outside Railway (the Mac mini) keeps its own copies: src/mirror.js.
 *
 * Settings: BACKUP_SOURCE_URL (production), BACKUP_TARGET_URL (playground server).
 */

const fs = require('fs');
const os = require('os');
const path = require('path');
const { spawn } = require('child_process');
const { Client } = require('pg');
const { safeMessage } = require('./rules');
const { createMirror } = require('./mirror');

const MYT_MS = 8 * 3600000;
const RUN_AT_MS = (3 * 60 + 5) * 60000; // 03:05 Malaysia time
const MAX_COPIES = 3;
const COPY_NAME = /^backup_\d{8}_\d{6}$/; // only databases named like this are ever removed
const HISTORY_LIMIT = 30;
const RUN_STALE_MS = 3 * 3600000; // a "running" record older than this is dead
const COPY_TOO_OLD_HOURS = 26;
const SIZE_DROP_WARN = 0.8;
const STDERR_MAX = 2000000;
const STATUS_CACHE_MS = 10000;

const HOST = 'ee-security';
const MAINTENANCE_DB = 'postgres';
const LOADING_DB = 'ee_security_loading';
const PREVIOUS_DB = 'railway_previous';
const ORIGINAL_DB = 'playground_original';
const LOG_DB = 'ee_backup_log';

const SUCCESS = 'success';
const WITH_ERRORS = 'completed with errors';
const INCOMPLETE = 'incomplete';
const FAILED = 'failed';
const RUNNING = 'running';

// ---------- small helpers ----------

const ident = (name) => `"${String(name).replace(/"/g, '""')}"`;
const literal = (value) => `'${String(value).replace(/'/g, "''")}'`;

function mytParts(ms) {
  const iso = new Date(ms + MYT_MS).toISOString();
  return { date: iso.slice(0, 10), time: iso.slice(11, 19) };
}
function mytText(ms) {
  const p = mytParts(ms);
  return `${p.date} ${p.time} MYT`;
}
function runId(ms) {
  const p = mytParts(ms);
  return `${p.date.replace(/-/g, '')}_${p.time.replace(/:/g, '')}`;
}
/** Start time of a run, from its id (YYYYMMDD_HHMMSS, Malaysia time). NaN when unusable. */
function runStartMs(run) {
  const m = /^(\d{4})(\d\d)(\d\d)_(\d\d)(\d\d)(\d\d)/.exec(String((run && run.id) || ''));
  if (!m) return NaN;
  return Date.UTC(+m[1], m[2] - 1, +m[3], +m[4], +m[5], +m[6]) - MYT_MS;
}
function nextRunMs(ms) {
  const day = Math.floor((ms + MYT_MS) / 86400000) * 86400000 - MYT_MS;
  const due = day + RUN_AT_MS;
  return due > ms ? due : due + 86400000;
}

function withDatabase(url, database) {
  const u = new URL(url);
  u.pathname = `/${encodeURIComponent(database)}`;
  return u.toString();
}
function databaseName(url) {
  try {
    return decodeURIComponent(new URL(url).pathname.replace(/^\//, '')) || 'railway';
  } catch (_) {
    return 'railway';
  }
}
function describe(url) {
  if (!url) return 'not set';
  try {
    return `${new URL(url).hostname} / ${databaseName(url)}`;
  } catch (_) {
    return 'address not readable';
  }
}
function sameServer(a, b) {
  const x = new URL(a);
  const y = new URL(b);
  return x.hostname.toLowerCase() === y.hostname.toLowerCase() && (x.port || '5432') === (y.port || '5432');
}
/** Command-line address without the password, which goes in the environment. */
function commandTarget(url) {
  const u = new URL(url);
  const password = decodeURIComponent(u.password);
  u.password = '';
  return { url: u.toString(), env: { PGPASSWORD: password, PGCONNECT_TIMEOUT: '30' } };
}

/** { status, count, samples } from pg_restore's exit code and messages. */
function readRestoreResult(code, stderr) {
  const output = String(stderr || '');
  const ignored = /errors ignored on restore:\s*(\d+)/.exec(output);
  if (code === 0 && !ignored) return { status: SUCCESS, count: 0, samples: [] };
  const lines = output.split('\n').filter((l) => /error:/i.test(l));
  const samples = lines.length ? lines.slice(0, 15).map(safeMessage) : [safeMessage(output.slice(-1000))];
  if (ignored) return { status: WITH_ERRORS, count: Number(ignored[1]), samples };
  return { status: INCOMPLETE, count: Math.max(lines.length, 1), samples };
}

/** The dated copies on the backup server, newest first. Other databases are left out. */
function copiesFrom(databases) {
  return Object.entries(databases || {})
    .filter(([name]) => COPY_NAME.test(name))
    .map(([name, info]) => {
      const label = (info && info.label) || {};
      const takenMs = runStartMs({ id: name.slice('backup_'.length) });
      const status = label.status || 'not labelled';
      return {
        name, taken_ms: takenMs, taken: label.taken || name.slice('backup_'.length), status,
        good: status === SUCCESS || status === WITH_ERRORS,
        errors: Number(label.errors) || 0, tables: label.tables || null, dump_mb: label.dump_mb || null,
        missing: Number(label.missing) || 0, size_mb: Math.round((Number(info && info.size) || 0) / 1048576),
      };
    })
    .sort((a, b) => (a.name < b.name ? 1 : -1));
}

/**
 * Plain-language health: { level: ok | warning | danger, reasons }.
 * Labels only: it never stops a run.
 */
function assessHealth(copies, runs, nowMs, copiesError) {
  const reasons = [];
  let level = 'ok';
  const add = (lvl, reason) => {
    reasons.push(reason);
    if (lvl === 'danger' || level === 'ok') level = lvl;
  };
  if (copiesError) {
    add('danger', `The copies cannot be read, so the backup is not confirmed: ${copiesError}`);
    return { level, reasons, hours_since_good: null };
  }
  const goods = (copies || []).filter((c) => c && c.good);
  const good = goods[0];
  const hours = good ? Math.round(((nowMs - good.taken_ms) / 3600000) * 10) / 10 : null;
  if (!good) add('danger', 'There is no good recovery copy yet.');
  else if (hours > COPY_TOO_OLD_HOURS) add('danger', `The newest good copy is ${hours} hours old. One is expected every 24 hours.`);

  const last = (Array.isArray(runs) ? runs : []).find((r) => r && r.kind === 'copy' && r.status !== RUNNING);
  if (last && last.status !== SUCCESS && last.status !== WITH_ERRORS) {
    add('danger', `The last run did not make a good copy (${last.status || 'unknown'}): ${last.message || 'no details'}`);
  }
  if (good) {
    if (good.status === WITH_ERRORS) add('warning', `The newest good copy has ${good.errors} restore error(s).`);
    if (good.missing > 0) add('warning', `${good.missing} table(s) of the copy before are not in the newest copy.`);
    const before = goods[1];
    if (before && good.dump_mb > 0 && good.dump_mb < before.dump_mb * SIZE_DROP_WARN) {
      add('warning', `The newest copy is much smaller than the one before (${good.dump_mb} MB, was ${before.dump_mb} MB).`);
    }
  }
  if (!reasons.length) reasons.push(`The newest copy is ${hours} hours old and has ${good.tables || '?'} tables.`);
  return { level, reasons, hours_since_good: hours };
}

// ---------- database server operations ----------

async function query(url, statement, params) {
  const internal = /\.railway\.internal|localhost|127\.0\.0\.1/.test(url);
  const client = new Client({
    connectionString: url,
    ssl: internal ? false : { rejectUnauthorized: false },
    connectionTimeoutMillis: 30000,
  });
  // A connection that drops while idle is reported by the next query, not as a crash.
  client.on('error', () => {});
  try {
    await client.connect();
    return (await client.query(statement, params)).rows || [];
  } finally {
    await client.end().catch(() => {});
  }
}

function runCommand(command, args, env) {
  return new Promise((resolve) => {
    let stderr = '';
    let settled = false;
    const done = (code) => { if (!settled) { settled = true; resolve({ code, stderr }); } };
    try {
      const child = spawn(command, args, { env: { ...process.env, ...env }, stdio: ['ignore', 'ignore', 'pipe'] });
      child.stderr.on('data', (d) => { if (stderr.length < STDERR_MAX) stderr += d; });
      child.on('error', (err) => { stderr += `\nerror: ${err.message}`; done(-1); });
      child.on('close', (code) => done(code === null ? -1 : code));
    } catch (err) {
      stderr += `\nerror: ${err.message}`;
      done(-1);
    }
  });
}

const serverOps = {
  query,
  runCommand,
  async clusterId(url) {
    return (await query(url, 'SELECT system_identifier::text AS id FROM pg_control_system()'))[0].id;
  },
  async listDatabases(admin) {
    const rows = await query(admin, `SELECT datname, pg_database_size(datname)::text AS size,
        shobj_description(oid, 'pg_database') AS comment, datallowconn
        FROM pg_database WHERE NOT datistemplate ORDER BY datname`);
    const out = {};
    for (const row of rows) {
      let label = {};
      if (row.comment) {
        try { label = JSON.parse(row.comment); } catch (_) { label = { note: row.comment }; }
        if (!label || typeof label !== 'object') label = { note: row.comment };
      }
      out[row.datname] = { size: Number(row.size) || 0, label, allowConnections: row.datallowconn };
    }
    return out;
  },
  async createDatabase(admin, name) { await query(admin, `CREATE DATABASE ${ident(name)} TEMPLATE template0`); },
  async cloneDatabase(admin, from, to) {
    // A database can only be copied while nobody is connected to it.
    await query(admin, 'SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()', [from]);
    await query(admin, `CREATE DATABASE ${ident(to)} TEMPLATE ${ident(from)}`);
  },
  async dropDatabase(admin, name) { await query(admin, `DROP DATABASE IF EXISTS ${ident(name)} WITH (FORCE)`); },
  async allowConnections(admin, name, allowed) {
    await query(admin, `ALTER DATABASE ${ident(name)} ALLOW_CONNECTIONS ${allowed ? 'true' : 'false'}`);
  },
  /** Closes open sessions, renames, and leaves the database accepting connections. */
  async renameDatabase(admin, from, to) {
    await this.allowConnections(admin, from, false);
    let renamed = false;
    try {
      await query(admin, 'SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()', [from]);
      await query(admin, `ALTER DATABASE ${ident(from)} RENAME TO ${ident(to)}`);
      renamed = true;
    } finally {
      await this.allowConnections(admin, renamed ? to : from, true);
    }
  },
  async labelDatabase(admin, name, label) {
    await query(admin, `COMMENT ON DATABASE ${ident(name)} IS ${literal(JSON.stringify(label))}`);
  },
  async listTables(url) {
    const rows = await query(url, `SELECT n.nspname || '.' || c.relname AS name FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE c.relkind IN ('r', 'p') AND n.nspname NOT LIKE 'pg\\_%' AND n.nspname <> 'information_schema'`);
    return new Set(rows.map((r) => r.name));
  },
  async ensureLog(target) {
    const admin = withDatabase(target, MAINTENANCE_DB);
    if (!(LOG_DB in await this.listDatabases(admin))) await this.createDatabase(admin, LOG_DB);
    await query(withDatabase(target, LOG_DB), 'CREATE TABLE IF NOT EXISTS copy_runs (id text PRIMARY KEY, record jsonb NOT NULL)');
  },
  async saveRun(target, record) {
    await query(withDatabase(target, LOG_DB), `INSERT INTO copy_runs (id, record) VALUES ($1, $2::jsonb)
        ON CONFLICT (id) DO UPDATE SET record = EXCLUDED.record`, [record.id, JSON.stringify(record)]);
  },
  async loadRuns(target, limit) {
    const rows = await query(withDatabase(target, LOG_DB), 'SELECT record FROM copy_runs ORDER BY id DESC LIMIT $1', [limit]);
    return rows.map((r) => r.record).filter((r) => r && typeof r === 'object');
  },
  /** Last report of each machine that keeps second copies. */
  async saveMirror(target, record) {
    const url = withDatabase(target, LOG_DB);
    await query(url, 'CREATE TABLE IF NOT EXISTS mirror_devices (device text PRIMARY KEY, record jsonb NOT NULL)');
    await query(url, `INSERT INTO mirror_devices (device, record) VALUES ($1, $2::jsonb)
        ON CONFLICT (device) DO UPDATE SET record = EXCLUDED.record`, [record.device, JSON.stringify(record)]);
  },
  async loadMirrors(target) {
    const url = withDatabase(target, LOG_DB);
    const found = await query(url, "SELECT to_regclass('public.mirror_devices') IS NOT NULL AS yes");
    if (!found[0] || !found[0].yes) return [];
    return (await query(url, 'SELECT record FROM mirror_devices')).map((r) => r.record).filter((r) => r && typeof r === 'object');
  },
  /** The old ee-backup app's latest runs, to stay out of its way while it still exists. */
  async loadOldRuns(target) {
    const url = withDatabase(target, LOG_DB);
    const found = await query(url, "SELECT to_regclass('public.runs') IS NOT NULL AS yes");
    if (!found[0] || !found[0].yes) return [];
    return (await query(url, 'SELECT record FROM runs ORDER BY id DESC LIMIT 5'))
      .map((r) => r.record).filter((r) => r && typeof r === 'object');
  },
  async readColumns(url) {
    return query(url, `SELECT c.relname AS table_name, a.attname AS name, format_type(a.atttypid, a.atttypmod) AS type,
          NOT a.attnotnull AS nullable,
          COALESCE(bool_or(k.contype = 'p'), false) AS is_key,
          string_agg(DISTINCT k.confrelid::regclass::text, ', ') FILTER (WHERE k.contype = 'f') AS refers_to
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = 'public'
        JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
        LEFT JOIN pg_constraint k ON k.conrelid = c.oid AND k.contype IN ('p', 'f') AND a.attnum = ANY (k.conkey)
        WHERE c.relkind IN ('r', 'p')
        GROUP BY c.relname, a.attname, a.atttypid, a.atttypmod, a.attnotnull, a.attnum
        ORDER BY c.relname, a.attnum`);
  },
};

// ---------- the backup service ----------

function createBackup(options = {}) {
  const env = options.env || process.env;
  const nowMs = options.now || (() => Date.now());
  const logger = options.logger || console;
  const ops = options.ops || serverOps;
  const sleep = options.sleep || ((ms) => new Promise((r) => { const t = setTimeout(r, ms); if (t.unref) t.unref(); }));

  let busy = false;
  let current = null; // record of the last run made by this process
  let toolVersion = null;
  let cache = null;

  const log = (message) => { try { logger.log(`[backup] ${safeMessage(message)}`); } catch (_) { /* never throws */ } };
  const config = () => ({
    source: String(env.BACKUP_SOURCE_URL || '').trim(),
    target: String(env.BACKUP_TARGET_URL || '').trim(),
  });
  const adminOf = (target) => withDatabase(target, MAINTENANCE_DB);

  /** Why the backup server must not be written to, or null. This only protects production. */
  function addressProblem({ source, target }) {
    if (!source) return 'BACKUP_SOURCE_URL (production) is not set on this server, so no copy can be made.';
    if (!target) return 'BACKUP_TARGET_URL (backup server) is not set on this server, so no copy can be made.';
    try {
      if (sameServer(source, target)) return 'The backup server address is the production server. Writing there would destroy production.';
    } catch (_) {
      return 'A database address is not readable.';
    }
    return null;
  }

  async function targetProblem(cfg) {
    const problem = addressProblem(cfg);
    if (problem) return problem;
    try {
      const [a, b] = await Promise.all([ops.clusterId(cfg.source), ops.clusterId(adminOf(cfg.target))]);
      if (a && a === b) return 'The backup server is the same Postgres server as production. Writing there would destroy production.';
    } catch (err) {
      log(`server identity not compared: ${safeMessage(err)}`);
    }
    return null;
  }

  const readRuns = (target) => ops.loadRuns(target, HISTORY_LIMIT);
  const readCopies = async (target) => copiesFrom(await ops.listDatabases(adminOf(target)));
  const mirror = createMirror({
    env, ops, log, config, readCopies, commandTarget, mytText, now: nowMs, dir: options.mirrorDir, copyName: COPY_NAME,
    copyUrl: withDatabase, isBusy: () => busy, takenText: (name) => mytText(runStartMs({ id: name.slice('backup_'.length) })),
  });
  const alive = (r) => Boolean(r) && r.status === RUNNING && nowMs() - runStartMs(r) < RUN_STALE_MS;

  /** A run in progress in another process: this app's own table, or the old ee-backup app's. */
  async function otherActiveRun(target) {
    const lists = await Promise.allSettled([readRuns(target), ops.loadOldRuns(target)]);
    for (const l of lists) {
      if (l.status !== 'fulfilled') {
        log(`other runs not checked: ${safeMessage(l.reason)}`);
        continue;
      }
      const found = l.value.find((r) => alive(r) && !(current && r.id === current.id && r.host === HOST));
      if (found) return found;
    }
    return null;
  }

  /** Keeps MAX_COPIES copies. Only databases named by this app (backup_date_time) are ever removed. */
  async function prune(target) {
    const removed = [];
    const copies = await readCopies(target);
    // The newest copy always stays, then the newest good ones, then the rest.
    const older = copies.slice(1);
    const order = [...copies.slice(0, 1), ...older.filter((c) => c.good), ...older.filter((c) => !c.good)];
    for (const c of order.slice(MAX_COPIES)) {
      try {
        await ops.dropDatabase(adminOf(target), c.name);
        removed.push(c.name);
      } catch (err) {
        log(`old copy ${c.name} not removed: ${safeMessage(err)}`);
      }
    }
    return removed;
  }

  /** Runs one job with a saved record. */
  async function job(kind, trigger, work) {
    const startedMs = nowMs();
    const record = {
      id: runId(startedMs), kind, trigger, host: HOST, started: mytText(startedMs), status: RUNNING,
      step: 'checking', message: '', errors: [], error_count: 0,
    };
    current = record;
    cache = null;
    const cfg = config();
    let writable = false;
    const save = async () => {
      if (!writable) return;
      try { await ops.saveRun(cfg.target, record); } catch (err) { log(`run history not saved: ${safeMessage(err)}`); }
    };
    const step = async (name) => { record.step = name; log(`${record.id}: ${name}`); await save(); };
    try {
      const problem = await targetProblem(cfg);
      if (problem) throw new Error(problem);
      writable = true;
      try { await ops.ensureLog(cfg.target); } catch (err) { log(`run history unavailable: ${safeMessage(err)}`); }
      await work(record, cfg, step);
    } catch (err) {
      record.status = FAILED;
      record.message = `Failed while ${record.step}: ${safeMessage(err)}`;
    }
    record.finished = mytText(nowMs());
    record.minutes = Math.round((nowMs() - startedMs) / 6000) / 10;
    if (record.status !== FAILED) record.step = 'done';
    await save();
    cache = null;
    log(`${record.id}: ${record.status} - ${record.message}`);
    return record;
  }

  /** production -> pg_dump -> loading database -> backup_date_time. The playground is not touched. */
  async function makeCopy(record, cfg, step) {
    const admin = adminOf(cfg.target);
    const name = `backup_${record.id}`;
    const dumpPath = path.join(options.tmpDir || os.tmpdir(), `prod_${record.id}.dump`);
    try {
      mirror.clear(); // room for the new dump file
      await step('reading production');
      const from = commandTarget(cfg.source);
      const dumped = await ops.runCommand('pg_dump', ['--format=custom', '--no-owner', '-f', dumpPath, '-d', from.url], from.env);
      if (dumped.code !== 0) throw new Error(`pg_dump failed: ${String(dumped.stderr || '').trim().slice(-250)}`);
      try { record.dump_mb = Math.round(fs.statSync(dumpPath).size / 104857.6) / 10; } catch (_) { record.dump_mb = null; }

      await step('loading the copy');
      await ops.dropDatabase(admin, LOADING_DB);
      await ops.createDatabase(admin, LOADING_DB);
      const loading = withDatabase(cfg.target, LOADING_DB);
      const to = commandTarget(loading);
      const restored = await ops.runCommand('pg_restore', ['--no-owner', '--jobs', '4', '-d', to.url, dumpPath], to.env);
      const result = readRestoreResult(restored.code, restored.stderr);
      record.error_count = result.count;
      record.errors = result.samples;

      await step('checking the copy');
      let tables = null;
      try {
        tables = await ops.listTables(loading);
        record.tables = tables.size;
      } catch (err) {
        record.errors.push(`table count unavailable: ${safeMessage(err)}`);
      }
      if (result.status !== SUCCESS && tables && !tables.size) {
        throw new Error('pg_restore loaded no tables, so there is no copy to keep. The copies made before are still there.');
      }
      try {
        const before = (await readCopies(cfg.target)).find((c) => c.good);
        if (tables && before) {
          const old = await ops.listTables(withDatabase(cfg.target, before.name));
          record.missing_tables = [...old].filter((t) => !tables.has(t)).sort();
          record.missing_count = record.missing_tables.length;
        }
      } catch (err) {
        log(`tables not compared with the copy before: ${safeMessage(err)}`);
      }

      await step('saving the copy');
      try {
        // The label stays with the database when it is renamed.
        await ops.labelDatabase(admin, LOADING_DB, {
          taken: record.started, status: result.status, errors: result.count,
          tables: record.tables, dump_mb: record.dump_mb, missing: record.missing_count || 0,
        });
      } catch (err) {
        log(`copy not labelled: ${safeMessage(err)}`);
      }
      await ops.renameDatabase(admin, LOADING_DB, name);
      record.copy = name;
      record.status = result.status;
      record.message = `Copy saved as ${name}. ${result.count} restore error(s).`;
      if (record.status === SUCCESS || record.status === WITH_ERRORS) await mirror.keep(name, dumpPath);
    } finally {
      try { fs.rmSync(dumpPath, { force: true }); } catch (err) { log(`dump file not removed: ${safeMessage(err)}`); }
    }
    try {
      record.removed = await prune(cfg.target);
    } catch (err) {
      log(`old copies not checked: ${safeMessage(err)}`);
    }
  }

  /** Puts the playground back if a refresh stopped half way through its swap. */
  async function repairPlayground(target) {
    const admin = adminOf(target);
    const live = databaseName(target);
    const databases = await ops.listDatabases(admin);
    if (databases[live]) {
      if (databases[live].allowConnections === false) await ops.allowConnections(admin, live, true);
      return;
    }
    for (const candidate of [PREVIOUS_DB, ORIGINAL_DB]) {
      if (databases[candidate]) {
        log(`${live} is missing; renaming ${candidate} back to ${live}`);
        await ops.renameDatabase(admin, candidate, live);
        return;
      }
    }
  }

  /** Playground := a copy, made inside the server. The outgoing playground becomes railway_previous. */
  async function refreshPlayground(name, record, cfg, step) {
    const admin = adminOf(cfg.target);
    const live = databaseName(cfg.target);
    const chosen = (await readCopies(cfg.target)).find((c) => c.name === name);
    if (!chosen) throw new Error(`there is no copy named ${String(name).slice(0, 60)}`);
    await step('copying into the playground');
    await ops.dropDatabase(admin, LOADING_DB);
    await ops.cloneDatabase(admin, name, LOADING_DB);
    try {
      await ops.labelDatabase(admin, LOADING_DB, { taken: chosen.taken, status: chosen.status, errors: chosen.errors });
    } catch (err) {
      log(`playground not labelled: ${safeMessage(err)}`);
    }
    await step('replacing the playground');
    if ((await ops.listDatabases(admin))[live]) {
      await ops.dropDatabase(admin, PREVIOUS_DB);
      await ops.renameDatabase(admin, live, PREVIOUS_DB);
    }
    try {
      await ops.renameDatabase(admin, LOADING_DB, live);
    } catch (err) {
      await repairPlayground(cfg.target).catch((e) => log(`playground not put back: ${safeMessage(e)}`));
      throw err;
    }
    record.status = SUCCESS;
    record.message = `Playground replaced with ${name}. The playground before is kept as ${PREVIOUS_DB}.`;
  }

  /**
   * Starts a job. action: 'copy', or 'refresh' with the name of a copy. Never
   * throws. Returns { started, message, done }; `done` is a promise of the record.
   */
  async function run(trigger = 'manual', action = 'copy', name = '') {
    if (busy) return { started: false, message: 'A backup job is already running.', done: Promise.resolve(current) };
    busy = true;
    try {
      const cfg = config();
      const other = addressProblem(cfg) ? null : await otherActiveRun(cfg.target);
      if (other) {
        busy = false;
        return { started: false, message: `A backup job is already running (started ${other.started || other.id}).`, done: Promise.resolve(other) };
      }
      const refresh = action === 'refresh';
      const work = refresh ? (r, c, s) => refreshPlayground(name, r, c, s) : makeCopy;
      const done = job(refresh ? 'refresh' : 'copy', trigger, work)
        .catch((err) => { log(`run ended unexpectedly: ${safeMessage(err)}`); return current; })
        .finally(() => { busy = false; });
      return {
        started: true,
        message: refresh ? 'Started. The playground is replaced when it finishes.' : 'Backup started. It takes about 9 minutes.',
        done,
      };
    } catch (err) {
      busy = false;
      return { started: false, message: `Not started: ${safeMessage(err)}`, done: Promise.resolve(null) };
    }
  }

  /** Marks runs cut off by a restart as failed, so they do not look alive forever. */
  async function markInterrupted() {
    const cfg = config();
    if (addressProblem(cfg)) return;
    try {
      await ops.ensureLog(cfg.target);
      for (const r of await readRuns(cfg.target)) {
        if (r.status !== RUNNING || (current && r.id === current.id)) continue;
        await ops.saveRun(cfg.target, {
          ...r, status: FAILED, message: `Interrupted by a restart during step: ${r.step || 'unknown'}`,
        });
      }
      // Not while the old ee-backup app may be half way through its own swap.
      if (!busy && !(await otherActiveRun(cfg.target))) await repairPlayground(cfg.target);
    } catch (err) {
      log(`start-up check: ${safeMessage(err)}`);
    }
  }

  /**
   * When the next automatic copy is due: 03:05 every day. When there is no good
   * copy from the last 25 hours (a failed or missed run, or a new installation)
   * it is due at once, but at least an hour after the last try.
   */
  async function nextDue() {
    const at = nowMs();
    const daily = nextRunMs(at);
    const cfg = config();
    if (addressProblem(cfg)) return daily;
    try {
      const good = (await readCopies(cfg.target)).find((c) => c.good);
      if (good && at - good.taken_ms <= 25 * 3600000) return daily;
      let tries = [];
      try { tries = await readRuns(cfg.target); } catch (err) { log(`last tries not read: ${safeMessage(err)}`); }
      const last = Math.max(0, ...[current, ...tries].filter((r) => r && r.kind === 'copy').map(runStartMs).filter(Number.isFinite));
      return Math.min(daily, Math.max(at + 60000, last + 3600000));
    } catch (err) {
      log(`copies not checked, keeping to 03:05: ${safeMessage(err)}`);
      return daily;
    }
  }

  /** One automatic copy. Lets a run of the old ee-backup app finish first (30 minutes at most). */
  async function scheduledRun() {
    const cfg = config();
    if (!addressProblem(cfg)) {
      for (let i = 0; i < 30 && !busy && await otherActiveRun(cfg.target); i += 1) await sleep(60000);
    }
    const result = await run('scheduled');
    if (!result.started) log(result.message);
    await result.done;
    return result;
  }

  /** Background loop. Never ends and never throws. */
  async function start() {
    await markInterrupted();
    for (;;) {
      try {
        const due = await nextDue();
        log(`next automatic copy: ${mytText(due)}`);
        while (nowMs() < due) await sleep(Math.min(30000, Math.max(1, due - nowMs())));
        const result = await scheduledRun();
        if (!result.started) await sleep(5 * 60000);
      } catch (err) {
        log(`scheduler error: ${safeMessage(err)}`);
        await sleep(60000);
      }
    }
  }

  async function readToolVersion() {
    if (toolVersion) return toolVersion;
    toolVersion = await new Promise((resolve) => {
      let out = '';
      try {
        const child = spawn('pg_dump', ['--version'], { stdio: ['ignore', 'pipe', 'ignore'] });
        child.stdout.on('data', (d) => { out += d; });
        child.on('error', () => resolve('pg_dump is NOT installed on this server'));
        child.on('close', () => resolve(out.trim() || 'pg_dump version unknown'));
      } catch (_) {
        resolve('pg_dump is NOT installed on this server');
      }
    });
    return toolVersion;
  }

  /** Everything the page shows. Each part fails on its own and says why. */
  async function status() {
    const at = nowMs();
    if (!cache || at - cache.at > STATUS_CACHE_MS) cache = { at, value: readStatus() };
    return cache.value;
  }

  async function readStatus() {
    const at = nowMs();
    const cfg = config();
    const warnings = [];
    const problem = addressProblem(cfg);
    if (problem) warnings.push(problem);
    let runs = [];
    let copies = [];
    let playground = null;
    let copiesError = cfg.target ? null : 'the backup server address is not set';
    if (cfg.target) {
      const [r, d] = await Promise.allSettled([
        (async () => readRuns(cfg.target))(),
        (async () => ops.listDatabases(adminOf(cfg.target)))(),
      ]);
      if (r.status === 'fulfilled') runs = r.value;
      else warnings.push(`Run history not available: ${safeMessage(r.reason)}`);
      if (d.status === 'fulfilled') {
        copies = copiesFrom(d.value);
        const live = d.value[databaseName(cfg.target)];
        if (live) playground = { taken: (live.label || {}).taken || null };
      } else copiesError = safeMessage(d.reason);
    }
    // A run that could not be written to the history is still shown.
    if (current && !runs.some((r) => r.id === current.id)) runs = [{ ...current }, ...runs];
    const active = busy ? current : runs.find(alive);
    return {
      health: assessHealth(copies, runs, at, copiesError),
      running: Boolean(active),
      step: active ? active.step || 'starting' : null,
      next_run: mytText(await nextDue()),
      max_copies: MAX_COPIES,
      source: describe(cfg.source),
      server: cfg.target ? describe(cfg.target).split(' / ')[0] : 'not set',
      tool: await readToolVersion(),
      warnings,
      copies,
      playground,
      mirror: await mirror.status(copies),
      runs,
    };
  }

  /** Tables and columns of production (names only, no data), with ee-backup's written descriptions. */
  async function schema() {
    const cfg = config();
    if (!cfg.source) return { tables: [], error: 'BACKUP_SOURCE_URL (production) is not set on this server.' };
    let written = {};
    try {
      written = JSON.parse(fs.readFileSync(path.join(__dirname, 'schema-descriptions.json'), 'utf8')) || {};
    } catch (err) {
      log(`table descriptions not read: ${safeMessage(err)}`);
    }
    const tables = new Map();
    for (const row of await ops.readColumns(cfg.source)) {
      const about = written[row.table_name] || {};
      if (!tables.has(row.table_name)) tables.set(row.table_name, { name: row.table_name, description: about.description || '', columns: [] });
      tables.get(row.table_name).columns.push({
        name: row.name, type: row.type, nullable: row.nullable, is_key: row.is_key,
        refers_to: row.refers_to || '', description: (about.columns || {})[row.name] || '',
      });
    }
    return { tables: [...tables.values()] };
  }

  return { start, run, scheduledRun, nextDue, markInterrupted, status, schema, mirror };
}

module.exports = {
  createBackup, serverOps, assessHealth, copiesFrom, readRestoreResult, nextRunMs, runStartMs, runId, mytText, commandTarget,
  MAX_COPIES, LOADING_DB, HOST,
};

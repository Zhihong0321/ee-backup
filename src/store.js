'use strict';

/**
 * src/store.js
 * Everything the hub keeps: traffic counts per app / hour / IP, the brake level
 * of each app, the brake history, and when each agent last reported.
 *
 * Rules this file follows:
 * - Nothing here throws to a caller that serves a request. A failed write is
 *   kept in memory and retried; what cannot be kept is counted and labelled.
 * - The brake level of each app lives in memory (answers are instant) and in the
 *   database (survives a restart). Until the database has been read once, the
 *   hub answers "unknown" and every agent keeps the level it already has.
 * - Data from an agent is never trusted: every field is cleaned and capped.
 */

const {
  COUNTERS, RULES, DEFAULT_APPS, suspicionReasons, safeMessage, cleanAppId,
} = require('./rules');

const RETENTION_DAYS = 30;
const MAX_ROWS_PER_SYNC = 5000;
const RETRY_BUFFER_MAX = 20000;
const LIVE_WINDOW_MS = 5 * 60 * 1000;
const LIVE_MAX_ROWS = 20000;
const AGENT_SILENT_MS = 60 * 1000;
const REFRESH_INTERVAL_MS = 10 * 1000;
const WARN_INTERVAL_MS = 60 * 1000;
const COUNTER_MAX = 100000000;

const CREATE_SQL = [
  `CREATE TABLE IF NOT EXISTS sec_access_log (
    app text NOT NULL,
    hour timestamptz NOT NULL,
    ip text NOT NULL,
    ${COUNTERS.map((c) => `${c} integer NOT NULL DEFAULT 0`).join(',\n    ')},
    last_path text NOT NULL DEFAULT '',
    last_probe_path text NOT NULL DEFAULT '',
    last_user_agent text NOT NULL DEFAULT '',
    last_user_id text NOT NULL DEFAULT '',
    last_seen timestamptz NOT NULL,
    PRIMARY KEY (app, hour, ip)
  )`,
  'CREATE INDEX IF NOT EXISTS sec_access_log_hour_idx ON sec_access_log (hour)',
  `CREATE TABLE IF NOT EXISTS sec_brake_state (
    app text PRIMARY KEY,
    level integer NOT NULL DEFAULT 0,
    frozen_at timestamptz,
    changed_at timestamptz,
    changed_by text,
    note text
  )`,
  `CREATE TABLE IF NOT EXISTS sec_event (
    id bigserial PRIMARY KEY,
    at timestamptz NOT NULL DEFAULT now(),
    app text NOT NULL,
    kind text NOT NULL,
    level integer,
    previous_level integer,
    actor text,
    actor_ip text,
    note text
  )`,
  `CREATE TABLE IF NOT EXISTS sec_agent (
    app text PRIMARY KEY,
    last_sync_at timestamptz,
    applied_level integer,
    agent_started_at timestamptz,
    agent_version text,
    blocked_since_change bigint NOT NULL DEFAULT 0,
    refused_logins_since_change bigint NOT NULL DEFAULT 0
  )`,
];

const INSERT_NAMES = ['app', 'hour', 'ip', ...COUNTERS, 'last_path', 'last_probe_path', 'last_user_agent', 'last_user_id', 'last_seen'];
const INSERT_TYPES = ['text', 'timestamptz', 'text', ...COUNTERS.map(() => 'integer'), 'text', 'text', 'text', 'text', 'timestamptz'];
const KEEP = (c) => `${c} = CASE WHEN EXCLUDED.${c} <> '' THEN EXCLUDED.${c} ELSE sec_access_log.${c} END`;
const INSERT_SQL = `INSERT INTO sec_access_log (${INSERT_NAMES.join(', ')})
SELECT * FROM unnest(${INSERT_TYPES.map((t, i) => `$${i + 1}::${t}[]`).join(', ')})
ON CONFLICT (app, hour, ip) DO UPDATE SET
${COUNTERS.map((c) => `  ${c} = sec_access_log.${c} + EXCLUDED.${c}`).join(',\n')},
  ${KEEP('last_path')},
  ${KEEP('last_probe_path')},
  ${KEEP('last_user_agent')},
  ${KEEP('last_user_id')},
  last_seen = GREATEST(sec_access_log.last_seen, EXCLUDED.last_seen)`;

const SUMS = COUNTERS.map((c) => `SUM(${c})::bigint AS ${c}`).join(', ');
const PER_IP = `ip, STRING_AGG(DISTINCT app, ', ') AS apps, ${SUMS},
  MAX(hits) AS peak_hour_hits,
  MAX(last_seen) AS last_seen,
  (ARRAY_AGG(last_path ORDER BY last_seen DESC))[1] AS last_path,
  (ARRAY_AGG(last_user_agent ORDER BY last_seen DESC))[1] AS last_user_agent,
  (ARRAY_AGG(last_probe_path ORDER BY (last_probe_path <> '') DESC, last_seen DESC))[1] AS last_probe_path,
  (ARRAY_AGG(last_user_id ORDER BY (last_user_id <> '') DESC, last_seen DESC))[1] AS last_user_id`;
// $1 = hours, $2 = app id or NULL for every app.
const WHERE = "hour > now() - ($1::int * interval '1 hour') AND ($2::text IS NULL OR app = $2::text)";

const NUMERIC = [...COUNTERS, 'peak_hour_hits', 'callers'];

function text(value, max) {
  if (value === undefined || value === null) return '';
  return String(value).slice(0, max);
}

function count(value) {
  const n = Math.floor(Number(value));
  if (!Number.isFinite(n) || n < 0) return 0;
  return Math.min(n, COUNTER_MAX);
}

function numberRow(row) {
  const out = { ...(row || {}) };
  for (const name of NUMERIC) {
    if (out[name] !== undefined) out[name] = Number(out[name]) || 0;
  }
  return out;
}

/** One reported row, cleaned. Returns null when it has no usable hour or IP. */
function cleanRow(app, raw, nowMs) {
  if (!raw || typeof raw !== 'object') return null;
  const hourMs = Date.parse(raw.hour);
  if (!Number.isFinite(hourMs)) return null;
  // An agent clock far in the future is recorded at the hub's current hour.
  const safeHourMs = hourMs > nowMs + 3600000 ? nowMs : hourMs;
  const ip = text(raw.ip, 100).trim();
  if (!ip) return null;
  const seenMs = Date.parse(raw.last_seen);
  const row = {
    app,
    hour: new Date(Math.floor(safeHourMs / 3600000) * 3600000).toISOString(),
    ip,
    last_path: text(raw.last_path, 160),
    last_probe_path: text(raw.last_probe_path, 160),
    last_user_agent: text(raw.last_user_agent, 200),
    last_user_id: text(raw.last_user_id, 100),
    last_seen: new Date(Number.isFinite(seenMs) ? Math.min(seenMs, nowMs + 3600000) : nowMs).toISOString(),
  };
  for (const c of COUNTERS) row[c] = count(raw[c]);
  return row;
}

function createStore(options = {}) {
  const pool = options.pool;
  const nowMs = options.now || (() => Date.now());
  const logger = options.logger || console;

  const brakes = new Map(); // app -> { level, frozenAt, changedAt, changedBy, note, saved }
  const agents = new Map(); // app -> last report from the agent
  const live = []; // { at, row } for the last few minutes
  let retryBuffer = [];
  const state = {
    tablesReady: false,
    brakesLoaded: false,
    lastWriteAt: null,
    lastWriteOk: null,
    lastError: null,
    lastErrorAt: null,
    lastWarnAt: null,
    lastCleanupDay: null,
    rowsLost: 0,
    rowsRejected: 0,
  };

  function recordError(step, err) {
    try {
      state.lastError = `${step}: ${safeMessage(err)}`;
      state.lastErrorAt = nowMs();
      const t = nowMs();
      if (state.lastWarnAt === null || t - state.lastWarnAt >= WARN_INTERVAL_MS) {
        state.lastWarnAt = t;
        logger.warn(`[ee-security] ${state.lastError}`);
      }
    } catch (_) {
      // Logging must never throw.
    }
  }

  async function ensureTables() {
    if (state.tablesReady) return;
    for (const sql of CREATE_SQL) await pool.query(sql);
    state.tablesReady = true;
  }

  // ---------- brake ----------

  function brakeOf(app) {
    let brake = brakes.get(app);
    if (!brake) {
      brake = { level: 0, frozenAt: null, changedAt: null, changedBy: null, note: null, saved: true };
      brakes.set(app, brake);
    }
    return brake;
  }

  function brakeView(app) {
    const b = brakeOf(app);
    const iso = (t) => (t ? new Date(t).toISOString() : null);
    return {
      level: b.level,
      frozen_at: iso(b.frozenAt),
      changed_at: iso(b.changedAt),
      changed_by: b.changedBy,
      note: b.note,
      saved: b.saved,
    };
  }

  async function saveBrake(app) {
    const b = brakeOf(app);
    await ensureTables();
    await pool.query(
      `INSERT INTO sec_brake_state (app, level, frozen_at, changed_at, changed_by, note)
       VALUES ($1, $2, $3, $4, $5, $6)
       ON CONFLICT (app) DO UPDATE SET level = EXCLUDED.level, frozen_at = EXCLUDED.frozen_at,
         changed_at = EXCLUDED.changed_at, changed_by = EXCLUDED.changed_by, note = EXCLUDED.note`,
      [
        app, b.level,
        b.frozenAt ? new Date(b.frozenAt).toISOString() : null,
        b.changedAt ? new Date(b.changedAt).toISOString() : null,
        b.changedBy, b.note,
      ]
    );
    b.saved = true;
  }

  /** Reads every app's brake level from the database. Never throws. */
  async function refreshBrakes() {
    try {
      await ensureTables();
      // A change made here that is not saved yet wins: save it again first.
      for (const [app, b] of brakes) {
        if (!b.saved) await saveBrake(app);
      }
      const result = await pool.query('SELECT app, level, frozen_at, changed_at, changed_by, note FROM sec_brake_state');
      for (const row of result.rows) {
        const app = cleanAppId(row.app);
        const b = brakeOf(app);
        const level = Number(row.level);
        b.level = Number.isInteger(level) && level >= 0 && level <= 3 ? level : 0;
        b.frozenAt = row.frozen_at ? new Date(row.frozen_at).getTime() : null;
        b.changedAt = row.changed_at ? new Date(row.changed_at).getTime() : null;
        b.changedBy = row.changed_by || null;
        b.note = row.note || null;
        b.saved = true;
      }
      state.brakesLoaded = true;
      return true;
    } catch (err) {
      recordError('read brake levels', err);
      return false;
    }
  }

  /** Changes one app's brake. Memory first, then the database. Never throws. */
  async function setBrake(appRaw, level, actor = {}) {
    const isNumberLike = typeof level === 'number' || (typeof level === 'string' && /^[0-3]$/.test(level.trim()));
    const next = isNumberLike ? Number(level) : NaN;
    if (!Number.isInteger(next) || next < 0 || next > 3) {
      return { ok: false, error: 'level must be 0, 1, 2 or 3' };
    }
    const app = cleanAppId(appRaw);
    const at = nowMs();
    const b = brakeOf(app);
    const previous = b.level;
    if (next === 0) b.frozenAt = null;
    else if (previous === 0 || !b.frozenAt) b.frozenAt = at;
    b.level = next;
    b.changedAt = at;
    b.changedBy = text(actor.label || 'admin', 200);
    b.note = actor.note ? text(actor.note, 500) : null;
    b.saved = false;
    // The hub now has an answer for this app even if the database was never read.
    state.brakesLoaded = true;

    let saveError = null;
    try {
      await saveBrake(app);
      try {
        await pool.query(
          `INSERT INTO sec_event (at, app, kind, level, previous_level, actor, actor_ip, note)
           VALUES ($1, $2, 'brake_change', $3, $4, $5, $6, $7)`,
          [new Date(at).toISOString(), app, next, previous, b.changedBy, text(actor.ip, 100) || null, b.note]
        );
      } catch (err) {
        recordError('write brake history', err);
      }
    } catch (err) {
      saveError = safeMessage(err);
      recordError('save brake level (kept in memory, will retry)', err);
    }
    try {
      logger.warn(`[ee-security] brake ${app}: level ${previous} -> ${next} by ${b.changedBy}`);
    } catch (_) {
      // Logging must never throw.
    }
    return { ok: true, app, saved: b.saved, save_error: saveError, brake: brakeView(app) };
  }

  // ---------- agent sync ----------

  async function writeRows(rows) {
    if (!rows.length) return;
    await ensureTables();
    // Merge duplicates of (app, hour, ip): one statement cannot update a row twice.
    const merged = new Map();
    for (const row of rows) {
      const key = `${row.app}|${row.hour}|${row.ip}`;
      const have = merged.get(key);
      if (!have) {
        merged.set(key, { ...row });
        continue;
      }
      for (const c of COUNTERS) have[c] = Math.min(COUNTER_MAX, have[c] + row[c]);
      for (const f of ['last_path', 'last_probe_path', 'last_user_agent', 'last_user_id']) {
        if (row[f]) have[f] = row[f];
      }
      if (row.last_seen > have.last_seen) have.last_seen = row.last_seen;
    }
    const columns = INSERT_NAMES.map(() => []);
    for (const row of merged.values()) {
      INSERT_NAMES.forEach((name, i) => columns[i].push(row[name]));
    }
    await pool.query(INSERT_SQL, columns);
  }

  async function flushRetry() {
    if (!retryBuffer.length) return true;
    const batch = retryBuffer;
    retryBuffer = [];
    try {
      await writeRows(batch);
      state.lastWriteAt = nowMs();
      state.lastWriteOk = true;
      return true;
    } catch (err) {
      keepForRetry(batch);
      state.lastWriteOk = false;
      recordError('write traffic counts (kept for retry)', err);
      return false;
    }
  }

  function keepForRetry(rows) {
    const room = RETRY_BUFFER_MAX - retryBuffer.length;
    if (rows.length > room) state.rowsLost += rows.length - Math.max(0, room);
    retryBuffer = retryBuffer.concat(rows.slice(0, Math.max(0, room)));
  }

  /**
   * One report from an agent. Returns the brake the agent must apply, or null
   * when the hub does not know yet (the agent then keeps its current level).
   * Never throws.
   */
  async function sync(payload = {}) {
    const at = nowMs();
    const app = cleanAppId(payload && payload.app);
    try {
      const reported = Array.isArray(payload.rows) ? payload.rows : [];
      const taken = reported.slice(0, MAX_ROWS_PER_SYNC);
      if (reported.length > taken.length) state.rowsRejected += reported.length - taken.length;
      const rows = [];
      for (const raw of taken) {
        const row = cleanRow(app, raw, at);
        if (row) rows.push(row);
        else state.rowsRejected += 1;
      }

      for (const row of rows) live.push({ at, row });
      while (live.length && (at - live[0].at > LIVE_WINDOW_MS || live.length > LIVE_MAX_ROWS)) live.shift();

      const stats = (payload && payload.stats) || {};
      const startedMs = Date.parse(payload.started_at);
      const appliedLevel = Number(payload.applied_level);
      agents.set(app, {
        app,
        last_sync_at: at,
        applied_level: Number.isInteger(appliedLevel) && appliedLevel >= 0 && appliedLevel <= 3 ? appliedLevel : null,
        agent_started_at: Number.isFinite(startedMs) ? startedMs : null,
        agent_version: text(payload.version, 40),
        blocked_since_change: count(stats.blocked),
        refused_logins_since_change: count(stats.refused_logins),
        dirty: true,
      });

      if (rows.length) {
        try {
          await writeRows(rows);
          state.lastWriteAt = nowMs();
          state.lastWriteOk = true;
          state.lastError = null;
        } catch (err) {
          keepForRetry(rows);
          state.lastWriteOk = false;
          recordError('write traffic counts (kept for retry)', err);
        }
      }
      return {
        ok: true,
        app,
        received: rows.length,
        brake: state.brakesLoaded ? brakeView(app) : null,
      };
    } catch (err) {
      recordError('agent report', err);
      return { ok: true, app, received: 0, brake: state.brakesLoaded ? brakeView(app) : null };
    }
  }

  async function saveAgents() {
    for (const agent of agents.values()) {
      if (!agent.dirty) continue;
      try {
        await ensureTables();
        await pool.query(
          `INSERT INTO sec_agent (app, last_sync_at, applied_level, agent_started_at, agent_version,
                                  blocked_since_change, refused_logins_since_change)
           VALUES ($1, $2, $3, $4, $5, $6, $7)
           ON CONFLICT (app) DO UPDATE SET last_sync_at = EXCLUDED.last_sync_at,
             applied_level = EXCLUDED.applied_level, agent_started_at = EXCLUDED.agent_started_at,
             agent_version = EXCLUDED.agent_version,
             blocked_since_change = EXCLUDED.blocked_since_change,
             refused_logins_since_change = EXCLUDED.refused_logins_since_change`,
          [
            agent.app, new Date(agent.last_sync_at).toISOString(), agent.applied_level,
            agent.agent_started_at ? new Date(agent.agent_started_at).toISOString() : null,
            agent.agent_version, agent.blocked_since_change, agent.refused_logins_since_change,
          ]
        );
        agent.dirty = false;
      } catch (err) {
        recordError('save agent contact time', err);
        return;
      }
    }
  }

  async function loadAgents() {
    try {
      await ensureTables();
      const result = await pool.query('SELECT * FROM sec_agent');
      for (const row of result.rows) {
        const app = cleanAppId(row.app);
        if (agents.has(app)) continue;
        agents.set(app, {
          app,
          last_sync_at: row.last_sync_at ? new Date(row.last_sync_at).getTime() : null,
          applied_level: row.applied_level === null || row.applied_level === undefined ? null : Number(row.applied_level),
          agent_started_at: row.agent_started_at ? new Date(row.agent_started_at).getTime() : null,
          agent_version: row.agent_version || '',
          blocked_since_change: Number(row.blocked_since_change) || 0,
          refused_logins_since_change: Number(row.refused_logins_since_change) || 0,
          dirty: false,
        });
      }
    } catch (err) {
      recordError('read agent contact times', err);
    }
  }

  async function cleanupOncePerDay() {
    const today = new Date(nowMs()).toISOString().slice(0, 10);
    if (state.lastCleanupDay === today) return;
    state.lastCleanupDay = today;
    try {
      await ensureTables();
      await pool.query("DELETE FROM sec_access_log WHERE hour < now() - ($1::int * interval '1 day')", [RETENTION_DAYS]);
    } catch (err) {
      recordError('delete old traffic counts', err);
    }
  }

  /** Background upkeep, every 10 seconds. Never throws. */
  async function tick() {
    try {
      await refreshBrakes();
      await flushRetry();
      await saveAgents();
      await cleanupOncePerDay();
    } catch (err) {
      recordError('background upkeep', err);
    }
  }

  async function start() {
    await refreshBrakes();
    await loadAgents();
    const timer = setInterval(() => { tick().catch(() => {}); }, REFRESH_INTERVAL_MS);
    if (timer && typeof timer.unref === 'function') timer.unref();
    return timer;
  }

  // ---------- reads for the page ----------

  /** Every app: brake level, agent contact, and whether the agent has applied it. */
  function listApps() {
    const at = nowMs();
    const names = new Map(DEFAULT_APPS.map((a) => [a.app, a.name]));
    const ids = new Set([...names.keys(), ...brakes.keys(), ...agents.keys()]);
    return [...ids].map((app) => {
      const agent = agents.get(app) || null;
      const brake = brakeView(app);
      const lastSync = agent ? agent.last_sync_at : null;
      const silentMs = lastSync ? at - lastSync : null;
      return {
        app,
        name: names.get(app) || app,
        brake,
        agent: {
          ever_reported: Boolean(lastSync),
          last_sync_at: lastSync ? new Date(lastSync).toISOString() : null,
          seconds_since_report: silentMs === null ? null : Math.round(silentMs / 1000),
          connected: silentMs !== null && silentMs <= AGENT_SILENT_MS,
          applied_level: agent ? agent.applied_level : null,
          level_applied: Boolean(agent) && agent.applied_level === brake.level && silentMs !== null && silentMs <= AGENT_SILENT_MS,
          started_at: agent && agent.agent_started_at ? new Date(agent.agent_started_at).toISOString() : null,
          version: agent ? agent.agent_version : '',
          blocked_since_change: agent ? agent.blocked_since_change : 0,
          refused_logins_since_change: agent ? agent.refused_logins_since_change : 0,
        },
      };
    }).sort((a, b) => a.name.localeCompare(b.name));
  }

  /** Callers reported in the last five minutes, busiest first. */
  function getLive(appFilter, limit = 15) {
    const at = nowMs();
    const byIp = new Map();
    for (const item of live) {
      if (at - item.at > LIVE_WINDOW_MS) continue;
      const row = item.row;
      if (appFilter && row.app !== appFilter) continue;
      const have = byIp.get(row.ip) || { ip: row.ip, apps: new Set(), last_seen: row.last_seen };
      have.apps.add(row.app);
      for (const c of COUNTERS) have[c] = (have[c] || 0) + row[c];
      for (const f of ['last_path', 'last_probe_path', 'last_user_agent', 'last_user_id']) {
        if (row[f]) have[f] = row[f];
        else if (have[f] === undefined) have[f] = '';
      }
      if (row.last_seen > have.last_seen) have.last_seen = row.last_seen;
      byIp.set(row.ip, have);
    }
    const rows = [...byIp.values()].sort((a, b) => b.hits - a.hits);
    return {
      window_minutes: LIVE_WINDOW_MS / 60000,
      callers: rows.length,
      requests: rows.reduce((sum, r) => sum + r.hits, 0),
      items: rows.slice(0, limit).map((r) => ({ ...r, apps: [...r.apps].join(', '), reasons: suspicionReasons(r) })),
    };
  }

  async function totals(hours, app) {
    await ensureTables();
    const result = await pool.query(
      `SELECT ${SUMS}, COUNT(DISTINCT ip)::bigint AS callers FROM sec_access_log WHERE ${WHERE}`,
      [hours, app]
    );
    return numberRow(result.rows[0]);
  }

  async function timeline(hours, app) {
    await ensureTables();
    const unit = hours <= 48 ? 'hour' : 'day';
    const result = await pool.query(
      `SELECT date_trunc('${unit}', hour) AS bucket, ${SUMS}, COUNT(DISTINCT ip)::bigint AS callers
         FROM sec_access_log WHERE ${WHERE}
        GROUP BY 1 ORDER BY 1 DESC LIMIT 60`,
      [hours, app]
    );
    return { unit, items: result.rows.map(numberRow) };
  }

  async function suspicious(hours, app) {
    await ensureTables();
    const result = await pool.query(
      `SELECT ${PER_IP} FROM sec_access_log WHERE ${WHERE}
        GROUP BY ip
       HAVING SUM(probe_hits) > 0 OR SUM(sensitive_hits) > 0 OR SUM(rate_limited) > 0
           OR SUM(auth_fail) >= $3 OR SUM(not_found) >= $4 OR SUM(login_hits) >= $5 OR MAX(hits) >= $6
        ORDER BY (SUM(probe_hits) + SUM(sensitive_hits) + SUM(rate_limited)) DESC, SUM(hits) DESC
        LIMIT 100`,
      [hours, app, RULES.auth_fail, RULES.not_found, RULES.login_hits, RULES.peak_hour_hits]
    );
    return { items: result.rows.map((raw) => { const r = numberRow(raw); return { ...r, reasons: suspicionReasons(r) }; }) };
  }

  async function top(hours, app) {
    await ensureTables();
    const result = await pool.query(
      `SELECT ${PER_IP} FROM sec_access_log WHERE ${WHERE}
        GROUP BY ip ORDER BY SUM(hits) DESC LIMIT 50`,
      [hours, app]
    );
    return { items: result.rows.map((raw) => { const r = numberRow(raw); return { ...r, reasons: suspicionReasons(r) }; }) };
  }

  async function history(app, limit = 50) {
    await ensureTables();
    const result = await pool.query(
      `SELECT at, app, kind, level, previous_level, actor, actor_ip, note
         FROM sec_event WHERE ($1::text IS NULL OR app = $1::text)
        ORDER BY at DESC LIMIT $2`,
      [app, limit]
    );
    return { items: result.rows };
  }

  function getStatus() {
    const iso = (t) => (t ? new Date(t).toISOString() : null);
    return {
      database_ready: state.tablesReady,
      brake_levels_loaded: state.brakesLoaded,
      last_write_at: iso(state.lastWriteAt),
      last_write_ok: state.lastWriteOk,
      waiting_for_retry: retryBuffer.length,
      rows_lost: state.rowsLost,
      rows_rejected: state.rowsRejected,
      last_error: state.lastError,
      last_error_at: iso(state.lastErrorAt),
      retention_days: RETENTION_DAYS,
    };
  }

  return {
    start, tick, sync, setBrake, refreshBrakes, brakeView, listApps, getLive,
    totals, timeline, suspicious, top, history, getStatus, ensureTables,
  };
}

module.exports = { createStore, cleanRow, MAX_ROWS_PER_SYNC, AGENT_SILENT_MS };

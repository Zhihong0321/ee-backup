'use strict';

/**
 * src/mirror.js
 * Second copies kept on a machine outside Railway (the Mac mini).
 *
 * The machine asks the hub, never the other way round, so it needs no open port
 * and no database password. Its program is mac-mirror/mirror.js:
 *   1. it reads the list of recovery copies,
 *   2. it downloads the good ones it does not hold yet, as pg_dump files,
 *   3. it reports which copies it is holding.
 *
 * One dump file is kept ready on the hub's disk: the one the last backup made.
 * When it is gone (a redeploy) or an older copy is wanted, the file is made
 * again from the recovery copy on the playground server, never from production.
 *
 * Setting: BACKUP_MIRROR_KEY (32 characters or more). It opens the full backups,
 * so it is separate from SECURITY_AGENT_KEY, which every ERP has.
 */

const crypto = require('crypto');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { safeMessage } = require('./rules');

const MIN_KEY_LENGTH = 32;
const SILENT_MS = 3600000; // the Mac reports every 5 minutes
const LATE_MS = 2 * 3600000; // time allowed for a new copy to reach the Mac
const MAX_HOLDING = 50;

const mirrorKey = (env) => {
  const key = String(env.BACKUP_MIRROR_KEY || '').trim();
  return key.length >= MIN_KEY_LENGTH ? key : '';
};

async function fileSha256(file) {
  const hash = crypto.createHash('sha256');
  for await (const chunk of fs.createReadStream(file)) hash.update(chunk);
  return hash.digest('hex');
}

/** Only known fields, with limits. Null when the report has no usable device name. */
function cleanReport(body, copyName) {
  const b = body && typeof body === 'object' ? body : {};
  const device = String(b.device || '').replace(/[^\w .-]/g, '').trim().slice(0, 60);
  if (!device) return null;
  const text = (v, n) => (v ? safeMessage(String(v)).slice(0, n) : null);
  const number = (v) => (Number.isFinite(Number(v)) && Number(v) >= 0 ? Number(v) : 0);
  const holding = (Array.isArray(b.holding) ? b.holding : [])
    .filter((h) => h && copyName.test(String(h.name)))
    .slice(0, MAX_HOLDING)
    .map((h) => ({
      name: String(h.name), bytes: number(h.bytes), sha256: /^[0-9a-f]{64}$/.test(h.sha256) ? h.sha256 : null,
      ok: h.ok === true, checked_ms: number(h.checked_ms),
    }))
    .sort((x, y) => (x.name < y.name ? 1 : -1));
  return { device, holding, keep_days: number(b.keep_days), free_gb: number(b.free_gb), doing: text(b.doing, 100), error: text(b.error, 300) };
}

/** { level, reason } for one machine. `copies` are the hub's, newest first. */
function assessDevice(record, copies, nowMs) {
  const quiet = nowMs - record.seen_ms;
  if (quiet > SILENT_MS) return { level: 'danger', reason: `No report for ${Math.round(quiet / 360000) / 10} hours. The list is what it held then.` };
  const damaged = record.holding.filter((h) => !h.ok);
  if (damaged.length) return { level: 'danger', reason: `Damaged: ${damaged.map((h) => h.name).join(', ')}` };
  const newest = copies.find((c) => c.good);
  if (newest && !record.holding.some((h) => h.name === newest.name)) {
    const late = nowMs - newest.taken_ms > LATE_MS;
    return { level: late ? 'danger' : 'warning', reason: `Does not have the newest copy yet (${newest.name}).${record.error ? ` ${record.error}` : ''}` };
  }
  if (!record.holding.length) return { level: 'danger', reason: 'Holds no copies.' };
  if (record.error) return { level: 'warning', reason: record.error };
  return newest
    ? { level: 'ok', reason: 'Has the newest copy.' }
    : { level: 'warning', reason: 'The hub has no good copy to compare with.' };
}

/** `h` holds what the backup service lends: ops, config, readCopies, copyUrl, commandTarget, isBusy, copyName. */
function createMirror(h) {
  const { env, ops, now, log } = h;
  const dir = h.dir || path.join(os.tmpdir(), 'ee_mirror');
  const devices = new Map(); // device -> last report, so reports show even when the log database is down
  let ready = null; // { name, file, bytes, sha256 }
  let preparing = null; // name of the copy whose file is being made
  let problem = null; // { name, message } of the last file that could not be made

  const enabled = () => Boolean(mirrorKey(env));

  /** Frees the disk space. A download that already started still finishes. */
  function clear() {
    if (ready) {
      try { fs.rmSync(ready.file, { force: true }); } catch (err) { log(`dump file not removed: ${safeMessage(err)}`); }
    }
    ready = null;
  }

  /** Takes over a finished dump file. Never throws: the backup itself is already safe. */
  async function keep(name, dumpPath) {
    if (!enabled()) return;
    try {
      fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
      const file = path.join(dir, `${name}.dump`);
      const next = { name, file, bytes: fs.statSync(dumpPath).size, sha256: await fileSha256(dumpPath) };
      clear();
      fs.renameSync(dumpPath, file);
      ready = next;
    } catch (err) {
      log(`copy for the Mac not kept ready: ${safeMessage(err)}`);
    }
  }

  async function list() {
    const copies = (await h.readCopies(h.config().target)).filter((c) => c.good);
    return {
      copies: copies.map((c) => ({
        name: c.name, taken: c.taken, taken_ms: c.taken_ms, status: c.status, tables: c.tables,
        ...(ready && ready.name === c.name ? { ready: true, bytes: ready.bytes, sha256: ready.sha256 } : { ready: false }),
      })),
      preparing,
      problem,
    };
  }

  /** Starts making the file of one copy. Returns { ok, message, done }. */
  async function prepare(name) {
    const { target } = h.config();
    const copy = (await h.readCopies(target)).find((c) => c.name === name && c.good);
    if (!copy) return { ok: false, message: 'There is no good copy with that name.' };
    if (ready && ready.name === name) return { ok: true, message: 'Ready.' };
    if (preparing) return { ok: preparing === name, message: `The file of ${preparing} is being made.` };
    if (h.isBusy()) return { ok: false, message: 'A backup job is running. Try again when it has finished.' };
    preparing = name;
    problem = null;
    const done = (async () => {
      const part = path.join(dir, `${name}.part`);
      try {
        clear();
        fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
        const from = h.commandTarget(h.copyUrl(target, name));
        const out = await ops.runCommand('pg_dump', ['--format=custom', '--no-owner', '-f', part, '-d', from.url], from.env);
        if (out.code !== 0) throw new Error(`pg_dump failed: ${String(out.stderr || '').trim().slice(-250)}`);
        await keep(name, part);
        if (!ready || ready.name !== name) throw new Error('the dump file could not be kept');
      } catch (err) {
        problem = { name, message: safeMessage(err) };
        log(`file of ${name} not made: ${problem.message}`);
      } finally {
        try { fs.rmSync(part, { force: true }); } catch (_) { /* nothing to remove */ }
        preparing = null;
      }
    })();
    return { ok: true, message: 'Started.', done };
  }

  /** The file, when it is still exactly the one the Mac was told about. */
  const file = (name, sha256) => (ready && ready.name === name && ready.sha256 === sha256 ? ready.file : null);

  async function report(body) {
    const clean = cleanReport(body, h.copyName);
    if (!clean) return { ok: false, error: 'device is required' };
    const record = { ...clean, seen_ms: now() };
    devices.set(record.device, record);
    try {
      await ops.saveMirror(h.config().target, record);
      return { ok: true, saved: true };
    } catch (err) {
      log(`report of ${record.device} kept in memory only: ${safeMessage(err)}`);
      return { ok: true, saved: false };
    }
  }

  /** For the page. Never throws. */
  async function status(copies) {
    const { target } = h.config();
    if (target) {
      try {
        for (const r of await ops.loadMirrors(target)) {
          const mine = devices.get(r.device);
          if (!mine || mine.seen_ms < r.seen_ms) devices.set(r.device, r);
        }
      } catch (err) {
        log(`saved Mac reports not read: ${safeMessage(err)}`);
      }
    }
    const onHub = new Set(copies.map((c) => c.name));
    return {
      enabled: enabled(),
      devices: [...devices.values()].sort((a, b) => (a.device < b.device ? -1 : 1)).map((r) => ({
        device: r.device, ...assessDevice(r, copies, now()),
        seen: h.mytText(r.seen_ms), keep_days: r.keep_days, free_gb: r.free_gb, doing: r.doing,
        holding: r.holding.map((x) => ({
          name: x.name, taken: h.takenText(x.name), size_mb: Math.round(x.bytes / 104857.6) / 10, ok: x.ok,
          checked: x.checked_ms ? h.mytText(x.checked_ms) : null, on_hub: onHub.has(x.name),
        })),
      })),
    };
  }

  return { enabled, keep, clear, list, prepare, file, report, status };
}

module.exports = { createMirror, cleanReport, assessDevice, mirrorKey, MIN_KEY_LENGTH };

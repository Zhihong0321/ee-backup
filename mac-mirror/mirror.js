#!/usr/bin/env node
'use strict';

/**
 * mac-mirror/mirror.js
 * Runs on the Mac mini. Every 5 minutes it asks the hub for its recovery copies,
 * downloads the good ones of the last 3 days that it does not hold yet, removes
 * the ones older than 3 days, and reports to the hub which ones it is holding.
 *
 *   node mac-mirror/mirror.js install https://HUB-ADDRESS   set up and start (also to update)
 *   node ~/ee-backup-mirror/mirror.js copy-key     puts the key on the clipboard, for
 *                                                  BACKUP_MIRROR_KEY on the hub
 *   node ~/ee-backup-mirror/mirror.js status       what this Mac is holding
 *   node ~/ee-backup-mirror/mirror.js sync         one round now
 *   node ~/ee-backup-mirror/mirror.js uninstall    stop; the copies stay
 *
 * Everything is in ~/ee-backup-mirror: config.json (with the key), copies/, mirror.log.
 * It needs Node only: no packages, no Postgres, no database password.
 *
 * The newest intact copy is never removed, even when it is older than 3 days: when the
 * hub stops making copies, that one may be the last there is.
 *
 * To recover from a copy (a file made by pg_dump 17, custom format):
 *   pg_restore --no-owner --jobs 4 -d postgresql://USER@HOST/EMPTY_DATABASE FILE.dump
 */

const crypto = require('crypto');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { execFileSync } = require('child_process');

const COPY_NAME = /^backup_(\d{4})(\d\d)(\d\d)_(\d\d)(\d\d)(\d\d)$/;
const DAY_MS = 86400000;
const KEEP_DAYS = 3;
const EVERY_SECONDS = 300;
const RECHECK_MS = DAY_MS; // every file is read again once a day
const IDLE_MS = 90000; // a download that gives nothing for this long is dropped, then resumed
const DOWNLOAD_TRIES = 6;
const PREPARE_WAIT_MS = 40 * 60000;
const SPARE_BYTES = 5e9;
const LABEL = 'com.eternalgy.backup-mirror';

/** When a copy was taken, from its name (Malaysia time). NaN when it is not a copy. */
function takenMs(name) {
  const m = COPY_NAME.exec(String(name));
  return m ? Date.UTC(+m[1], m[2] - 1, +m[3], +m[4], +m[5], +m[6]) - 8 * 3600000 : NaN;
}

/** Names to remove: older than KEEP_DAYS, but never the newest intact copy. */
function expired(holding, nowMs) {
  const newestGood = holding.filter((h) => h.ok).map((h) => h.name).sort().pop();
  return holding.filter((h) => h.name !== newestGood && nowMs - takenMs(h.name) > KEEP_DAYS * DAY_MS).map((h) => h.name);
}

function checkedUrl(text) {
  const u = new URL(text);
  const local = ['localhost', '127.0.0.1'].includes(u.hostname);
  if (u.protocol !== 'https:' && !(local && u.protocol === 'http:')) throw new Error('The hub address must start with https://');
  return u.origin;
}

function createMirror({ dir, hub, key, device, log = console.log, now = Date.now, sleep = (ms) => new Promise((r) => setTimeout(r, ms)) }) {
  const copiesDir = path.join(dir, 'copies');
  const dumpOf = (name) => path.join(copiesDir, `${name}.dump`);
  const noteOf = (name) => path.join(copiesDir, `${name}.json`);
  const freeBytes = () => { const s = fs.statfsSync(copiesDir); return s.bavail * s.bsize; };
  fs.mkdirSync(copiesDir, { recursive: true, mode: 0o700 });

  // The key is never sent on to another address.
  const request = (route, init = {}) => fetch(hub + route, {
    redirect: 'error', ...init, headers: { 'x-backup-mirror-key': key, 'content-type': 'application/json', ...init.headers },
  });
  async function call(route, body) {
    const res = await request(route, { signal: AbortSignal.timeout(60000), ...(body ? { method: 'POST', body: JSON.stringify(body) } : {}) });
    const out = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(`hub answered ${res.status}: ${out.error || out.message || 'no details'}`);
    return out;
  }

  async function sha256Of(file) {
    const hash = crypto.createHash('sha256');
    for await (const chunk of fs.createReadStream(file)) hash.update(chunk);
    return hash.digest('hex');
  }
  function writeNote(name, note) {
    fs.writeFileSync(`${noteOf(name)}.new`, JSON.stringify(note, null, 2), { mode: 0o600 });
    fs.renameSync(`${noteOf(name)}.new`, noteOf(name));
  }

  /** What is really on the disk. Once a day each file is read in full and compared again. */
  async function holding() {
    const out = [];
    const names = fs.readdirSync(copiesDir).filter((f) => f.endsWith('.dump')).map((f) => f.slice(0, -5)).filter((n) => COPY_NAME.test(n));
    for (const name of names.sort().reverse()) {
      let bytes = 0;
      let note = {};
      let ok = false;
      try {
        bytes = fs.statSync(dumpOf(name)).size;
        note = JSON.parse(fs.readFileSync(noteOf(name), 'utf8'));
        ok = note.ok !== false && bytes === note.bytes;
        if (ok && now() - note.checked_ms > RECHECK_MS) {
          ok = await sha256Of(dumpOf(name)) === note.sha256;
          note = { ...note, ok, checked_ms: now() };
          writeNote(name, note);
        }
      } catch (err) {
        ok = false;
        log(`${name} cannot be checked: ${err.message}`);
      }
      out.push({ name, bytes, sha256: note.sha256 || null, ok, checked_ms: note.checked_ms || 0 });
    }
    return out;
  }

  async function report(extra = {}) {
    const held = await holding();
    await call('/mirror/v1/report', { device, keep_days: KEEP_DAYS, free_gb: Math.floor(freeBytes() / 1e9), holding: held, ...extra });
    return held;
  }

  /** The list entry of one copy, once the hub has its file ready. */
  async function waitReady(name) {
    const until = now() + PREPARE_WAIT_MS;
    let asked = false;
    for (;;) {
      const { copies, preparing, problem } = await call('/mirror/v1/copies');
      const copy = copies.find((c) => c.name === name);
      if (!copy) throw new Error('the hub no longer has it');
      if (copy.ready) return copy;
      if (asked && !preparing && problem && problem.name === name) throw new Error(`the hub could not make the file: ${problem.message}`);
      if (now() > until) throw new Error('the hub took too long to make the file');
      if (!preparing) {
        await call('/mirror/v1/prepare', { name });
        asked = true;
      }
      await sleep(10000);
    }
  }

  /** Adds to a part file from where it stopped. */
  async function downloadPart(copy, part) {
    const have = fs.existsSync(part) ? fs.statSync(part).size : 0;
    if (have >= copy.bytes) return;
    const stop = new AbortController();
    let idle = setTimeout(() => stop.abort(), IDLE_MS);
    const out = fs.createWriteStream(part, { flags: 'a', mode: 0o600 });
    const failed = new Promise((_, reject) => { out.on('error', reject); });
    failed.catch(() => {});
    try {
      const res = await request(`/mirror/v1/copies/${copy.name}/file?sha256=${copy.sha256}`, {
        signal: stop.signal, headers: { 'accept-encoding': 'identity', ...(have ? { range: `bytes=${have}-` } : {}) },
      });
      if (res.status !== (have ? 206 : 200)) throw new Error(`hub answered ${res.status} to the download`);
      for await (const chunk of res.body) {
        clearTimeout(idle);
        idle = setTimeout(() => stop.abort(), IDLE_MS);
        if (!out.write(chunk)) await Promise.race([new Promise((r) => { out.once('drain', r); }), failed]);
      }
    } finally {
      clearTimeout(idle);
      await Promise.race([new Promise((r) => { out.end(r); }), failed]);
    }
  }

  async function fetchCopy(name) {
    const copy = await waitReady(name);
    const part = path.join(copiesDir, `${name}.${copy.sha256.slice(0, 16)}.part`);
    for (const f of fs.readdirSync(copiesDir)) {
      if (f.endsWith('.part') && f !== path.basename(part)) fs.rmSync(path.join(copiesDir, f), { force: true });
    }
    if (freeBytes() < copy.bytes + SPARE_BYTES) throw new Error('not enough free disk space on this Mac');
    for (let i = 1; ; i += 1) {
      try {
        await downloadPart(copy, part);
        if (fs.statSync(part).size >= copy.bytes) break;
        throw new Error('the download stopped early');
      } catch (err) {
        if (i >= DOWNLOAD_TRIES) throw err;
        log(`${name}: ${err.message}; trying again`);
        await sleep(5000 * i);
      }
    }
    if (await sha256Of(part) !== copy.sha256) {
      fs.rmSync(part, { force: true });
      throw new Error('the downloaded file is not the same as the hub\'s file; it was thrown away');
    }
    writeNote(name, {
      name, taken: copy.taken, tables: copy.tables, status: copy.status, bytes: copy.bytes, sha256: copy.sha256, ok: true, fetched_ms: now(), checked_ms: now(),
    });
    fs.renameSync(part, dumpOf(name));
    log(`${name}: saved and checked (${Math.round(copy.bytes / 1048576)} MB)`);
  }

  /** One round. Returns { holding, error }. Never throws. */
  async function sync() {
    const problems = [];
    const note = (what, err) => { const m = `${what}: ${err.message}${err.cause ? ` (${err.cause.message || err.cause.code})` : ''}`; problems.push(m); log(m); };
    let held = await holding();
    try {
      const { copies } = await call('/mirror/v1/copies');
      const wanted = copies.map((c) => c.name)
        .filter((n) => now() - takenMs(n) <= KEEP_DAYS * DAY_MS && !held.some((h) => h.ok && h.name === n))
        .sort().reverse();
      for (const name of wanted) {
        try {
          await report({ doing: `Downloading ${name}` }).catch((err) => note('report', err));
          await fetchCopy(name);
        } catch (err) {
          note(name, err);
        }
      }
    } catch (err) {
      note('hub', err);
    }
    try {
      held = await holding();
      for (const name of expired(held, now())) {
        fs.rmSync(dumpOf(name), { force: true });
        fs.rmSync(noteOf(name), { force: true });
        log(`${name}: removed, older than ${KEEP_DAYS} days`);
      }
    } catch (err) {
      note('removing old copies', err);
    }
    try { held = await report({ error: problems.join(' | ') || null }); } catch (err) { note('report', err); held = await holding(); }
    return { holding: held, error: problems.join(' | ') || null };
  }

  return { sync, holding };
}

// ---------- commands ----------

const HOME = path.join(os.homedir(), 'ee-backup-mirror');
const CONFIG = path.join(HOME, 'config.json');
const PLIST = path.join(os.homedir(), 'Library', 'LaunchAgents', `${LABEL}.plist`);
const readConfig = () => JSON.parse(fs.readFileSync(CONFIG, 'utf8'));
const stamp = (message) => console.log(`${new Date().toISOString()} ${message}`);

/** One round at a time: true when this process has the turn. */
function takeTurn() {
  const lock = path.join(HOME, 'sync.lock');
  for (let i = 0; i < 2; i += 1) {
    try {
      fs.writeFileSync(lock, String(process.pid), { flag: 'wx' });
      process.on('exit', () => fs.rmSync(lock, { force: true }));
      return true;
    } catch (_) {
      try {
        process.kill(Number(fs.readFileSync(lock, 'utf8')) || 0x7ffffffe, 0);
        return false;
      } catch (err) {
        if (err.code === 'EPERM') return false;
        fs.rmSync(lock, { force: true }); // left by a process that is gone
      }
    }
  }
  return false;
}

function stopService() {
  try { execFileSync('launchctl', ['bootout', `gui/${process.getuid()}/${LABEL}`], { stdio: 'ignore' }); } catch (_) { /* was not running */ }
}

function install(address) {
  const old = fs.existsSync(CONFIG) ? readConfig() : {};
  if (!address && !old.hub) throw new Error('Give the hub address: install https://HUB-ADDRESS');
  const hub = checkedUrl(address || old.hub);
  fs.mkdirSync(path.join(HOME, 'copies'), { recursive: true, mode: 0o700 });
  fs.chmodSync(HOME, 0o700);
  const device = old.device || execFileSync('scutil', ['--get', 'ComputerName'], { encoding: 'utf8' }).replace(/[^\w .-]/g, '').trim() || 'Mac mini';
  fs.writeFileSync(CONFIG, JSON.stringify({ hub, device, key: old.key || crypto.randomBytes(32).toString('hex') }, null, 2), { mode: 0o600 });
  // A copy of this file, so moving or switching the repository does not stop the service.
  const program = path.join(HOME, 'mirror.js');
  if (path.resolve(__filename) !== program) fs.copyFileSync(__filename, program);
  const xml = (s) => String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;');
  fs.mkdirSync(path.dirname(PLIST), { recursive: true });
  fs.writeFileSync(PLIST, `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
  <key>Label</key><string>${LABEL}</string>
  <key>ProgramArguments</key><array><string>${xml(process.execPath)}</string><string>${xml(program)}</string><string>sync</string></array>
  <key>StartInterval</key><integer>${EVERY_SECONDS}</integer>
  <key>RunAtLoad</key><true/>
  <key>StandardOutPath</key><string>${xml(path.join(HOME, 'mirror.log'))}</string>
  <key>StandardErrorPath</key><string>${xml(path.join(HOME, 'mirror.log'))}</string>
</dict></plist>
`);
  stopService();
  execFileSync('launchctl', ['bootstrap', `gui/${process.getuid()}`, PLIST]);
  console.log(`Running every ${EVERY_SECONDS / 60} minutes as "${device}" for ${hub}.\nCopies: ${path.join(HOME, 'copies')}\nNext: node ${program} copy-key, and paste it as BACKUP_MIRROR_KEY on the hub.`);
}

async function main([command, argument]) {
  if (command === 'install') return install(argument);
  if (command === 'uninstall') {
    stopService();
    fs.rmSync(PLIST, { force: true });
    return console.log(`Stopped. The copies are still in ${HOME}.`);
  }
  if (command === 'copy-key') {
    execFileSync('pbcopy', { input: readConfig().key });
    return console.log('The key is on the clipboard.');
  }
  if (command === 'status' || command === 'sync') {
    const c = readConfig();
    const mirror = createMirror({ dir: HOME, hub: checkedUrl(c.hub), key: c.key, device: c.device, log: stamp });
    if (command === 'sync') {
      if (!takeTurn()) return stamp('another round is still running');
      const { error } = await mirror.sync();
      if (error) process.exitCode = 1;
      return undefined;
    }
    const held = await mirror.holding();
    held.forEach((h) => console.log(`${h.name}  ${Math.round(h.bytes / 1048576)} MB  ${h.ok ? 'good' : 'DAMAGED'}`));
    return console.log(`${held.length} copies in ${path.join(HOME, 'copies')}`);
  }
  throw new Error('Use: install https://HUB-ADDRESS | copy-key | status | sync | uninstall');
}

if (require.main === module) main(process.argv.slice(2)).catch((err) => { console.error(err.message); process.exitCode = 1; });

module.exports = { createMirror, expired, takenMs, checkedUrl, KEEP_DAYS };

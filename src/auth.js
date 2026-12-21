'use strict';

/**
 * src/auth.js
 * Login for the Security and Defence page. This app has its OWN login (one admin
 * password, ADMIN_PASSWORD) and does not use auth.atap.solar: the page that
 * holds the brake must still open when the main login system is the thing
 * under attack.
 *
 * - Session: a signed cookie, 12 hours. Changing ADMIN_PASSWORD ends every session.
 * - Wrong passwords are limited per IP: 10 tries in 15 minutes.
 * - Agents (the ERPs) use a different secret, SECURITY_AGENT_KEY, sent in the
 *   x-security-agent-key header.
 * - The Mac mini that keeps second backup copies uses BACKUP_MIRROR_KEY, sent in
 *   the x-backup-mirror-key header.
 */

const crypto = require('crypto');
const { mirrorKey, MIN_KEY_LENGTH } = require('./mirror');

const SESSION_COOKIE = 'sec_session';
const SESSION_MS = 12 * 60 * 60 * 1000;
const LOGIN_WINDOW_MS = 15 * 60 * 1000;
const LOGIN_MAX_FAILS = 10;
const MIN_PASSWORD_LENGTH = 12;

function sha256(value) {
  return crypto.createHash('sha256').update(String(value)).digest();
}

// Compares hashes, so length never leaks and unequal lengths never throw.
function safeEqual(a, b) {
  return crypto.timingSafeEqual(sha256(a), sha256(b));
}

function parseCookies(header) {
  const out = {};
  String(header || '').split(';').forEach((part) => {
    const i = part.indexOf('=');
    if (i < 1) return;
    const name = part.slice(0, i).trim();
    try {
      out[name] = decodeURIComponent(part.slice(i + 1).trim());
    } catch (_) {
      out[name] = part.slice(i + 1).trim();
    }
  });
  return out;
}

function createAuth(options = {}) {
  const env = options.env || process.env;
  const nowMs = options.now || (() => Date.now());
  const fails = new Map(); // ip -> { count, resetAt }

  const adminPassword = () => String(env.ADMIN_PASSWORD || '');
  const agentKey = () => String(env.SECURITY_AGENT_KEY || '');
  const passwordUsable = () => adminPassword().length >= MIN_PASSWORD_LENGTH;
  const sessionSecret = () => sha256(`ee-security-session:${adminPassword()}`);

  function sign(expiresMs) {
    return crypto.createHmac('sha256', sessionSecret()).update(String(expiresMs)).digest('hex');
  }

  function newSession() {
    const expires = nowMs() + SESSION_MS;
    return `${expires}.${sign(expires)}`;
  }

  function sessionValid(value) {
    try {
      if (!passwordUsable()) return false;
      const [expiresText, signature] = String(value || '').split('.');
      const expires = Number(expiresText);
      if (!Number.isFinite(expires) || expires < nowMs() || !signature) return false;
      return safeEqual(signature, sign(expires));
    } catch (_) {
      return false;
    }
  }

  function isLoggedIn(req) {
    return sessionValid(parseCookies(req.headers && req.headers.cookie)[SESSION_COOKIE]);
  }

  function isLocked(ip) {
    const entry = fails.get(ip);
    return Boolean(entry && entry.resetAt > nowMs() && entry.count >= LOGIN_MAX_FAILS);
  }

  function noteFail(ip) {
    const at = nowMs();
    const entry = fails.get(ip);
    if (!entry || entry.resetAt <= at) fails.set(ip, { count: 1, resetAt: at + LOGIN_WINDOW_MS });
    else entry.count += 1;
    if (fails.size > 2000) {
      for (const [key, value] of fails) if (value.resetAt <= at) fails.delete(key);
    }
  }

  /** { ok, status, error, cookie } for one login attempt. */
  function login(ip, password) {
    if (!passwordUsable()) {
      return { ok: false, status: 503, error: `ADMIN_PASSWORD is not set on the server (it needs at least ${MIN_PASSWORD_LENGTH} characters).` };
    }
    if (isLocked(ip)) {
      return { ok: false, status: 429, error: 'Too many wrong passwords from this IP address. Wait 15 minutes.' };
    }
    if (typeof password !== 'string' || !password || !safeEqual(password, adminPassword())) {
      noteFail(ip);
      return { ok: false, status: 401, error: 'Wrong password.' };
    }
    fails.delete(ip);
    return { ok: true, status: 200, cookie: newSession() };
  }

  function cookieHeader(req, value, maxAgeSeconds) {
    const secure = req.secure || String(req.headers['x-forwarded-proto'] || '').split(',')[0].trim() === 'https';
    return `${SESSION_COOKIE}=${encodeURIComponent(value)}; Path=/; HttpOnly; SameSite=Strict; Max-Age=${maxAgeSeconds}${secure ? '; Secure' : ''}`;
  }

  function requireAdminPage(req, res, next) {
    if (isLoggedIn(req)) return next();
    return res.redirect('/login');
  }

  function requireAdminApi(req, res, next) {
    if (isLoggedIn(req)) return next();
    return res.status(401).json({ error: 'Not logged in', login: '/login' });
  }

  // A change is accepted only from this app's own pages.
  function sameOriginOnly(req, res, next) {
    try {
      const origin = String(req.headers.origin || '').trim();
      if (origin) {
        const originHost = new URL(origin).host.toLowerCase();
        const hosts = [req.headers.host, req.headers['x-forwarded-host']]
          .map((h) => String(h || '').split(',')[0].trim().toLowerCase())
          .filter(Boolean);
        if (!hosts.includes(originHost)) return res.status(403).json({ error: 'Request came from another site.' });
      }
    } catch (_) {
      return res.status(403).json({ error: 'Request came from another site.' });
    }
    return next();
  }

  function requireAgent(req, res, next) {
    const key = agentKey();
    if (!key) return res.status(503).json({ ok: false, error: 'SECURITY_AGENT_KEY is not set on the hub' });
    const sent = String(req.headers['x-security-agent-key'] || '');
    if (!sent || !safeEqual(sent, key)) return res.status(401).json({ ok: false, error: 'wrong agent key' });
    return next();
  }

  function requireMirror(req, res, next) {
    const key = mirrorKey(env);
    if (!key) return res.status(503).json({ ok: false, error: `BACKUP_MIRROR_KEY is not set on the hub (it needs at least ${MIN_KEY_LENGTH} characters)` });
    const sent = String(req.headers['x-backup-mirror-key'] || '');
    if (!sent || !safeEqual(sent, key)) return res.status(401).json({ ok: false, error: 'wrong mirror key' });
    return next();
  }

  function setupStatus() {
    return { admin_password_set: passwordUsable(), agent_key_set: Boolean(agentKey()) };
  }

  return {
    login, isLoggedIn, cookieHeader, requireAdminPage, requireAdminApi, sameOriginOnly, requireAgent, requireMirror, setupStatus,
    SESSION_MS,
  };
}

module.exports = { createAuth, parseCookies, SESSION_COOKIE, MIN_PASSWORD_LENGTH };

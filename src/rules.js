'use strict';

/**
 * src/rules.js
 * Brake levels, the counters every agent reports, and the warning rules.
 * Pure data and pure functions: no database, no network.
 */

// Each level includes the one before it. The agent inside each ERP enforces it.
const LEVELS = [
  { level: 0, key: 'normal', name: 'Normal', stops: 'Nothing is stopped.' },
  {
    level: 1,
    key: 'freeze_logins',
    name: 'Freeze logins',
    stops: 'New logins are not accepted. People already logged in keep working. Public pages and customer links keep working.',
  },
  {
    level: 2,
    key: 'staff_only',
    name: 'Staff only',
    stops: 'New logins are not accepted, and everything public is closed: calculators, customer links, customer portal, bots and API-key callers. People already logged in keep working.',
  },
  {
    level: 3,
    key: 'full_stop',
    name: 'Full stop',
    stops: 'Everyone is stopped except admins. Staff, customers, bots and API-key callers all see the "We\'ll be right back" page.',
  },
];

const COUNTERS = [
  'hits', 's2xx', 's3xx', 's4xx', 's5xx',
  'auth_fail', 'not_found', 'rate_limited', 'blocked',
  'probe_hits', 'sensitive_hits', 'login_hits',
];

// Warning thresholds, per IP, over the period shown on the page.
const RULES = {
  auth_fail: 20,
  not_found: 50,
  peak_hour_hits: 3000,
  login_hits: 60,
};

// Apps shown on the page even before their agent has reported once.
const DEFAULT_APPS = [
  { app: 'calculator', name: 'Solar Calculator ERP' },
  { app: 'ee-admin', name: 'EE Admin v5' },
];

/** Plain-language reasons an IP looks suspicious. Empty list = nothing found. */
function suspicionReasons(row = {}) {
  const n = (name) => Number(row && row[name]) || 0;
  const reasons = [];
  if (n('probe_hits') > 0) {
    reasons.push(`Attack scanner: asked ${n('probe_hits')} time(s) for files the app does not have`
      + (row.last_probe_path ? ` (e.g. ${row.last_probe_path})` : ''));
  }
  if (n('sensitive_hits') > 0) reasons.push(`Opened debug or demo routes ${n('sensitive_hits')} time(s)`);
  if (n('rate_limited') > 0) reasons.push(`Hit the login rate limit ${n('rate_limited')} time(s)`);
  if (n('auth_fail') >= RULES.auth_fail) reasons.push(`${n('auth_fail')} requests refused (not logged in or not allowed)`);
  if (n('not_found') >= RULES.not_found) reasons.push(`${n('not_found')} requests for pages that do not exist`);
  if (n('login_hits') >= RULES.login_hits) reasons.push(`${n('login_hits')} login attempts`);
  if (n('peak_hour_hits') >= RULES.peak_hour_hits) reasons.push(`Very high volume: ${n('peak_hour_hits')} requests in one hour`);
  return reasons;
}

function safeMessage(err) {
  let message = err && err.message ? String(err.message) : String(err);
  message = message
    .replace(/postgres(?:ql)?:\/\/[^\s'"]*/gi, '[redacted-url]')
    .replace(/password\s*=\s*\S+/gi, 'password=[redacted]');
  return message.slice(0, 300);
}

/** App id as stored: lower-case letters, digits, dash, underscore; max 40. */
function cleanAppId(value) {
  const id = String(value === undefined || value === null ? '' : value)
    .trim().toLowerCase().replace(/[^a-z0-9_-]/g, '').slice(0, 40);
  return id || 'unknown';
}

module.exports = {
  LEVELS, COUNTERS, RULES, DEFAULT_APPS, suspicionReasons, safeMessage, cleanAppId,
};

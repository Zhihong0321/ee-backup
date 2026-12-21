'use strict';

/**
 * ee-security: Security and Defence hub.
 * One page that monitors every Eternalgy ERP and holds their emergency brake.
 *
 * Settings (Railway variables). These are addresses and secrets, not switches:
 *   DATABASE_URL         this app's own Postgres
 *   ADMIN_PASSWORD       password for the page (12 characters or more)
 *   SECURITY_AGENT_KEY   secret the ERP agents send; the same value is set in each ERP
 *   BACKUP_SOURCE_URL    production database, read by the daily backup
 *   BACKUP_TARGET_URL    playground server, where the 3 recovery copies are kept
 *   BACKUP_MIRROR_KEY    secret of the Mac mini that keeps second copies (32 characters or more)
 *   PORT                 set by Railway
 */

const { Pool } = require('pg');
const { createApp } = require('./src/app');
const { safeMessage } = require('./src/rules');

const connectionString = process.env.DATABASE_URL || '';
// Railway's private network (*.railway.internal) has no TLS; its public proxy does.
const internal = /\.railway\.internal/.test(connectionString) || /localhost|127\.0\.0\.1/.test(connectionString);
const pool = new Pool({
  connectionString,
  ssl: internal ? false : { rejectUnauthorized: false },
  max: 5,
  connectionTimeoutMillis: 8000,
});
pool.on('error', (err) => console.warn(`[ee-security] database connection error: ${safeMessage(err)}`));

const { app, store, backup } = createApp({ pool });
const port = Number(process.env.PORT) || 3000;

app.listen(port, () => {
  console.log(`[ee-security] listening on ${port}`);
  if (!connectionString) console.warn('[ee-security] DATABASE_URL is not set: traffic counts are kept in memory only and the brake is not saved');
  // The server answers at once; the database is read in the background and
  // retried every 10 seconds, so a slow database never delays start-up.
  store.start().catch((err) => console.warn(`[ee-security] start-up read failed: ${safeMessage(err)}`));
  backup.start().catch((err) => console.warn(`[ee-security] backup scheduler stopped: ${safeMessage(err)}`));
});

process.on('unhandledRejection', (err) => console.warn(`[ee-security] unhandled rejection: ${safeMessage(err)}`));

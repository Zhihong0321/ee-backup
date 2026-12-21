'use strict';

/**
 * Local preview of the hub. Uses an in-memory Postgres (PGlite): nothing is
 * saved and no real database is touched. For looking at the page and for
 * trying the agents against a real hub on this PC.
 *
 *   npm run preview        -> http://localhost:4477
 *
 * Preview-only credentials (they exist nowhere else):
 *   page password : preview-password-123
 *   agent key     : preview-agent-key-123
 */

const { PGlite } = require('@electric-sql/pglite');
const { createApp } = require('../src/app');

const db = new PGlite();
const pool = { query: (text, params) => db.query(text, params) };
const env = {
  ADMIN_PASSWORD: 'preview-password-123',
  SECURITY_AGENT_KEY: 'preview-agent-key-123',
};

const { app, store } = createApp({ pool, env });
const port = Number(process.env.PORT) || 4477;

app.listen(port, () => {
  console.log(`[ee-security preview] http://localhost:${port}  (in-memory database, nothing is saved)`);
  store.start().catch((err) => console.warn(`[ee-security preview] start failed: ${err.message}`));
});

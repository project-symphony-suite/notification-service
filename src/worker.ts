import { Pool } from 'pg';
import { PostgresInbox } from './postgres.js';
import { settings, start } from './messaging.js';
import { senders } from './senders.js';

const database = new Pool({
  connectionString: settings.database,
  connectionTimeoutMillis: 3000,
  statement_timeout: 3000,
  max: 6,
});
function fatal(): never {
  console.error(
    'Notification worker unavailable. Check database and broker health.',
  );
  process.exit(1);
}
database.on('error', fatal);
const stop = await start(
  settings,
  new PostgresInbox(database),
  senders.push,
  fatal,
).catch(fatal);
console.log('Notification worker started');
async function shutdown() {
  const watchdog = setTimeout(fatal, 15000);
  await stop();
  await database.end();
  clearTimeout(watchdog);
}
process.once('SIGTERM', () => void shutdown().catch(fatal));
process.once('SIGINT', () => void shutdown().catch(fatal));

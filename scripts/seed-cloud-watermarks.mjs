import { DatabaseSync } from 'node:sqlite';
import { join } from 'node:path';

const [, , valueArg] = process.argv;
const value = Number(valueArg);
if (!Number.isFinite(value) || value <= 0) {
  console.error('usage: node seed-cloud-watermarks.mjs <cloud_max_observed_at>');
  process.exit(1);
}
const dbPath = join(process.env.LOCALAPPDATA, 'albion-rust', 'albion-rust.sqlite');
const db = new DatabaseSync(dbPath);
const upsert = db.prepare(
  `INSERT INTO meta(key, value) VALUES(?, ?)
   ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
);
for (const key of ['cloud_push_watermark', 'cloud_pull_watermark']) {
  db.prepare('DELETE FROM meta WHERE key = ?').run(key);
  upsert.run(key, String(value));
  console.log(`${key} = ${value}`);
}
for (const row of db.prepare("SELECT key, value FROM meta WHERE key LIKE 'cloud_%'").all()) {
  console.log('meta:', row.key, row.value);
}
db.close();

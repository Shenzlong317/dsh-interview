import { DatabaseSync } from 'node:sqlite';
import os from 'node:os';
import path from 'node:path';

const dbPath = path.join(os.homedir(), '.dsh', 'storages', 'knowledge-chunks.sqlite');
const db = new DatabaseSync(dbPath, { readOnly: true });

const tables = db.prepare("select name from sqlite_master where type='table'").all();
console.log('TABLES:', tables.map((t) => t.name).join(', '));

for (const t of tables) {
  const cols = db.prepare(`pragma table_info(${t.name})`).all();
  console.log(`\n-- ${t.name}: ${cols.map((c) => c.name).join(', ')}`);
}

const baseId = process.argv[2];
if (!baseId) process.exit(0);

// find chunk table with text column
const chunkTable = tables.map((t) => t.name).find((n) => /chunk/i.test(n));
const cols = db.prepare(`pragma table_info(${chunkTable})`).all().map((c) => c.name);
console.log('\nchunk table =', chunkTable, cols.join(','));

const textCol = cols.includes('text') ? 'text' : cols.find((c) => /content|chunk_text/i.test(c));
const docCol = cols.includes('document_id') ? 'document_id' : cols.find((c) => /doc/i.test(c));
const rows = db
  .prepare(`select ${docCol} as doc, ${textCol} as text from ${chunkTable} where base_id = ?`)
  .all(baseId);

const lens = rows.map((r) => ({ doc: r.doc, chars: [...r.text].length, codepoints: r.text.length }));
lens.sort((a, b) => a.chars - b.chars);
const n = lens.length;
const pct = (p) => lens[Math.min(n - 1, Math.floor((p / 100) * n))].chars;
console.log(`\nchunks=${n}`);
if (n) {
  console.log(`min=${lens[0].chars} p25=${pct(25)} p50=${pct(50)} p75=${pct(75)} p90=${pct(90)} max=${lens[n - 1].chars}`);
  const over512 = lens.filter((x) => x.chars > 512).length;
  const over700 = lens.filter((x) => x.chars > 700).length;
  const over1000 = lens.filter((x) => x.chars > 1000).length;
  console.log(`>512 chars: ${over512} (${((over512 / n) * 100).toFixed(1)}%)  >700: ${over700}  >1000: ${over1000}`);
  console.log('longest 8:', lens.slice(-8).map((x) => x.chars).join(', '));
}

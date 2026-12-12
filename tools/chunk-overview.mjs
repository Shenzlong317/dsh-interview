import { DatabaseSync } from 'node:sqlite';
import os from 'node:os';
import path from 'node:path';

const dbPath = path.join(os.homedir(), '.dsh', 'storages', 'knowledge-chunks.sqlite');
const db = new DatabaseSync(dbPath, { readOnly: true });
const baseId = process.argv[2];
const out = [];

const rows = db
  .prepare('select chunk_id, doc_id, idx, heading, context, text from chunk where base_id = ? order by doc_id, idx')
  .all(baseId);

const docTitles = db.prepare('select doc_id, title from (select doc_id, \'\' as title from chunk limit 0)').all();

for (const r of rows) {
  const text = r.text.replace(/\s+/g, ' ').trim();
  out.push({
    chunk_id: r.chunk_id,
    doc_id: r.doc_id.slice(0, 8),
    idx: r.idx,
    heading: (r.heading ?? '').slice(0, 120),
    chars: text.length,
    head: text.slice(0, 90),
    tags: ['一句话答案', '展开讲解', '追问', '易错点'].filter((t) => text.includes(t)),
  });
}

import fs from 'node:fs';
fs.writeFileSync('tools/chunk-overview.json', JSON.stringify(out, null, 1), 'utf8');
console.log(`wrote ${out.length} chunks`);
for (const o of out) {
  console.log(`${o.doc_id} #${String(o.idx).padStart(2)} [${o.chars}] ${o.tags.join('+')} | ${o.heading.slice(-34)} | ${o.head}`);
}

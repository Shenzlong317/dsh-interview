import { DatabaseSync } from 'node:sqlite';
import os from 'node:os';
import path from 'node:path';

const db = new DatabaseSync(path.join(os.homedir(), '.dsh', 'storages', 'knowledge-chunks.sqlite'), { readOnly: true });
const docId = process.argv[2];
const rows = db.prepare('select idx, heading, context, text from chunk where doc_id = ? order by idx').all(docId);
console.log('chunks:', rows.length);
for (const r of rows) {
  console.log(`\n--- idx=${r.idx} headLen=${(r.heading || '').length} ctxLen=${(r.context || '').length} textLen=${(r.text || '').length}`);
  console.log('HEADING:', (r.heading || '').slice(0, 120));
  console.log('CTX:', (r.context || '').slice(0, 80).replace(/\n/g, '\\n'));
  console.log('TEXT0:', (r.text || '').slice(0, 100).replace(/\n/g, '\\n'));
  console.log('TEXT_END:', (r.text || '').slice(-60).replace(/\n/g, '\\n'));
}

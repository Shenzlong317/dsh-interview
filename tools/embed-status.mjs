import { DatabaseSync } from 'node:sqlite';
import os from 'node:os';
import path from 'node:path';

const dbPath = path.join(os.homedir(), '.dsh', 'storages', 'knowledge-chunks.sqlite');
const db = new DatabaseSync(dbPath, { readOnly: true });
const baseId = process.argv[2];

const rows = db
  .prepare(
    `select substr(doc_id,1,8) as doc,
            count(*) as chunks,
            sum(case when embedding is not null then 1 else 0 end) as with_emb,
            group_concat(distinct embedding_model) as model
     from chunk where base_id = ? group by doc_id order by doc_id`
  )
  .all(baseId);
for (const r of rows) console.log(`${r.doc}\tchunks=${r.chunks}\tembedded=${r.with_emb}\tmodel=${r.model}`);

const total = db
  .prepare('select count(*) c, sum(case when embedding is not null then 1 else 0 end) e from chunk where base_id = ?')
  .get(baseId);
console.log(`TOTAL chunks=${total.c} embedded=${total.e}`);

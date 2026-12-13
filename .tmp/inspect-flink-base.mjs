import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

const p = path.join(os.homedir(), '.dsh', 'storages', 'knowledge.json');
const j = JSON.parse(fs.readFileSync(p, 'utf8'));

const want = ['4f3264c4-6c75-4c15-976a-b7e664a87831', '0ff1f68a-bf94-4a99-ac65-13249f6211a7', 'ae7eb61c-b44d-450c-97ed-34472391d39a'];
const found = [];
(function walk(o, d = 0) {
  if (!o || typeof o !== 'object' || d > 8) return;
  if (Array.isArray(o)) { o.forEach((x) => walk(x, d + 1)); return; }
  if (want.includes(o.id)) found.push(o);
  for (const v of Object.values(o)) walk(v, d + 1);
})(j);

for (const b of found) {
  console.log('=== base', b.id, b.name);
  const shallow = {};
  for (const [k, v] of Object.entries(b)) {
    if (v === null || typeof v !== 'object') shallow[k] = v;
    else if (Array.isArray(v)) shallow[k] = `[array ${v.length}]`;
    else shallow[k] = `{object keys: ${Object.keys(v).slice(0, 12).join(',')}}`;
  }
  console.log(JSON.stringify(shallow, null, 2));

  // dirs / docs sample
  const dirs = b.directories || {};
  const dirVals = Array.isArray(dirs) ? dirs : Object.values(dirs);
  console.log('directories:', JSON.stringify(dirVals.slice(0, 3), null, 2)?.slice(0, 2000));
  const docs = b.documents || {};
  const docVals = Array.isArray(docs) ? docs : Object.values(docs);
  console.log('doc sample:', JSON.stringify(docVals[0], null, 2)?.slice(0, 2500));
}

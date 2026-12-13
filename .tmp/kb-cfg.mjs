import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

const p = path.join(os.homedir(), '.dsh', 'storages', 'knowledge.json');
const j = JSON.parse(fs.readFileSync(p, 'utf8'));
const baseId = '0ff1f68a-bf94-4a99-ac65-13249f6211a7';

const pick = (o, keys) => Object.fromEntries(keys.filter((k) => k in o).map((k) => [k, o[k]]));
const cfgKeys = Object.keys(j.config || {});
console.log('顶层键:', Object.keys(j).join(', '));
console.log('config 键:', cfgKeys.join(', '));
const cfg = j.config || {};
console.log('\n检索/分块/嵌入相关配置:');
for (const k of cfgKeys) {
  if (/embed|chunk|search|rerank|mode|topk|threshold|overlap|divers|maxscan|token/i.test(k)) {
    console.log(`  ${k} = ${JSON.stringify(cfg[k])}`);
  }
}

const bases = j.bases || {};
const b = bases[baseId];
if (b) {
  console.log('\n本库配置:');
  console.log(JSON.stringify(pick(b, Object.keys(b).filter((k) => !/documents/i.test(k))), null, 2).slice(0, 2000));
  const docs = b.documents ? Object.values(b.documents) : [];
  console.log('\n文档数:', docs.length);
}

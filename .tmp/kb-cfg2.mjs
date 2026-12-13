import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

const p = path.join(os.homedir(), '.dsh', 'storages', 'knowledge.json');
const j = JSON.parse(fs.readFileSync(p, 'utf8'));

function walk(obj, prefix = '', depth = 0, out = []) {
  if (depth > 3 || obj === null || typeof obj !== 'object') return out;
  for (const [k, v] of Object.entries(obj)) {
    if (v && typeof v === 'object' && !Array.isArray(v)) {
      walk(v, prefix ? `${prefix}.${k}` : k, depth + 1, out);
    } else if (/embed|chunk|search|rerank|topk|threshold|overlap|divers|maxscan|token|dimension/i.test(k)) {
      out.push([prefix ? `${prefix}.${k}` : k, v]);
    }
  }
  return out;
}
const rows = walk(j);
console.log('命中配置项:', rows.length);
for (const [k, v] of rows.slice(0, 40)) console.log(`  ${k} = ${JSON.stringify(v).slice(0, 120)}`);

// 找 base 的配置
const findBase = (obj, depth = 0) => {
  if (!obj || typeof obj !== 'object' || depth > 4) return null;
  for (const [k, v] of Object.entries(obj)) {
    if (v && typeof v === 'object') {
      if (v.id === '0ff1f68a-bf94-4a99-ac65-13249f6211a7') return v;
      const r = findBase(v, depth + 1);
      if (r) return r;
    }
  }
  return null;
};
const b = findBase(j);
if (b) {
  const shallow = {};
  for (const [k, v] of Object.entries(b)) {
    if (typeof v !== 'object') shallow[k] = v;
    else if (k !== 'documents' && k !== 'directories') shallow[k] = Array.isArray(v) ? `[${v.length}]` : '{…}';
  }
  console.log('\n本库字段:', JSON.stringify(shallow, null, 2).slice(0, 1500));
  const d = b.documents && Object.values(b.documents)[0];
  if (d) console.log('\n单文档字符/块:', d.charCount, d.chunkCount, 'tokens:', d.tokenCount);
}

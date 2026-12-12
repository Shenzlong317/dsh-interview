import { DatabaseSync } from 'node:sqlite';
import os from 'node:os';
import path from 'node:path';

const dbPath = path.join(os.homedir(), '.dsh', 'storages', 'knowledge-chunks.sqlite');
const db = new DatabaseSync(dbPath, { readOnly: true });
const baseId = process.argv[2];

const rows = db.prepare('select heading, text from chunk where base_id = ?').all(baseId);
const classify = (h) => {
  if (!h) return '无 heading';
  if (h.includes('一句话总览')) return '总览';
  if (h.includes('知识地图')) return '地图';
  if (h.includes('自测清单')) return '自测清单';
  if (h.includes('我的笔记')) return '我的笔记';
  if (h.includes('关联文档')) return '关联文档';
  return '答案块';
};
const bucket = new Map();
for (const r of rows) {
  const k = classify(r.heading);
  const b = bucket.get(k) ?? { chunks: 0, chars: 0 };
  b.chunks += 1;
  b.chars += [...r.text].length;
  bucket.set(k, b);
}
const totalChars = rows.reduce((s, r) => s + [...r.text].length, 0);
console.log('分类\t块数\t字符\t字符占比');
for (const [k, b] of [...bucket.entries()].sort((a, b) => b[1].chars - a[1].chars)) {
  console.log(`${k}\t${b.chunks}\t${b.chars}\t${((b.chars / totalChars) * 100).toFixed(1)}%`);
}
console.log(`合计\t${rows.length}\t${totalChars}`);
const structural = [...bucket.entries()].filter(([k]) => k !== '答案块').reduce((s, [, b]) => s + b.chars, 0);
console.log(`结构块字符占比: ${((structural / totalChars) * 100).toFixed(1)}%`);

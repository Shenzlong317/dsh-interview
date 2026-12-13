import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

const p = path.join(os.homedir(), '.dsh', 'storages', 'knowledge.json');
const j = JSON.parse(fs.readFileSync(p, 'utf8'));
console.log('top keys:', Object.keys(j));
for (const [k, v] of Object.entries(j)) {
  const t = Array.isArray(v) ? `array(${v.length})` : typeof v;
  console.log(`- ${k}: ${t}${v && typeof v === 'object' && !Array.isArray(v) ? ' keys=' + Object.keys(v).slice(0, 15).join(',') : ''}`);
}

// find any object mentioning chunk settings
const hits = [];
(function walk(o, pth = '') {
  if (!o || typeof o !== 'object') return;
  if (Array.isArray(o)) return;
  const keys = Object.keys(o);
  if (keys.some((k) => /chunkSize|overlap|searchMode|topK|vectorWeight|embeddingModel|rerankModel/i.test(k))) hits.push([pth, o]);
  for (const [k, v] of Object.entries(o)) walk(v, pth ? `${pth}.${k}` : k);
})(j);
console.log('\nconfig-ish objects:', hits.length);
for (const [pth, o] of hits.slice(0, 6)) {
  const s = {};
  for (const [k, v] of Object.entries(o)) if (v === null || typeof v !== 'object') s[k] = v;
  console.log(pth, JSON.stringify(s).slice(0, 900));
}

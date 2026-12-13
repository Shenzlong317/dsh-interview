import fs from 'node:fs';

const p = 'D:\\AIcode\\deepseek_harness\\dsh-interview\\02-引擎与组件\\Flink实时计算\\[必背] 11-01 Flink核心原理与高频面试.md';
const txt = fs.readFileSync(p, 'utf8');
const lines = txt.split(/\r?\n/);
const fail = (m) => { console.log('FAIL:', m); process.exitCode = 1; };

// 1 H1
const h1 = lines.find((l) => l.startsWith('# '));
const base = p.split('\\').pop().replace(/\.md$/, '');
console.log('H1:', h1);
if (h1 !== `# ${base}`) fail('H1 != filename');

// 2 section order
const secs = lines.filter((l) => /^## /.test(l));
console.log('sections:', secs.join(' | '));
const want = ['## 📌 一句话总览', '## 🗺️ 知识地图', '## 📖 核心内容', '## ✅ 自测清单', '## 📝 我的笔记', '## 🔗 关联文档'];
if (JSON.stringify(secs) !== JSON.stringify(want)) fail('section order mismatch');

// 3 core content items
const items = lines.filter((l) => /^### /.test(l));
console.log('core items:', items.length);
const nums = items.map((l) => {
  const m = l.match(/^### (🔴|🟡|⚪) (?:必背|熟悉|了解) (\d+)：/);
  if (!m) fail('bad heading: ' + l);
  return Number(m[2]);
});
if (nums.some((n, i) => n !== i + 1)) fail('numbering not continuous: ' + nums.join(','));

// 4 map leaves
const mapBlock = txt.split('## 🗺️ 知识地图')[1].split('## 📖 核心内容')[0];
const leafLines = mapBlock.split('\n').filter((l) => /（(必背|熟悉|了解)）/.test(l));
console.log('map leaves:', leafLines.length);
if (leafLines.length !== items.length) fail('map leaves != core items');

// 5 list rows
const tableRows = lines.filter((l) => /^\| \d+ \|/.test(l));
console.log('list rows:', tableRows.length);
if (tableRows.length !== items.length) fail('list rows != core items');
const cols = lines.find((l) => l.startsWith('| # |'));
console.log('header:', cols);
if (cols !== '| # | 问题 | 优先级 | 状态 | 最近复习 | 卡在哪 |') fail('header mismatch');
// every row 6 cells
for (const r of tableRows) {
  const c = r.split('|').slice(1, -1).map((x) => x.trim());
  if (c.length !== 6) fail('row cell count ' + r);
  if (!/^[⬜🟨✅]$/.test(c[3])) fail('status symbol ' + r);
}
// 6 五要素
for (const need of ['> 进度：0/19（✅ 0 / 🟨 0 / ⬜ 19）｜ 最近复习：— ｜ 待攻克：0', '> 状态：⬜ 不会 / 🟨 模糊 / ✅ 能讲', '① 复习方法', '② 今天该复习什么', '③ 第二轮不要重置', '④ 错题本', '⑤ 让 Agent 代统计']) {
  if (!txt.includes(need)) fail('missing ' + need);
}
// 7 notes
const notes = txt.split('## 📝 我的笔记')[1].split('## 🔗 关联文档')[0];
const dates = notes.match(/#### \d{4}-\d{2}-\d{2} · /g) || [];
console.log('note dated sections:', dates.length);
if (dates.length < 2 || dates.length > 4) fail('notes dated section count');
if (!notes.includes('**面试回顾**') || !notes.includes('**关联对比**')) fail('notes fixed items');
if (notes.includes('YYYY-MM-DD')) fail('placeholder date');
if ((notes.match(/____/g) || []).length < 5) fail('too few blanks');
// 8 tags & trailing
if (/\*\*【/.test(txt)) { /* labels are **【x】** format, fine */ }
for (const lab of ['【一句话答案】', '【展开讲解】', '【面试追问链】', '【核心结论】']) {
  console.log(lab, (txt.split(lab).length - 1));
}
if (/内容由 ?AI|本文档由 ?AI|署名/.test(txt)) fail('signature');
console.log('lines:', lines.length, 'chars:', txt.length);
console.log(process.exitCode ? 'RESULT: FAIL' : 'RESULT: PASS');

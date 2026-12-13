import fs from 'node:fs';

const p = process.argv[2];
if (!p) { console.log('usage: node check-v4-doc.mjs <path>'); process.exit(2); }
const txt = fs.readFileSync(p, 'utf8');
const lines = txt.split(/\r?\n/);
const fail = (m) => { console.log('FAIL:', m); process.exitCode = 1; };

const h1 = lines.find((l) => l.startsWith('# '));
const base = p.split('\\').pop().replace(/\.md$/, '');
console.log('H1:', h1);
if (h1 !== `# ${base}`) fail('H1 != filename');

const secs = lines.filter((l) => /^## /.test(l));
const want = ['## 📌 一句话总览', '## 🗺️ 知识地图', '## 📖 核心内容', '## ✅ 自测清单', '## 📝 我的笔记', '## 🔗 关联文档'];
if (JSON.stringify(secs) !== JSON.stringify(want)) fail('section order: ' + secs.join(' | '));

const items = lines.filter((l) => /^### /.test(l));
const nums = items.map((l) => {
  const m = l.match(/^### (🔴|🟡|⚪) (?:必背|熟悉|了解) (\d+)：/);
  if (!m) fail('bad heading: ' + l);
  return Number(m[2]);
});
if (nums.some((n, i) => n !== i + 1)) fail('numbering: ' + nums.join(','));
console.log('core items:', items.length, '| priority:', items.map((l) => l.slice(4, 6)).join(''));

const mapBlock = txt.split('## 🗺️ 知识地图')[1].split('## 📖 核心内容')[0];
const leaves = mapBlock.split('\n').filter((l) => /（(必背|熟悉|了解)）/.test(l));
console.log('map leaves:', leaves.length);
if (leaves.length !== items.length) fail('map leaves != items');

const rows = lines.filter((l) => /^\| \d+ \|/.test(l));
console.log('list rows:', rows.length);
if (rows.length !== items.length) fail('rows != items');
const header = lines.find((l) => l.startsWith('| # |'));
if (header !== '| # | 问题 | 优先级 | 状态 | 最近复习 | 卡在哪 |') fail('header: ' + header);
for (const r of rows) {
  const c = r.split('|').slice(1, -1).map((x) => x.trim());
  if (c.length !== 6) fail('cells ' + r);
  if (!/^[⬜🟨✅]$/.test(c[3])) fail('status ' + r);
}
const n = items.length;
const snap = `> 进度：0/${n}（✅ 0 / 🟨 0 / ⬜ ${n}）｜ 最近复习：— ｜ 待攻克：0`;
if (!txt.includes(snap)) fail('snapshot line: ' + snap);
for (const need of ['> 状态：⬜ 不会 / 🟨 模糊 / ✅ 能讲', '① 复习方法', '② 今天该复习什么', '③ 第二轮不要重置', '④ 错题本', '⑤ 让 Agent 代统计']) {
  if (!txt.includes(need)) fail('missing ' + need);
}
const notes = txt.split('## 📝 我的笔记')[1].split('## 🔗 关联文档')[0];
const dates = notes.match(/#### \d{4}-\d{2}-\d{2} · /g) || [];
console.log('note dated sections:', dates.length);
if (dates.length < 2 || dates.length > 4) fail('note section count');
if (!notes.includes('**面试回顾**') || !notes.includes('**关联对比**')) fail('fixed note items');
if (notes.includes('YYYY-MM-DD')) fail('placeholder date');
if ((notes.match(/____/g) || []).length < 5) fail('too few blanks');
if (/内容由 ?AI|署名/.test(txt)) fail('signature');
if (/^\| # \|.*\|.*\|.*\|.*\|.*\|.*\|/m.test(txt)) { /* ok */ }
if (/\]\(|^- \[ \] /m.test(txt)) fail('checkbox/link syntax in table');
console.log('lines:', lines.length, 'chars:', txt.length);
console.log(process.exitCode ? 'RESULT: FAIL' : 'RESULT: PASS');

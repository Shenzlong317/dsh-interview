// 检索参数扫描：不改文档、不改分块，只动检索侧开关注入
// 用法: node tools/retrieval-sweep.mjs
const BASE = 'http://127.0.0.1:3080/knowledge';
const BASE_ID = '0ff1f68a-bf94-4a99-ac65-13249f6211a7';

// 期望块：doc 短 id + chunk idx
const CASES = [
  { id: 'Q1', kind: '换说法', query: '分区数据丢了以后，怎么做到不用存多份副本也能恢复', doc: '45765764', idx: 4 },
  { id: 'Q2', kind: '换说法', query: '提交任务的时候它到底跑在客户端那台机器上还是集群里，两种怎么取舍', doc: 'fe59025a', idx: 3 },
  { id: 'Q3', kind: '换说法', query: '分组求和的两种写法，哪个会先在本分区把相同 key 合并再落盘，为什么更快', doc: 'cbbba6f0', idx: 9 },
  { id: 'Q4', kind: '换说法', query: '任务跑着跑着内存爆掉，一般有哪几类原因造成', doc: '45765764', idx: 12 },
  { id: 'Q5', kind: '换说法', query: '一段代码提交到集群以后会被拆成哪几个层级去执行', doc: 'fe59025a', idx: 13 },
  { id: 'Q6', kind: '换说法', query: '跟上一代离线批处理框架相比，它的速度优势主要来自哪几点', doc: 'fe59025a', idx: 2 },
  { id: 'Q7', kind: '换说法', query: '父分区的数据流到子分区是一对一还是一对多，这会影响作业怎么切分执行', doc: '45765764', idx: 8 },
  { id: 'Q8', kind: '换说法', query: '往数据库写数的时候为什么别一条条建连接，应该怎么改成一批一批写', doc: 'cbbba6f0', idx: 11 },
  { id: 'Q9', kind: '换说法', query: '内存放不下的时候缓存数据会怎样处理，几种存法有什么区别', doc: '45765764', idx: 14 },
  { id: 'Q10', kind: '换说法', query: '任务下发到哪台机器上，会优先把计算放到数据所在的那台节点吗', doc: 'fe59025a', idx: 14 },
  // 原题面：教练模式真正会出现的问法（清单块含同样的字面，最容易被抢位）
  { id: 'R1', kind: '原题面', query: '能深入聊聊 Spark RDD 的容错机制是怎么做的吗？', doc: '45765764', idx: 4 },
  { id: 'R2', kind: '原题面', query: 'Spark OOM的场景有哪些', doc: '45765764', idx: 12 },
  { id: 'R3', kind: '原题面', query: '能简述一下 Spark 中的宽窄依赖吗？它们是怎么影响作业执行的？', doc: '45765764', idx: 8 },
];

const NOISE = /自测清单|我的笔记|知识地图|一句话总览/;

async function getConfig() {
  return (await (await fetch(`${BASE}/config`)).json()).value;
}
async function putConfig(patch) {
  await fetch(`${BASE}/config`, { method: 'PUT', headers: { 'content-type': 'application/json' }, body: JSON.stringify(patch) });
}

async function runOnce({ topK, threshold, label }) {
  const rows = [];
  for (const c of CASES) {
    const res = await fetch(`${BASE}/search`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ query: c.query, baseId: BASE_ID, mode: 'hybrid', topK, threshold }),
    });
    const j = await res.json();
    const hits = (j.value?.hits ?? []).map((h) => ({ doc: (h.docId ?? '').slice(0, 8), idx: h.index, heading: h.heading ?? '' }));
    const pos = hits.findIndex((h) => h.doc === c.doc && h.idx === c.idx);
    rows.push({ id: c.id, kind: c.kind, rank: pos >= 0 ? pos + 1 : null, noise: hits.filter((h) => NOISE.test(h.heading)).length, n: hits.length });
  }
  const hit = rows.filter((r) => r.rank).length;
  const mrr = rows.reduce((s, r) => s + (r.rank ? 1 / r.rank : 0), 0) / rows.length;
  const change = rows.filter((r) => r.kind === '换说法');
  const orig = rows.filter((r) => r.kind === '原题面');
  const noise = rows.reduce((s, r) => s + r.noise, 0) / rows.reduce((s, r) => s + r.n, 0);
  return {
    label,
    hitAll: `${hit}/${rows.length}`,
    hitChange: `${change.filter((r) => r.rank).length}/${change.length}`,
    hitOrig: `${orig.filter((r) => r.rank).length}/${orig.length}`,
    mrr: mrr.toFixed(3),
    noiseShare: (noise * 100).toFixed(0) + '%',
    detail: rows.map((r) => `${r.id}:${r.rank ?? '-'}`).join(' '),
  };
}

const original = await getConfig();
const results = [];
try {
  for (const topK of [5, 6, 8]) results.push(await runOnce({ topK, threshold: 0, label: `topK=${topK} thr=0 mmr=0` }));
  results.push(await runOnce({ topK: 8, threshold: 0.5, label: 'topK=8 thr=0.5' }));
  results.push(await runOnce({ topK: 8, threshold: 0.8, label: 'topK=8 thr=0.8' }));
  await putConfig({ mmrDiversity: 0.4 });
  results.push(await runOnce({ topK: 8, threshold: 0, label: 'topK=8 mmr=0.4' }));
  await putConfig({ mmrDiversity: 0 });
} finally {
  await putConfig({
    mmrDiversity: original.mmrDiversity,
    rrfVectorWeight: original.rrfVectorWeight,
    topK: original.topK,
    similarityThreshold: original.similarityThreshold,
  });
}

console.log('label\thit(总)\t换说法\t原题面\tMRR\t噪声占比\tdetail');
for (const r of results) console.log(`${r.label}\t${r.hitAll}\t${r.hitChange}\t${r.hitOrig}\t${r.mrr}\t${r.noiseShare}\t${r.detail}`);
console.log('\nrestored:', JSON.stringify({ topK: original.topK, mmr: original.mmrDiversity, thr: original.similarityThreshold, rrf: original.rrfVectorWeight }));

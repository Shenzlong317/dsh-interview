// 重排开启后的阈值/ topK 扫描（只改请求参数，不改配置）
const BASE = 'http://127.0.0.1:3080/knowledge';
const BASE_ID = '0ff1f68a-bf94-4a99-ac65-13249f6211a7';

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
  { id: 'R1', kind: '原题面', query: '能深入聊聊 Spark RDD 的容错机制是怎么做的吗？', doc: '45765764', idx: 4 },
  { id: 'R2', kind: '原题面', query: 'Spark OOM的场景有哪些', doc: '45765764', idx: 12 },
  { id: 'R3', kind: '原题面', query: '简述一下 Spark 中的宽窄依赖吗？它们是怎么影响作业执行的？', doc: '45765764', idx: 8 },
];

const NOISE = /自测清单|我的笔记|知识地图|一句话总览|关联文档/;

async function run({ topK, threshold }) {
  const rows = [];
  let ms = 0;
  for (const c of CASES) {
    const res = await fetch(`${BASE}/search`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ query: c.query, baseId: BASE_ID, mode: 'hybrid', topK, threshold }),
    });
    const j = await res.json();
    const v = j.value;
    ms += v?.elapsedMs ?? 0;
    const hits = (v?.hits ?? []).map((h) => ({ doc: (h.docId ?? '').slice(0, 8), idx: h.index, heading: h.heading ?? '' }));
    const pos = hits.findIndex((h) => h.doc === c.doc && h.idx === c.idx);
    rows.push({ id: c.id, kind: c.kind, rank: pos >= 0 ? pos + 1 : null, noise: hits.filter((h) => NOISE.test(h.heading)).length, n: hits.length });
  }
  const hit = rows.filter((r) => r.rank).length;
  const mrr = rows.reduce((s, r) => s + (r.rank ? 1 / r.rank : 0), 0) / rows.length;
  const change = rows.filter((r) => r.kind === '换说法');
  const orig = rows.filter((r) => r.kind === '原题面');
  const noise = rows.reduce((s, r) => s + r.noise, 0) / Math.max(1, rows.reduce((s, r) => s + r.n, 0));
  return {
    topK,
    threshold,
    hitAll: `${hit}/${rows.length}`,
    hitChange: `${change.filter((r) => r.rank).length}/${change.length}`,
    hitOrig: `${orig.filter((r) => r.rank).length}/${orig.length}`,
    mrr: mrr.toFixed(3),
    noise: (noise * 100).toFixed(0) + '%',
    avgMs: Math.round(ms / CASES.length),
    detail: rows.map((r) => `${r.id}:${r.rank ?? '-'}`).join(' '),
  };
}

const out = [];
// 先确保走混合检索（重排 + 向量），再扫阈值
await fetch(`${BASE}/config`, {
  method: 'PUT',
  headers: { 'content-type': 'application/json' },
  body: JSON.stringify({ searchMode: 'hybrid' }),
});
const combos = [
  { topK: 8, threshold: 0 },
  { topK: 6, threshold: 0 },
];
// 有重排时再加：{ topK: 6, threshold: 0.3 } / { topK: 6, threshold: 0.5 }
for (const { topK, threshold } of combos) out.push(await run({ topK, threshold }));
console.log('topK\tthr\thit总\t换说法\t原题面\tMRR\t噪声\t均耗时\t明细');
for (const r of out) console.log(`${r.topK}\t${r.threshold}\t${r.hitAll}\t${r.hitChange}\t${r.hitOrig}\t${r.mrr}\t${r.noise}\t${r.avgMs}ms\t${r.detail}`);

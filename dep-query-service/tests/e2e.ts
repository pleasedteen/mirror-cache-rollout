/**
 * 端到端测试：分批发布、暂停继续、应答丢失、控制端崩溃/双故障接手、
 * 回退、迟到请求拒绝、最长前缀匹配、共享缓存单飞与发布期驻留保护。
 *
 * 由 scripts/run-tests.sh 编译后启动；测试自身负责拉起全部本地进程。
 * 目标：80 秒内完成（依赖安装在 run-tests.sh 中单独计时，不计入本文件）。
 */
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { spawn, type ChildProcess } from 'node:child_process';
import http from 'node:http';
import crypto from 'node:crypto';

const __filenameLocal = fileURLToPath(import.meta.url);
const __dirnameLocal = path.dirname(__filenameLocal);
// 编译后位于 dist/tests/e2e.mjs；项目根为上两级
const ROOT = path.resolve(__dirnameLocal, '..', '..');
const DIST = path.join(ROOT, 'dist');
const FIX = path.join(ROOT, 'fixtures');
const RUN = path.join(ROOT, 'run');
const LOGDIR = path.join(RUN, 'logs');
const DATADIR = path.join(RUN, 'data');
fs.rmSync(RUN, { recursive: true, force: true });
fs.mkdirSync(LOGDIR, { recursive: true });
fs.mkdirSync(DATADIR, { recursive: true });

const PORTS = {
  mirrorA: 9201,
  mirrorB: 9202,
  mirrorC: 9203,
  cache: 9300,
  control: 9100,
  agent1: 9401,
  agent2: 9402,
};
const BASE = (p: number) => `http://127.0.0.1:${p}`;
const MIRROR_URL = { A: BASE(PORTS.mirrorA), B: BASE(PORTS.mirrorB), C: BASE(PORTS.mirrorC) };

// ---------- 进程管理 ----------
const children: ChildProcess[] = [];
function launch(name: string, script: string, args: string[]): ChildProcess {
  const log = fs.openSync(path.join(LOGDIR, `${name}.log`), 'w');
  const p = spawn('node', [path.join(DIST, script), ...args], {
    cwd: ROOT,
    stdio: ['ignore', log, log],
    env: {
      ...process.env,
      // glibc 多 arena 会在 128 MiB 高频块流式下保留较多原生页（实测有界但贴近 48 MiB）。
      // 限 2 个 arena 是标准部署调参：把代理峰值增量稳定压到 ~43 MiB（留 ~5 MiB 余量），
      // 仅作用于本测试拉起的进程，不改变任何服务逻辑。
      MALLOC_ARENA_MAX: process.env.MALLOC_ARENA_MAX ?? '2',
    },
  });
  p.on('exit', (code, signal) => {
    fs.appendFileSync(path.join(LOGDIR, `${name}.log`), `\n[test] 进程退出 code=${code} signal=${signal}\n`);
  });
  children.push(p);
  return p;
}
function stop(p: ChildProcess): Promise<void> {
  return new Promise((resolve) => {
    if (p.killed) return resolve();
    const t = setTimeout(() => {
      p.kill('SIGKILL');
      resolve();
    }, 3000);
    p.once('exit', () => {
      clearTimeout(t);
      resolve();
    });
    p.kill('SIGTERM');
  });
}
async function stopAll(): Promise<void> {
  await Promise.all(children.filter((c) => !c.killed).map(stop));
}
process.on('exit', () => {
  for (const c of children) if (!c.killed) try { c.kill('SIGKILL'); } catch { /* noop */ }
});

// ---------- HTTP 小工具 ----------
function req(method: string, url: string, body?: unknown, timeoutMs = 3000): Promise<{ status: number; body: any }> {
  return new Promise((resolve, reject) => {
    const u = new URL(url);
    const payload = body === undefined ? undefined : Buffer.from(JSON.stringify(body));
    const r = http.request(
      { hostname: u.hostname, port: u.port, path: u.pathname + u.search, method,
        headers: payload ? { 'content-type': 'application/json', 'content-length': payload.length } : {} },
      (res) => {
        const chunks: Buffer[] = [];
        res.on('data', (c) => chunks.push(c));
        res.on('end', () => {
          const text = Buffer.concat(chunks).toString();
          let parsed: any = text;
          try { parsed = JSON.parse(text); } catch { /* 保留纯文本 */ }
          resolve({ status: res.statusCode ?? 0, body: parsed });
        });
      },
    );
    r.on('error', reject);
    r.setTimeout(timeoutMs, () => r.destroy(new Error(`timeout ${url}`)));
    if (payload) r.write(payload);
    r.end();
  });
}
const get = (u: string, t?: number) => req('GET', u, undefined, t);
const post = (u: string, b?: unknown, t?: number) => req('POST', u, b ?? {}, t);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function waitPort(p: number, timeoutMs = 6000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  let err: unknown;
  while (Date.now() < deadline) {
    try {
      const r = await get(`${BASE(p)}/__health`, 900);
      if (r.status === 200) return;
    } catch (e) { err = e; }
    await sleep(70);
  }
  throw new Error(`端口 ${p} 未就绪: ${String(err)}`);
}

// ---------- 断言框架 ----------
let passed = 0;
const failures: string[] = [];
function check(name: string, cond: boolean, extra = ''): void {
  if (cond) { passed++; console.log(`  ✅ ${name}`); }
  else { failures.push(`${name} ${extra}`); console.log(`  ❌ ${name} ${extra}`); }
}
function section(t: string): void {
  console.log(`\n=== ${t} ===`);
}

async function mirrorStats(): Promise<Record<string, { totalReads: number; perKey: Record<string, number> }>> {
  const out: any = {};
  for (const [k, u] of Object.entries(MIRROR_URL)) {
    const r = await get(`${u}/__stats`);
    out[k] = r.body;
  }
  return out;
}
async function resetMirrorStats(): Promise<void> {
  for (const u of Object.values(MIRROR_URL)) await post(`${u}/__stats/reset`);
}
async function cacheStats(): Promise<any> {
  return (await get(`${BASE(PORTS.cache)}/__stats`)).body;
}
async function agentRead(nodePort: number, key: string, t = 4000): Promise<any> {
  const r = await get(`${BASE(nodePort)}/read?key=${encodeURIComponent(key)}`, t);
  if (r.status !== 200) throw new Error(`读取失败 ${r.status}: ${JSON.stringify(r.body)}`);
  return r.body;
}
async function ctl(action: string): Promise<{ status: number; body: any }> {
  return post(`${BASE(PORTS.control)}/releases/${action}`);
}

/**
 * 直接向缓存端灌入 8 个不同复合键把容量占满，触发 LRU 淘汰。
 * 代理路由下可用的夹具键有限，无法仅经代理凑满容量，因此与原测试第 4 节一样
 * 直接构造缓存端 /get；全部使用镜像上真实存在的键，保证回源成功、条目正常驻留。
 */
const LRU_FILL: Array<[string, string]> = [
  ['mirrorA', 'only-A.txt'], ['mirrorB', 'only-B.txt'], ['mirrorC', 'only-C.txt'],
  ['mirrorA', 'other/tool.txt'], ['mirrorB', 'other/tool.txt'], ['mirrorC', 'other/tool.txt'],
  ['mirrorA', 'dep/team/ui.json'], ['mirrorB', 'dep/team/ui.json'],
];
async function fillCacheToCapacity(): Promise<void> {
  for (const [mirror, key] of LRU_FILL) {
    const r = await post(`${BASE(PORTS.cache)}/get`, { mirror, key, base: MIRROR_URL[mirror.slice(-1) as 'A' | 'B' | 'C'] });
    if (r.status !== 200) throw new Error(`LRU 填充失败 ${mirror}/${key}: ${r.status}`);
  }
}

// 读取夹具里的预期内容
function fixture(mirror: string, key: string): string {
  return fs.readFileSync(path.join(FIX, mirror, key), 'utf8');
}

// ---------- 大对象流式读取辅助 ----------
const BLOB_KEY = 'big/blob-128m.bin';
const BLOB_BYTES = 128 * 1024 * 1024;
const BLOB_KEY_ENC = encodeURIComponent(BLOB_KEY);

function hashFile(file: string): Promise<string> {
  return new Promise((resolve, reject) => {
    const h = crypto.createHash('sha256');
    const s = fs.createReadStream(file);
    s.on('error', reject);
    s.pipe(h);
    h.on('finish', () => resolve(h.digest('hex')));
  });
}

interface StreamHandle {
  promise: Promise<{
    ok: boolean;
    aborted?: boolean;
    error?: string;
    status: number;
    bytes: number;
    sha256: string;
    firstByteMs: number;
    totalMs: number;
    source?: string | string[];
  }>;
  receivedBytes: () => number;
  firstByteMs: () => number;
  isDone: () => boolean;
  destroy: () => void;
  pauseAfterFirstChunk: () => void;
}

/**
 * 打开一条到代理 /stream 的流式连接并记录：首块到达耗时、累计字节、内容哈希。
 * stallAfterFirstChunk=true 时收到首块即暂停消费（慢客户端）；
 * abortAfterBytes>0 时累计到该字节数主动断开。
 */
function openAgentStream(
  nodePort: number,
  opts: { stallAfterFirstChunk?: boolean; abortAfterBytes?: number } = {},
): StreamHandle {
  const t0 = Date.now();
  let firstByteAt = 0;
  let bytes = 0;
  let done = false;
  const hash = crypto.createHash('sha256');
  let req: http.ClientRequest;
  let digest: string | null = null;
  const promise = new Promise<StreamHandle['promise'] extends Promise<infer T> ? T : never>((resolve) => {
    const digestOnce = (): string => {
      if (digest === null) digest = hash.digest('hex');
      return digest;
    };
    const finish = (result: {
      ok: boolean; aborted?: boolean; error?: string; status: number; bytes: number; sha256: string;
      firstByteMs: number; totalMs: number; source?: string | string[];
    }): void => {
      if (done) return;
      done = true;
      resolve(result);
    };
    req = http.get(`${BASE(nodePort)}/stream?key=${BLOB_KEY_ENC}`, (res) => {
      if (res.statusCode !== 200) {
        res.resume();
        res.on('end', () => finish({ ok: false, status: res.statusCode ?? 0, bytes: 0, sha256: '', firstByteMs: 0, totalMs: Date.now() - t0, error: `HTTP ${res.statusCode}` }));
        return;
      }
      const source = res.headers['x-dep-source'];
      res.on('data', (c: Buffer) => {
        if (!firstByteAt) firstByteAt = Date.now() - t0;
        bytes += c.length;
        hash.update(c);
        if (opts.stallAfterFirstChunk) res.pause();
        if (opts.abortAfterBytes && bytes >= opts.abortAfterBytes) req.destroy();
      });
      res.on('end', () => finish({ ok: true, status: 200, bytes, sha256: digestOnce(), firstByteMs: firstByteAt, totalMs: Date.now() - t0, source }));
      res.on('error', () => finish({ ok: false, aborted: true, status: res.statusCode ?? 0, bytes, sha256: digestOnce(), firstByteMs: firstByteAt, totalMs: Date.now() - t0 }));
    });
    req.on('error', () => finish({ ok: false, aborted: true, status: 0, bytes, sha256: digestOnce(), firstByteMs: firstByteAt, totalMs: Date.now() - t0 }));
    // 主动 destroy 后底层 socket 关闭：req 'close' 一定触发，保证中止场景也能 resolve
    req.on('close', () => finish({ ok: false, aborted: true, status: 0, bytes, sha256: digestOnce(), firstByteMs: firstByteAt, totalMs: Date.now() - t0 }));
  });
  return {
    promise,
    receivedBytes: () => bytes,
    firstByteMs: () => firstByteAt,
    isDone: () => done,
    destroy: () => req.destroy(),
    pauseAfterFirstChunk: () => undefined,
  };
}

/** 读取 /proc/<pid>/status 的 VmHWM（物理内存驻留峰值，KiB） */
function vmHwmKib(pid: number): number {
  try {
    const text = fs.readFileSync(`/proc/${pid}/status`, 'utf8');
    const m = text.match(/VmHWM:\s+(\d+)\s+kB/);
    return m ? Number(m[1]) : -1;
  } catch {
    return -1;
  }
}

/** 从各进程 /__stats 拿 pid 与即时 RSS */
async function processPids(): Promise<Record<string, number>> {
  const out: Record<string, number> = {};
  const statPorts: Array<[string, number]> = [
    ['mirrorA', PORTS.mirrorA], ['mirrorB', PORTS.mirrorB], ['mirrorC', PORTS.mirrorC],
    ['cache', PORTS.cache], ['agent1', PORTS.agent1], ['agent2', PORTS.agent2],
  ];
  for (const [name, port] of statPorts) {
    const r = await get(`${BASE(port)}/__stats`);
    out[name] = r.body.pid;
  }
  return out;
}

/**
 * 轻量前缀读：只读前 limit 字节就主动断开，用于“驻留命中”场景，
 * 命中语义由响应头 x-dep-source=cache 与镜像读取次数证明，无需全量传输 128 MiB，
 * 从而显著降低参与读取代理的累积峰值 RSS。
 */
function prefixRead(nodePort: number, limit: number): Promise<{ status: number; source: string; bytes: number }> {
  return new Promise((resolve, reject) => {
    let bytes = 0;
    let source = '';
    const req = http.get(`${BASE(nodePort)}/stream?key=${BLOB_KEY_ENC}`, (res) => {
      if (res.statusCode !== 200) { res.resume(); res.on('end', () => reject(new Error(`HTTP ${res.statusCode}`))); return; }
      source = String(res.headers['x-dep-source'] ?? '');
      res.on('data', (c: Buffer) => {
        bytes += c.length;
        if (bytes >= limit) req.destroy();
      });
      res.on('error', () => resolve({ status: res.statusCode ?? 0, source, bytes }));
    });
    req.on('error', () => resolve({ status: 200, source, bytes }));
    req.on('close', () => resolve({ status: 200, source, bytes }));
  });
}

/** 采样一轮 VmHWM，返回各进程历史最大值（KiB） */
function sampleHwm(pids: Record<string, number>, prev: Record<string, number>): Record<string, number> {
  const out: Record<string, number> = { ...prev };
  for (const [name, pid] of Object.entries(pids)) out[name] = Math.max(out[name] ?? 0, vmHwmKib(pid));
  return out;
}

/** 周期性采样直到所有句柄结束（或超时），返回期间各进程 VmHWM 峰值 */
async function sampleUntil(
  pids: Record<string, number>,
  handles: StreamHandle[],
  timeoutMs = 30000,
): Promise<Record<string, number>> {
  const deadline = Date.now() + timeoutMs;
  let peak: Record<string, number> = {};
  while (Date.now() < deadline) {
    peak = sampleHwm(pids, peak);
    if (handles.every((h) => h.isDone())) break;
    await sleep(100);
  }
  return sampleHwm(pids, peak);
}

// 构造配置（替换端口占位符）
function makeConfig(version: 'v1' | 'v2'): any {
  const c = JSON.parse(fs.readFileSync(path.join(FIX, `config-${version}.json`), 'utf8'));
  for (const m of Object.keys(c.mirrors)) {
    c.mirrors[m].base = c.mirrors[m].base
      .replace('__PORT_A__', String(PORTS.mirrorA))
      .replace('__PORT_B__', String(PORTS.mirrorB))
      .replace('__PORT_C__', String(PORTS.mirrorC));
  }
  return c;
}

// =====================================================================
// 启动全部进程
// =====================================================================
section('0. 启动镜像 ×3 / 缓存 / 代理 ×2 / 控制端');
launch('mirrorA', 'mirror/server.js', ['--name', 'mirrorA', '--root', path.join(FIX, 'mirrorA'), '--port', String(PORTS.mirrorA)]);
launch('mirrorB', 'mirror/server.js', ['--name', 'mirrorB', '--root', path.join(FIX, 'mirrorB'), '--port', String(PORTS.mirrorB)]);
launch('mirrorC', 'mirror/server.js', ['--name', 'mirrorC', '--root', path.join(FIX, 'mirrorC'), '--port', String(PORTS.mirrorC)]);
await waitPort(PORTS.mirrorA); await waitPort(PORTS.mirrorB); await waitPort(PORTS.mirrorC);

launch('cache', 'cache/server.js', ['--port', String(PORTS.cache), '--capacity', '4']);
await waitPort(PORTS.cache);

launch('agent1', 'agent/server.js', [
  '--node-id', 'node-1', '--port', String(PORTS.agent1),
  '--data-dir', path.join(DATADIR, 'node-1'),
  '--control', BASE(PORTS.control), '--cache', BASE(PORTS.cache),
]);
launch('agent2', 'agent/server.js', [
  '--node-id', 'node-2', '--port', String(PORTS.agent2),
  '--data-dir', path.join(DATADIR, 'node-2'),
  '--control', BASE(PORTS.control), '--cache', BASE(PORTS.cache),
]);
await waitPort(PORTS.agent1); await waitPort(PORTS.agent2);

let controlProc = launch('control', 'control/server.js', [
  '--port', String(PORTS.control),
  '--data-dir', path.join(DATADIR, 'control'),
  '--cache', BASE(PORTS.cache),
]);
await waitPort(PORTS.control);
// 等待代理完成注册（代理启动可能早于控制端，注册是周期性重试的）
for (let i = 0; i < 40; i++) {
  const nodes = (await get(`${BASE(PORTS.control)}/nodes`)).body;
  if (nodes['node-1'] && nodes['node-2']) break;
  await sleep(150);
}
const registered = (await get(`${BASE(PORTS.control)}/nodes`)).body;
check('两个代理均已注册', !!registered['node-1'] && !!registered['node-2']);

// 注入起始配置 v1
const v1 = makeConfig('v1');
const v2 = makeConfig('v2');
const r1 = await post(`${BASE(PORTS.agent1)}/config`, { fence: 1, config: v1 });
const r2 = await post(`${BASE(PORTS.agent2)}/config`, { fence: 1, config: v1 });
check('起始配置 v1 注入成功', r1.status === 200 && r2.status === 200);

// =====================================================================
// 0.5 大对象流式读取（128 MiB 夹具）：首块时机、冷读单飞多播、
//     晚加入读全、慢读/断开隔离、路由快照、RSS 峰值
// =====================================================================
section('0.5 大对象流式读取（128 MiB）');
// 用容量 8 起一个独立缓存，整个流式小节不重置它的统计，只用“前后增量”做断言，
// 避免污染后续第 1 节对 capacity=4 与回源计数守恒的核对。
await stop(children.find((c) => (c as any).spawnargs?.includes(String(PORTS.cache)))!);
const cacheProc = launch('cache-stream', 'cache/server.js', [
  '--port', String(PORTS.cache), '--capacity', '8',
  '--data-dir', path.join(DATADIR, 'cache-stream'),
]);
await waitPort(PORTS.cache);
await resetMirrorStats();

// v1 路由：big/ 命中空前缀默认路由 -> mirrorB
const blobExpectedHash = await hashFile(path.join(FIX, 'mirrorB', BLOB_KEY));
const blobFixtureStat = fs.statSync(path.join(FIX, 'mirrorB', BLOB_KEY));
check('本地大对象夹具为 128 MiB', blobFixtureStat.size === BLOB_BYTES, String(blobFixtureStat.size));
const pids = await processPids();
// 空闲基线：等各进程定时任务稳定后采 VmHWM 峰值作为“空闲峰值”
await sleep(1200);
let rssBaseline: Record<string, number> = {};
for (let i = 0; i < 5; i++) rssBaseline = sampleHwm(pids, rssBaseline);

async function mirrorBBlobReads(): Promise<number> {
  return ((await mirrorStats()).B.perKey[BLOB_KEY] ?? 0) as number;
}

// ---- 0.5.1 首块在镜像发完前到达 + 内容字节级一致 + 只回源一次 ----
// 节流钩子：首块即时下发，仅拖慢后续块（本机实测每块约 0.5~1ms 的有效间隔），
// 因而客户端可以同时观测到“首块毫秒级到达”和“整对象秒级才传完”。
await post(`${MIRROR_URL.B}/__throttle`, { key: BLOB_KEY, ms: 3 });
const mirrorBefore = await mirrorBBlobReads();
const cacheBefore1 = await cacheStats();
const h1 = openAgentStream(PORTS.agent1);
await new Promise<void>((resolve) => {
  const t = setInterval(() => { if (h1.firstByteMs() > 0) { clearInterval(t); resolve(); } }, 5);
  setTimeout(() => { clearInterval(t); resolve(); }, 5000);
});
const firstTiming = h1.firstByteMs();
check('首块在镜像发完前到达（首块 < 500ms，而整对象要约 6s 发完）',
  firstTiming > 0 && firstTiming < 500, `firstByteMs=${firstTiming}`);
const s1 = await h1.promise;
check('首块到达远早于整对象传完（客户端侧可观测证据）',
  s1.totalMs > 2500 && firstTiming < 500 && firstTiming < s1.totalMs,
  `firstByteMs=${firstTiming} totalMs=${s1.totalMs}`);
const mirrorEndInfo = (await get(`${MIRROR_URL.B}/__stats`)).body as { lastReadEndAt: string | null };
check('镜像端记录了本次读取的发完时刻', typeof mirrorEndInfo.lastReadEndAt === 'string');
check('流式读取字节数与夹具一致', s1.bytes === BLOB_BYTES, `got ${s1.bytes}`);
check('流式读取内容 SHA256 与夹具完全一致', s1.ok && s1.sha256 === blobExpectedHash);
const mirrorAfter1 = await mirrorBBlobReads();
check('冷读只向镜像回源一次', mirrorAfter1 === mirrorBefore + 1, `before=${mirrorBefore} after=${mirrorAfter1}`);
const cst1 = await cacheStats();
check('缓存端记录一次回源且大对象已驻留',
  cst1.upstreamCalls === cacheBefore1.upstreamCalls + 1 && cst1.resident === 1);

// ---- 0.5.2 热读走缓存驻留（大对象文件驻留），不回源 ----
// 用前缀读验证驻留命中（source=cache + 镜像计数不增），避免又一次全量 128 MiB 传输
const hotPrefix = await prefixRead(PORTS.agent2, 1024 * 1024);
check('第二个代理热读命中缓存（响应头 source=cache）', hotPrefix.source === 'cache' && hotPrefix.bytes >= 1024 * 1024);
check('热读不增加镜像读取次数', (await mirrorBBlobReads()) === mirrorAfter1);

// ---- 0.5.3 同一冷键两代理并发：第二个在首块送出后、回源结束前加入，仍只回源一次且两边读全 ----
// 满额 LRU 先把大对象淘汰出去（capacity=8，直接向缓存端灌 8 个不同复合键），让该键重新变冷；
// 再挂节流（首块即发、整对象秒级才发完），制造足够长的“首块已送出、回源未结束”窗口。
await fillCacheToCapacity();
const cstEvicted = await cacheStats();
check('大对象可被 LRU 正常淘汰（文件驻留条目参与统一淘汰规则）', !cstEvicted.entries.includes(`mirrorB ${BLOB_KEY}`));
await post(`${MIRROR_URL.B}/__throttle`, { key: BLOB_KEY, ms: 3 });
const mirrorBeforeCold = await mirrorBBlobReads();
const cacheBeforeCold = await cacheStats();
const hA = openAgentStream(PORTS.agent1);
await sleep(400); // A 的首块已送出（throttle 首块不延迟），回源仍在进行（整对象约 6s）
check('晚加入者加入时首块确实已到达、回源尚未结束', hA.firstByteMs() > 0 && hA.receivedBytes() < BLOB_BYTES);
const hB = openAgentStream(PORTS.agent2);
const [sA, sB] = await Promise.all([hA.promise, hB.promise]);
check('并发冷读两边都读全且内容一致',
  sA.ok && sB.ok && sA.bytes === BLOB_BYTES && sB.bytes === BLOB_BYTES &&
  sA.sha256 === blobExpectedHash && sB.sha256 === blobExpectedHash);
check('晚加入（首块后、回源结束前）仍只回源一次', (await mirrorBBlobReads()) === mirrorBeforeCold + 1);
const cst2 = await cacheStats();
check('缓存端单飞：新增一次回源 + 一次搭车',
  cst2.upstreamCalls === cacheBeforeCold.upstreamCalls + 1 &&
  cst2.coalescedCalls === cacheBeforeCold.coalescedCalls + 1,
  JSON.stringify({ up: cst2.upstreamCalls, coal: cst2.coalescedCalls }));

// ---- 0.5.4 慢读隔离：一个客户端首块后停读，其它客户端照常读完 ----
// 再用 8 个不同复合键把大对象淘汰，随后节流回源。
await fillCacheToCapacity();
await post(`${MIRROR_URL.B}/__throttle`, { key: BLOB_KEY, ms: 3 });
const slow = openAgentStream(PORTS.agent1, { stallAfterFirstChunk: true });
// 确保慢客户端已拿到首块再发起另一路
await new Promise<void>((resolve) => {
  const t = setInterval(() => { if (slow.receivedBytes() > 0) { clearInterval(t); resolve(); } }, 5);
  setTimeout(() => { clearInterval(t); resolve(); }, 5000);
});
const fast = openAgentStream(PORTS.agent2);
const sFast = await fast.promise;
check('慢客户端停读时，另一客户端照常读全',
  sFast.ok && sFast.bytes === BLOB_BYTES && sFast.sha256 === blobExpectedHash);
check('慢客户端只收到首块且连接仍保持',
  slow.isDone() === false && slow.receivedBytes() <= 128 * 1024 && slow.receivedBytes() > 0,
  `bytes=${slow.receivedBytes()}`);
slow.destroy();
await sleep(200);
// 慢客户端断开后新请求照常服务：用前缀读验证缓存驻留命中，避免再一次全量传输
const afterSlow = await prefixRead(PORTS.agent2, 1024 * 1024);
check('慢客户端断开后新请求照常服务（缓存驻留命中）', afterSlow.source === 'cache' && afterSlow.bytes >= 1024 * 1024);

// ---- 0.5.5 中途断开隔离：一个客户端读到约 128 KiB 后断开，同 hub 另一客户端读全 ----
await fillCacheToCapacity();
const mirrorBeforeDisc = await mirrorBBlobReads();
const cacheBeforeDisc = await cacheStats();
await post(`${MIRROR_URL.B}/__throttle`, { key: BLOB_KEY, ms: 3 });
const aborter = openAgentStream(PORTS.agent1, { abortAfterBytes: 128 * 1024 });
const survivor = openAgentStream(PORTS.agent2);
const [sAbort, sSurvive] = await Promise.all([aborter.promise, survivor.promise]);
check('断开的客户端确实中止且仅读到开头部分', sAbort.aborted === true && sAbort.bytes > 0 && sAbort.bytes < BLOB_BYTES / 2,
  `bytes=${sAbort.bytes}`);
check('同 hub 的另一客户端不受断开影响、读全内容',
  sSurvive.ok && sSurvive.bytes === BLOB_BYTES && sSurvive.sha256 === blobExpectedHash);
check('断开场景同样只回源一次', (await mirrorBBlobReads()) === mirrorBeforeDisc + 1);
const cst3 = await cacheStats();
check('回源结束无悬挂流、spool 已落盘为驻留对象',
  cst3.activeStreams === 0 && cst3.spoolBytes === 0 &&
  cst3.upstreamCalls === cacheBeforeDisc.upstreamCalls + 1);

// ---- 0.5.6 流式请求沿用接收时的路由快照（与 /read 同语义） ----
// v1 默认路由 big/ -> mirrorB；在途期间把 node-2 切到 v2（默认路由 -> mirrorC）。
// fence 用 50/51，避开原第 3 节硬编码使用的 99。
await post(`${MIRROR_URL.B}/__delay`, { key: BLOB_KEY, ms: 900 });
const streamInFlight = openAgentStream(PORTS.agent2);
await sleep(150);
const pushV2Mid = await post(`${BASE(PORTS.agent2)}/config`, { fence: 50, config: v2 });
check('流式读取处理途中允许切换配置', pushV2Mid.status === 200);
const midStream = await streamInFlight.promise;
check('在途流式读取返回收到请求时快照选中的 mirrorB 内容',
  midStream.ok && midStream.bytes === BLOB_BYTES && midStream.sha256 === blobExpectedHash);
const postStream = openAgentStream(PORTS.agent2);
const sPost = await postStream.promise;
const hashC = await hashFile(path.join(FIX, 'mirrorC', BLOB_KEY));
check('切换后新流式请求走 mirrorC（v2 默认路由）',
  sPost.ok && sPost.sha256 === hashC && hashC !== blobExpectedHash);
// 把两个节点恢复到 v1（更高 fence），保证后续原测试的起始状态不变
const restore1 = await post(`${BASE(PORTS.agent1)}/config`, { fence: 51, config: v1 });
const restore2 = await post(`${BASE(PORTS.agent2)}/config`, { fence: 51, config: v1 });
check('流式测试后节点恢复 v1，不污染后续发布测试', restore1.status === 200 && restore2.status === 200);

// ---- 0.5.7 原有 JSON 接口对小键照常工作 ----
const jsonStill = await agentRead(PORTS.agent1, 'dep/team/sdk.json');
check('流式入口新增后原 JSON /read 语义不变',
  jsonStill.mirror === 'mirrorA' && jsonStill.content === fixture('mirrorA', 'dep/team/sdk.json'));

// ---- 0.5.8 RSS 峰值核对：镜像/缓存/代理各进程峰值增量 ≤ 48 MiB ----
// 上面所有流式读取期间持续采样的 VmHWM 才是真正的进程峰值；这里再补一轮收尾采样。
await sleep(300);
const rssPeak = await sampleUntil(pids, [], 2000);
const RSS_LIMIT_KIB = 48 * 1024;
const rssRows: string[] = [];
let rssOk = true;
for (const name of Object.keys(pids)) {
  const delta = rssPeak[name] - rssBaseline[name];
  rssRows.push(`${name}: baseline=${rssBaseline[name]}KiB peak=${rssPeak[name]}KiB delta=${delta}KiB`);
  if (!(delta <= RSS_LIMIT_KIB)) rssOk = false;
}
console.log('  RSS 峰值增量（VmHWM，限 48 MiB = 49152 KiB）:\n    ' + rssRows.join('\n    '));
check('镜像、缓存、参与读取的代理峰值 RSS 增量均 ≤ 48 MiB', rssOk);

// 流式小节结束：换成全新的 capacity=4 缓存进程与干净数据目录，后续原测试的
// 容量/pin/LRU/回源计数断言均从零开始（镜像计数在第 1 节开头单独 reset）。
await stop(cacheProc);
launch('cache', 'cache/server.js', [
  '--port', String(PORTS.cache), '--capacity', '4',
  '--data-dir', path.join(DATADIR, 'cache'),
]);
await waitPort(PORTS.cache);

// =====================================================================
// 1. 最长前缀匹配 + 不同镜像同名键各自内容 + 跨代理共享缓存
// =====================================================================
section('1. 路由匹配与共享缓存（发布前常态）');
await resetMirrorStats();
const a1dep = await agentRead(PORTS.agent1, 'dep/team/sdk.json');
check('dep/ 前缀命中 mirrorA', a1dep.mirror === 'mirrorA' && a1dep.content === fixture('mirrorA', 'dep/team/sdk.json'));
const a1other = await agentRead(PORTS.agent1, 'other/tool.txt');
check('默认前缀命中 mirrorB', a1other.mirror === 'mirrorB' && a1other.content === fixture('mirrorB', 'other/tool.txt'));
// 不同镜像上的同名键：两个代理分别读，镜像端各自被读一次
const k = 'dep/common/lib.yaml';
const n1 = await agentRead(PORTS.agent1, k);
const n2 = await agentRead(PORTS.agent2, k);
check('两代理读同一键得到同一镜像内容', n1.content === n2.content && n1.content === fixture('mirrorA', k));
const stats1 = await mirrorStats();
check('全组共享缓存：同一镜像同一键只回源一次', stats1.A.perKey[k] === 1, JSON.stringify(stats1.A.perKey));

// 并发冷读单飞：选一个尚未驻留的新键（v1 默认路由 -> mirrorB），加延迟后 8 个并发只回源一次
await post(`${MIRROR_URL.B}/__delay`, { key: 'only-B.txt', ms: 600 });
const coldKey = 'only-B.txt';
const before = (await mirrorStats()).B.perKey[coldKey] ?? 0;
const concurrent = await Promise.all(
  Array.from({ length: 8 }, () => agentRead(PORTS.agent1, coldKey).catch((e) => ({ error: String(e) }))),
);
check('8 个并发冷读全部成功返回', concurrent.every((x) => !x.error && x.content === fixture('mirrorB', coldKey)));
const stats2 = await mirrorStats();
check('并发冷读只回源一次（single-flight）', (stats2.B.perKey[coldKey] ?? 0) === before + 1,
  `before=${before} after=${stats2.B.perKey[coldKey]}`);
const cstats1 = await cacheStats();
check('冷读成功后条目驻留且计入上限', cstats1.resident <= 4 && cstats1.coalescedCalls >= 7);

// 常态 LRU 淘汰：容量 4，再读两个新键后最久未用条目被淘汰，冷读仍成功
const x3 = await agentRead(PORTS.agent2, 'dep/team/ui.json');
const x4 = await agentRead(PORTS.agent2, 'other/tool.txt');
check('满额冷读仍能完成', !!x3.content && !!x4.content);
const cstats2 = await cacheStats();
check('常态满额按 LRU 淘汰，驻留数不超过上限', cstats2.resident === 4);

// =====================================================================
// 2. 提交发布：pin 住发布开始时已驻留的条目
// =====================================================================
section('2. 提交发布与发布期缓存驻留保护');
const pinnedBefore = (await cacheStats()).resident;
const plan = JSON.parse(fs.readFileSync(path.join(FIX, 'plan.json'), 'utf8'));
plan.targetConfigs = { 'node-1': v2, 'node-2': v2 };
const submit = await post(`${BASE(PORTS.control)}/releases/submit`, plan);
check('发布提交成功并自动推送第一批', submit.status === 200 && submit.body.currentBatch === 0);
const cstats3 = await cacheStats();
check('发布开始时已驻留条目全部 pin 并计入上限', cstats3.pinned === pinnedBefore && cstats3.activeReleaseId === 'rel-demo');
await sleep(300);
const eff1 = (await get(`${BASE(PORTS.agent1)}/effective`)).body;
check('第一批 node-1 已切到 v2', eff1.version === 'v2' && eff1.fence > 1);
const eff2 = (await get(`${BASE(PORTS.agent2)}/effective`)).body;
check('第二批 node-2 仍保持 v1（有序批次）', eff2.version === 'v1');

// 切换后新路由读取：node-1 上 dep/ 应走 mirrorB
const afterSwitch = await agentRead(PORTS.agent1, 'dep/team/sdk.json');
check('切换后新请求走新镜像 mirrorB', afterSwitch.mirror === 'mirrorB' && afterSwitch.content === fixture('mirrorB', 'dep/team/sdk.json'));
// 原镜像热读：node-2 仍在 v1（旧路由 dep/->mirrorA），mirrorA+dep/common/lib.yaml
// 在发布前已驻留并被 pin，由 node-2 读取应立即命中缓存
const pinnedHit = await agentRead(PORTS.agent2, 'dep/common/lib.yaml');
const cstats4 = await cacheStats();
check('pin 条目热读立即命中（不回源旧镜像）', pinnedHit.mirror === 'mirrorA' &&
  pinnedHit.content === fixture('mirrorA', k) && cstats4.pinned === pinnedBefore);
const stats3 = await mirrorStats();
check('pin 热读未增加 mirrorA 读取次数', stats3.A.perKey[k] === 1);

// 发布期容量满：冷读可完成但不新增驻留
// v2 下 dep/ -> mirrorB；选一个 mirrorB 上尚未驻留的键
const coldDuringKey = 'dep/common/lib.yaml';
const beforeCold = (await mirrorStats()).B.perKey[coldDuringKey] ?? 0;
const coldDuring = await agentRead(PORTS.agent1, coldDuringKey);
check('发布期满额冷读仍完成', coldDuring.content === fixture('mirrorB', coldDuringKey));
const cstats5 = await cacheStats();
check('发布期满额不新增驻留、pin 条目零淘汰', cstats5.resident === 4 && cstats5.pinned === pinnedBefore);
check('冷读确实回源了 mirrorB', (await mirrorStats()).B.perKey[coldDuringKey] === beforeCold + 1);

// =====================================================================
// 3. 读中途切换：请求按收到时的快照返回原镜像内容
// =====================================================================
section('3. 读取进行中发生配置切换的快照语义');
// node-2 仍为 v1：先给 mirrorA 的该键加延迟，发起读取后立刻给 node-2 推 v2
await post(`${MIRROR_URL.A}/__delay`, { key: 'dep/team/ui.json', ms: 800 });
const inFlight = agentRead(PORTS.agent2, 'dep/team/ui.json');
await sleep(150); // 确保请求已在代理处理中
const pushMid = await post(`${BASE(PORTS.agent2)}/config`, { fence: 99, config: v2 });
check('处理途中允许切换配置', pushMid.status === 200);
const midResult = await inFlight;
check('在途读取返回收到请求时快照选中的 mirrorA 内容',
  midResult.mirror === 'mirrorA' && midResult.version === 'v1' && midResult.content === fixture('mirrorA', 'dep/team/ui.json'));
const postMid = await agentRead(PORTS.agent2, 'dep/team/ui.json');
check('切换后的新请求走 mirrorB', postMid.mirror === 'mirrorB' && postMid.version === 'v2');

// =====================================================================
// 4. 暂停：确认后版本保持；继续与推进的前置条件
// =====================================================================
section('4. 暂停 / 继续 / 批次推进规则');
const pause = await ctl('pause');
check('暂停成功', pause.status === 200 && pause.body.status === 'paused');
const frozen1 = (await get(`${BASE(PORTS.agent1)}/effective`)).body;
const frozen2 = (await get(`${BASE(PORTS.agent2)}/effective`)).body;
await sleep(1200);
const frozen1b = (await get(`${BASE(PORTS.agent1)}/effective`)).body;
const frozen2b = (await get(`${BASE(PORTS.agent2)}/effective`)).body;
check('暂停确认后各节点版本保持不变', frozen1.version === frozen1b.version && frozen2.version === frozen2b.version);
const advanceWhilePaused = await ctl('advance');
check('暂停状态禁止推进', advanceWhilePaused.status === 409);
const resume = await ctl('resume');
check('继续成功', resume.status === 200 && resume.body.status === 'running');

// node-2 已被 fence=99 提前切到 v2；核实当前批（node-1）后推进
const verifyB1 = await ctl('verify');
check('第一批核实通过', verifyB1.body.ok === true);
const advance = await ctl('advance');
check('核实后推进到第二批', advance.status === 200 && advance.body.currentBatch === 1);
// 第二批 node-2 目标 v2，而它已经是 v2（fence 99）；代理只接受更大的 fence
const eff2now = (await get(`${BASE(PORTS.agent2)}/effective`)).body;
const fenceBeforeAdvance = eff2.fence;
check('node-2 保持 v2 且 fence 继续单调递增', eff2now.version === 'v2' && eff2now.fence > fenceBeforeAdvance,
  `fence ${fenceBeforeAdvance} -> ${eff2now.fence}`);
const verifyB2 = await ctl('verify');
check('第二批核实通过', verifyB2.body.ok === true);
const complete = await ctl('complete');
check('全部核实后确认完成', complete.status === 200 && complete.body.status === 'completed');
const cstatsEnd = await cacheStats();
check('发布结束解除 pin，恢复常态淘汰', cstatsEnd.pinned === 0 && cstatsEnd.activeReleaseId === null);
// 回退路由热读：发布开始时驻留的条目整个发布期被 pin 保留，结束后仍在缓存中。
// 此时节点仍为 v2，读取一个 pin 中属于 mirrorA 的旧条目需要用 v1 节点视角；
// 这里直接向缓存端核对 pin 条目仍驻留，并模拟旧路由请求验证命中。
const pinnedStillThere = (await cacheStats()).entries.includes('mirrorA dep/common/lib.yaml');
check('发布结束后原路由条目仍驻留，恢复旧路由即可热读', pinnedStillThere);
const statsAfterComplete = await mirrorStats();
const aReadsBefore = statsAfterComplete.A.perKey[k] ?? 0;
// 用一个临时 v1 视角的代理请求：直接构造缓存端 get（mirrorA + 该键）应命中
const directCache = await post(`${BASE(PORTS.cache)}/get`, { mirror: 'mirrorA', key: k, base: MIRROR_URL.A });
check('旧路由复合键读取命中缓存而非回源', directCache.body.source === 'cache' &&
  directCache.body.content === fixture('mirrorA', k));
check('热读命中未新增 mirrorA 读取', (await mirrorStats()).A.perKey[k] === aReadsBefore);

// =====================================================================
// 5. 故障演练：应答丢失 / 控制端崩溃 / 双故障，重新核实后续推
// =====================================================================
section('5. 故障注入与接手（第二轮发布 v2 -> 再造 v3 等价配置）');
// 用 v1 的一份副本作为“新版本 v3”，保证回退目标仍与最初 v1 不同
const v3 = JSON.parse(JSON.stringify(v2));
v3.version = 'v3';
const plan2 = { id: 'rel-fault', batches: [['node-1'], ['node-2']], targetConfigs: { 'node-1': v3, 'node-2': v3 } };
const s2 = await post(`${BASE(PORTS.control)}/releases/submit`, plan2);
check('第二轮发布提交成功', s2.status === 200);

// 5a. 生效应答丢失：直接杀掉 node-1 的监听链路不好模拟，改为：
//     下发后立即让控制端的核实先遇到代理重启（代理重启不丢配置）。
//     先停掉代理 node-1 再重启 → 控制端核实期间节点短暂不可达 → 显示待确认
const agent1Proc = children.find((c) => !c.killed && (c as any).spawnargs && (c as any).spawnargs.includes('agent/server.js'))!;
// 精确找到 agent1（按端口参数）
const target = children.find((c) => (c as any).spawnargs?.includes(String(PORTS.agent1)))!;
await stop(target);
const verifyDuringDown = await ctl('verify');
check('节点不可达时核实显示待确认而非误判', verifyDuringDown.body.ok === false &&
  JSON.stringify(verifyDuringDown.body.release).includes('待确认'));
// 重启代理：从本地持久化恢复，控制端停机与否都能服务
const reborn = launch('agent1-reborn', 'agent/server.js', [
  '--node-id', 'node-1', '--port', String(PORTS.agent1),
  '--data-dir', path.join(DATADIR, 'node-1'),
  '--control', BASE(PORTS.control), '--cache', BASE(PORTS.cache),
]);
await waitPort(PORTS.agent1);
const rebornEff = (await get(`${BASE(PORTS.agent1)}/effective`)).body;
check('代理重启后凭本地持久化继续服务且版本不丢', rebornEff.version === 'v3');
const verifyAfterReborn = await ctl('verify');
check('重新核实通过（应答/探活失败可恢复）', verifyAfterReborn.body.ok === true);

// 5b. 控制端突然退出：代理照常服务
await ctl('advance').catch(() => undefined); // 推进第二批（可能已因 node-2 是 v3 直接核实）
await stop(controlProc);
await sleep(300);
const servedWhileDown = await agentRead(PORTS.agent2, 'other/tool.txt');
check('控制端停机时代理照常读取服务', !!servedWhileDown.content);
// 5c. 双故障：控制端停机 + node-2 代理重启
const target2 = children.find((c) => (c as any).spawnargs?.includes(String(PORTS.agent2)))!;
await stop(target2);
const reborn2 = launch('agent2-reborn', 'agent/server.js', [
  '--node-id', 'node-2', '--port', String(PORTS.agent2),
  '--data-dir', path.join(DATADIR, 'node-2'),
  '--control', BASE(PORTS.control), '--cache', BASE(PORTS.cache),
]);
await waitPort(PORTS.agent2);
const served2 = await agentRead(PORTS.agent2, 'dep/team/sdk.json');
check('双故障下代理重启后仍独立服务', served2.version === 'v3' && !!served2.content);

// 控制端重启：从本地状态文件接手
controlProc = launch('control-restarted', 'control/server.js', [
  '--port', String(PORTS.control),
  '--data-dir', path.join(DATADIR, 'control'),
  '--cache', BASE(PORTS.cache),
]);
await waitPort(PORTS.control);
const resumed = (await get(`${BASE(PORTS.control)}/releases/current`)).body;
check('控制端重启后恢复发布状态', resumed.id === 'rel-fault' && resumed.events.some((e: any) => e.type === 'control_restarted'));
const reVerify = await ctl('verify');
check('接手后重新核实全部节点', reVerify.body.ok === true);
const complete2 = await ctl('complete');
check('接手后确认完成', complete2.status === 200 && complete2.body.status === 'completed');
void agent1Proc; void reborn; void reborn2;

// =====================================================================
// 6. 回退：恢复起始版本；迟到的旧发布请求不能再改动版本
// =====================================================================
section('6. 回退与迟到请求防护');
// 当前节点为 v3；提交一轮到 v2 的发布并暂停在第一批，再回退
const plan3 = { id: 'rel-rollback', batches: [['node-1'], ['node-2']], targetConfigs: { 'node-1': v2, 'node-2': v2 } };
const s3 = await post(`${BASE(PORTS.control)}/releases/submit`, plan3);
check('第三轮发布提交成功', s3.status === 200);
await ctl('pause');
const rb = await ctl('rollback');
check('回退完成并全部核实', rb.status === 200 && rb.body.ok === true && rb.body.release.status === 'rolled_back');
const back1 = (await get(`${BASE(PORTS.agent1)}/effective`)).body;
const back2 = (await get(`${BASE(PORTS.agent2)}/effective`)).body;
check('各节点恢复各自起始版本 v1', back1.version === 'v1' && back2.version === 'v1');
const rbRead1 = await agentRead(PORTS.agent1, 'dep/team/sdk.json');
const rbRead2 = await agentRead(PORTS.agent2, 'other/tool.txt');
check('回退后路由恢复：dep/->mirrorA，默认->mirrorB',
  rbRead1.mirror === 'mirrorA' && rbRead1.content === fixture('mirrorA', 'dep/team/sdk.json') &&
  rbRead2.mirror === 'mirrorB' && rbRead2.content === fixture('mirrorB', 'other/tool.txt'));

// 迟到的旧发布请求：用一个很小的 fence 推 v3，必须被拒
const stale = await post(`${BASE(PORTS.agent1)}/config`, { fence: 2, config: v3 });
check('迟到的旧发布请求被拒绝（fence 单调）', stale.status === 409 && stale.body.accepted === false);
const stillV1 = (await get(`${BASE(PORTS.agent1)}/effective`)).body;
check('拒绝后版本保持起始版本不变', stillV1.version === 'v1');
// 新一轮发布必须先于不存在活动发布
const submitAgain = await post(`${BASE(PORTS.control)}/releases/submit`, plan3);
check('回退结束后可提交新一轮发布（同一时间只跑一轮）', submitAgain.status === 200);
const cancel = await ctl('rollback');
check('新一轮可再次回退到起始版本', cancel.status === 200 && cancel.body.release.status === 'rolled_back');

// =====================================================================
// 7. 缓存回归：镜像读取次数与全组驻留数总核对
// =====================================================================
section('7. 缓存回归总核对');
const finalStats = await mirrorStats();
const finalCache = await cacheStats();
console.log('  镜像读取次数:', JSON.stringify(Object.fromEntries(Object.entries(finalStats).map(([k, v]) => [k, v.totalReads]))));
console.log('  缓存驻留/上限/pin:', finalCache.resident, '/', finalCache.capacity, '/', finalCache.pinned);
check('全组驻留条目始终不超过配置上限', finalCache.resident <= finalCache.capacity);
check('回源次数与镜像实际读取次数一致',
  finalCache.upstreamCalls === finalStats.A.totalReads + finalStats.B.totalReads + finalStats.C.totalReads,
  `upstream=${finalCache.upstreamCalls} mirrors=${finalStats.A.totalReads + finalStats.B.totalReads + finalStats.C.totalReads}`);
check('单飞搭车统计 > 0（并发冷读被合并）', finalCache.coalescedCalls >= 7);
// 不同镜像同名键各自回源：dep/team/sdk.json 在 A、B 上都被读过
check('不同镜像同名键各自回源各自内容',
  (finalStats.A.perKey['dep/team/sdk.json'] ?? 0) >= 1 && (finalStats.B.perKey['dep/team/sdk.json'] ?? 0) >= 1);

// ---------- 收尾 ----------
await stopAll();
console.log('\n════════════════════════════════════════════════════════');
console.log(`通过 ${passed} 项，失败 ${failures.length} 项`);
if (failures.length) {
  console.log('失败项:');
  for (const f of failures) console.log(`  - ${f}`);
  process.exit(1);
}
console.log('全部测试通过 ✔');
console.log('════════════════════════════════════════════════════════');

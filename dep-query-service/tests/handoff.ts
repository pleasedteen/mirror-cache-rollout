/**
 * 交接专项端到端测试（本地夹具，一条命令运行）：
 *
 * A. 提交交接崩溃：控制端在“落盘发布 -> 缓存 start”窗口被 SIGKILL，
 *    重启后接手原轮（缓存锁在原 epoch、pin 集合不变），可继续推进直至完成并解保护。
 * B. 收尾交接崩溃：complete 已落盘终态、缓存 end 被测试钩子挂起期间 SIGKILL，
 *    pin 一直锁在旧发布；重启后按已落盘终态自动解除保护，恢复常态淘汰，下一轮可提交。
 * C. 代理保护闸门：首批配置必须等同 epoch 保护生效才应用；保护持续到本轮终态；
 *    重跑沿用首次保护集合，发布期后填入驻留的条目不纳入保护。
 * D. 控制端停机时代理仍经缓存读取，满额冷读也能完成。
 * E. 下一轮复用同一发布 ID；旧轮迟到的 start/end 通知不得改变新轮保护状态或集合。
 *
 * 运行：bash scripts/run-handoff.sh（或编译后 node dist/tests/handoff.mjs）
 */
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { spawn, spawnSync, type ChildProcess } from 'node:child_process';
import http from 'node:http';

const __filenameLocal = fileURLToPath(import.meta.url);
const __dirnameLocal = path.dirname(__filenameLocal);
const ROOT = path.resolve(__dirnameLocal, '..', '..');
const DIST = path.join(ROOT, 'dist');
const FIX = path.join(ROOT, 'fixtures');
const RUN = path.join(ROOT, 'run', 'handoff');
const LOGDIR = path.join(RUN, 'logs');
const DATADIR = path.join(RUN, 'data');
fs.rmSync(RUN, { recursive: true, force: true });
fs.mkdirSync(LOGDIR, { recursive: true });
fs.mkdirSync(DATADIR, { recursive: true });

// 清理可能的残留服务进程：模式加锚点避免匹配测试自身命令行
spawnSync('pkill', ['-f', 'node .*dist/(mirror|cache|agent|control)/server\\.js'], { stdio: 'ignore' });

// 与主 e2e 端口错开，互不干扰
const PORTS = {
  mirrorA: 10201,
  mirrorB: 10202,
  mirrorC: 10203,
  cache: 10300,
  control: 10100,
  agent1: 10401,
  agent2: 10402,
};
const BASE = (p: number) => `http://127.0.0.1:${p}`;
const CAPACITY = 4;

// ---------- 进程管理 ----------
const children: ChildProcess[] = [];
function launch(name: string, script: string, args: string[]): ChildProcess {
  const log = fs.openSync(path.join(LOGDIR, `${name}.log`), 'w');
  const p = spawn('node', [path.join(DIST, script), ...args], {
    cwd: ROOT,
    stdio: ['ignore', log, log],
    env: process.env,
  });
  p.on('exit', (code, signal) => {
    fs.appendFileSync(path.join(LOGDIR, `${name}.log`), `\n[test] 进程退出 code=${code} signal=${signal}\n`);
  });
  children.push(p);
  return p;
}
function stop(p: ChildProcess | undefined): Promise<void> {
  return new Promise((resolve) => {
    if (!p || p.killed) return resolve();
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
/** 模拟突然退出：SIGKILL，不允许优雅收尾；并从托管数组摘除已死引用 */
async function crash(p: ChildProcess): Promise<void> {
  const idx = children.indexOf(p);
  if (idx >= 0) children.splice(idx, 1);
  return new Promise((resolve) => {
    if (p.killed) return resolve();
    p.once('exit', () => resolve());
    p.kill('SIGKILL');
  });
}
async function stopAll(): Promise<void> {
  await Promise.all(children.filter((c) => !c.killed).map(stop));
}
process.on('exit', () => {
  for (const c of children) if (!c.killed) try { c.kill('SIGKILL'); } catch { /* noop */ }
});

// ---------- HTTP 小工具 ----------
function req(method: string, url: string, body?: unknown, timeoutMs = 4000): Promise<{ status: number; body: any }> {
  return new Promise((resolve, reject) => {
    const u = new URL(url);
    const payload = body === undefined ? undefined : Buffer.from(JSON.stringify(body));
    const r = http.request(
      {
        hostname: u.hostname, port: u.port, path: u.pathname + u.search, method,
        headers: payload ? { 'content-type': 'application/json', 'content-length': payload.length } : {},
      },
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
    r.on('error', (err: any) => resolve({ status: 0, body: { error: String(err?.message ?? err), code: err?.code ?? null } }));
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
async function waitFor(desc: string, fn: () => Promise<boolean>, timeoutMs = 6000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  let last = false;
  while (Date.now() < deadline) {
    try { last = await fn(); } catch { last = false; }
    if (last) return;
    await sleep(100);
  }
  throw new Error(`等待超时: ${desc}`);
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

// ---------- 业务小工具 ----------
async function cacheStats(): Promise<any> {
  return (await get(`${BASE(PORTS.cache)}/__stats`)).body;
}
async function cacheActive(): Promise<any> {
  return (await get(`${BASE(PORTS.cache)}/__release/active`)).body;
}
async function agentRead(nodePort: number, key: string, t = 5000): Promise<any> {
  const r = await get(`${BASE(nodePort)}/read?key=${encodeURIComponent(key)}`, t);
  if (r.status !== 200) throw new Error(`读取失败 ${r.status}: ${JSON.stringify(r.body)}`);
  return r.body;
}
function fixture(mirror: string, key: string): string {
  return fs.readFileSync(path.join(FIX, mirror, key), 'utf8');
}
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
function controlCmdArgs(): string[] {
  return [
    'control/server.js',
    '--port', String(PORTS.control),
    '--data-dir', path.join(DATADIR, 'control'),
    '--cache', BASE(PORTS.cache),
  ];
}
function launchControl(tag: string): ChildProcess {
  const args = controlCmdArgs();
  return launch(tag, args[0], args.slice(1));
}

// =====================================================================
// 0. 启动整套本地夹具
// =====================================================================
section('0. 启动镜像 ×3 / 缓存 / 代理 ×2 / 控制端');
launch('mirrorA', 'mirror/server.js', ['--name', 'mirrorA', '--root', path.join(FIX, 'mirrorA'), '--port', String(PORTS.mirrorA)]);
launch('mirrorB', 'mirror/server.js', ['--name', 'mirrorB', '--root', path.join(FIX, 'mirrorB'), '--port', String(PORTS.mirrorB)]);
launch('mirrorC', 'mirror/server.js', ['--name', 'mirrorC', '--root', path.join(FIX, 'mirrorC'), '--port', String(PORTS.mirrorC)]);
await waitPort(PORTS.mirrorA); await waitPort(PORTS.mirrorB); await waitPort(PORTS.mirrorC);

launch('cache', 'cache/server.js', [
  '--port', String(PORTS.cache),
  '--capacity', String(CAPACITY),
  '--data-dir', path.join(DATADIR, 'cache'),
]);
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

let controlProc = launchControl('control');
await waitPort(PORTS.control);
for (let i = 0; i < 40; i++) {
  const nodes = (await get(`${BASE(PORTS.control)}/nodes`)).body;
  if (nodes['node-1'] && nodes['node-2']) break;
  await sleep(150);
}
const registered = (await get(`${BASE(PORTS.control)}/nodes`)).body;
check('两个代理均已注册', !!registered['node-1'] && !!registered['node-2']);

const v1 = makeConfig('v1');
const v2 = makeConfig('v2');
// 起始配置走旧协议（无 epoch）：验证无 epoch 注入不受保护闸门影响
const inj1 = await post(`${BASE(PORTS.agent1)}/config`, { fence: 1, config: v1 });
const inj2 = await post(`${BASE(PORTS.agent2)}/config`, { fence: 1, config: v1 });
check('起始配置 v1 注入成功（无 epoch 不走闸门）', inj1.status === 200 && inj2.status === 200);

// =====================================================================
// 1. 预热缓存到满额，记录首批保护集合
// =====================================================================
section('1. 预热缓存：满额驻留，作为首次保护快照基线');
await agentRead(PORTS.agent1, 'dep/team/sdk.json');
await agentRead(PORTS.agent1, 'other/tool.txt');
await agentRead(PORTS.agent1, 'dep/common/lib.yaml');
await agentRead(PORTS.agent2, 'only-B.txt');
const warm = await cacheStats();
check('缓存达到容量上限', warm.resident === CAPACITY, `resident=${warm.resident}`);
const firstPinned = [...(warm.entries as string[])].sort();

// =====================================================================
// 2. 代理保护闸门：保护未生效时首批配置被拒；生效后才应用
// =====================================================================
section('2. 代理必须等首次保护生效才应用首批配置');
const v3 = JSON.parse(JSON.stringify(v2));
v3.version = 'v3';
const beforeFence = (await get(`${BASE(PORTS.agent1)}/effective`)).body.fence;
// 缓存端当前无保护：直接下发带 epoch 的发布配置必须被 503 拒绝
const gated = await post(`${BASE(PORTS.agent1)}/config`, { fence: beforeFence + 5, epoch: 999, config: v3 });
check('保护未生效时代理拒绝首批配置（503）', gated.status === 503 && gated.body.accepted === false);
const stillV1 = (await get(`${BASE(PORTS.agent1)}/effective`)).body;
check('被拒后代理版本与 fence 保持不变', stillV1.version === 'v1' && stillV1.fence === beforeFence);

// =====================================================================
// 3. 崩溃点 A：提交交接窗口（缓存 start 被钩子挂起期间 SIGKILL 控制端）
// =====================================================================
section('3. 崩溃 A：提交交接时控制端突然退出，重启接手原轮');
// 缓存端在保护落盘且对外可见后才延迟应答，制造“保护已生效、start 应答在途”的交接窗口
await post(`${BASE(PORTS.cache)}/__release/__hook`, { startDelayMs: 1500 });
const planR1 = {
  id: 'rel-hand',
  batches: [['node-1'], ['node-2']],
  targetConfigs: { 'node-1': v2, 'node-2': v2 },
};
const submitPromise = post(`${BASE(PORTS.control)}/releases/submit`, planR1, 8000);
// 两个信号同时确认交接窗口：
// 1) 控制端已原子落盘 release.json（崩溃后可接手的前提）；
// 2) start 请求已到达缓存端并进入钩子等待（active 已翻转、应答尚未返回控制端）。
await waitFor('控制端已落盘未完成发布', async () => {
  try {
    const rel = JSON.parse(fs.readFileSync(path.join(DATADIR, 'control', 'release.json'), 'utf8'));
    return rel.id === 'rel-hand' && (rel.status === 'running' || rel.status === 'paused');
  } catch {
    return false;
  }
}, 4000);
await waitFor('缓存 start 已在钩子窗口内', async () => (await cacheActive()).active === true, 4000);
await crash(controlProc);
const submitOutcome = await submitPromise;
check('提交请求因控制端崩溃未正常返回（连接中断/上游 502）',
  submitOutcome.status === 0 || submitOutcome.status === 502,
  `status=${submitOutcome.status} code=${submitOutcome.body?.code}`);

// 共享缓存锁在旧（原）发布上，且 pin 集合就是首次快照
const locked = await cacheStats();
const r1Epoch = locked.activeEpoch;
check('缓存保护已生效且锁在原轮 epoch', locked.activeReleaseId === 'rel-hand' && typeof r1Epoch === 'number');
check('保护条目计入驻留上限且等于首次快照',
  locked.pinned === CAPACITY && JSON.stringify([...locked.pinnedKeys].sort()) === JSON.stringify(firstPinned),
  `pinned=${locked.pinned}`);

// 3a. 重跑 start（同 epoch）必须幂等：沿用首次保护集合，不重新快照
const reStart = await post(`${BASE(PORTS.cache)}/__release/start`, { releaseId: 'rel-hand', epoch: r1Epoch });
check('同 epoch 重发 start 幂等且沿用首次保护集合',
  reStart.status === 200 && reStart.body.idempotent === true &&
  JSON.stringify([...reStart.body.pinned].sort()) === JSON.stringify(firstPinned));

// 3b. 发布期后填入驻留的条目不纳入保护：满额冷读不新增驻留、pin 集合不变
// 代理此刻仍是 v1（首批配置尚未补推）：dep/ -> mirrorA，选 mirrorA 上未驻留的键
const coldKey = 'dep/team/ui.json';
const cold = await agentRead(PORTS.agent1, coldKey);
check('发布期满额冷读仍完成', cold.mirror === 'mirrorA' && cold.content === fixture('mirrorA', coldKey));
const afterCold = await cacheStats();
check('后填冷读不新增驻留、不进入保护集合',
  afterCold.resident === CAPACITY && afterCold.pinned === CAPACITY &&
  JSON.stringify([...afterCold.pinnedKeys].sort()) === JSON.stringify(firstPinned));

// 3c. 控制端停机时代理仍经缓存读取
const servedWhileDown = await agentRead(PORTS.agent2, 'other/tool.txt');
check('控制端停机时代理仍经缓存正常读取', !!servedWhileDown.content && servedWhileDown.version === 'v1');

// 3d. 重启控制端：凭落盘状态接手原轮，并与缓存对账（重发幂等 start，保护集合不变）
controlProc = launchControl('control-restart-A');
await waitPort(PORTS.control);
await waitFor('重启对账完成（活动轮次与缓存一致）', async () => {
  const view = await cacheActive();
  return view.active === true && view.epoch === r1Epoch &&
    JSON.stringify([...view.pinned].sort()) === JSON.stringify(firstPinned);
});
const resumed = (await get(`${BASE(PORTS.control)}/releases/current`)).body;
check('重启后接手原轮：ID/epoch/状态一致', resumed.id === 'rel-hand' && resumed.epoch === r1Epoch &&
  (resumed.status === 'running' || resumed.status === 'paused'));
check('重启事件已落盘', resumed.events.some((e: any) => e.type === 'control_restarted'));

// 3e. 继续发布：补推第一批 -> 核实 -> 推进 -> 完成
const push1 = await post(`${BASE(PORTS.control)}/releases/push`, {});
check('接手后补推第一批成功', push1.status === 200);
await waitFor('node-1 切到 v2', async () => (await get(`${BASE(PORTS.agent1)}/effective`)).body.version === 'v2', 5000);
const v1verify = await post(`${BASE(PORTS.control)}/releases/verify`, {});
check('第一批核实通过', v1verify.body.ok === true);
const advance = await post(`${BASE(PORTS.control)}/releases/advance`, {});
check('推进第二批', advance.status === 200 && advance.body.currentBatch === 1);
await waitFor('node-2 切到 v2', async () => (await get(`${BASE(PORTS.agent2)}/effective`)).body.version === 'v2', 5000);
const v2verify = await post(`${BASE(PORTS.control)}/releases/verify`, {});
check('第二批核实通过', v2verify.body.ok === true);
const complete = await post(`${BASE(PORTS.control)}/releases/complete`, {});
check('原轮发布确认完成', complete.status === 200 && complete.body.status === 'completed');
const freed1 = await cacheStats();
check('完成后保护解除、恢复常态', freed1.pinned === 0 && freed1.activeEpoch === null);

// 常态淘汰恢复：再读两个新键，LRU 正常工作
await agentRead(PORTS.agent1, 'only-C.txt');
const lruBack = await cacheStats();
check('保护解除后恢复 LRU 淘汰（驻留不超上限）', lruBack.resident <= CAPACITY && lruBack.pinned === 0);

// =====================================================================
// 4. 崩溃点 B：收尾交接窗口（complete 落盘后 end 被挂起期间 SIGKILL）
// =====================================================================
section('4. 崩溃 B：收尾交接时控制端突然退出，重启按落盘终态解保护');
const planR2 = {
  id: 'rel-hand', // 故意复用同一发布 ID；epoch 必须不同
  batches: [['node-1'], ['node-2']],
  targetConfigs: { 'node-1': v3, 'node-2': v3 },
};
const s2 = await post(`${BASE(PORTS.control)}/releases/submit`, planR2);
check('复用发布 ID 的新一轮提交成功', s2.status === 200);
const r2 = await cacheStats();
const r2Epoch = r2.activeEpoch;
check('新轮 epoch 严格大于旧轮', typeof r2Epoch === 'number' && r2Epoch > r1Epoch,
  `${r2Epoch} > ${r1Epoch}`);
const r2Pinned = [...r2.pinnedKeys].sort();
check('新一轮重新快照保护集合', r2.pinned === r2.resident);
// 推完整个发布
await post(`${BASE(PORTS.control)}/releases/verify`, {});
await post(`${BASE(PORTS.control)}/releases/advance`, {});
await waitFor('node-2 切到 v3', async () => (await get(`${BASE(PORTS.agent2)}/effective`)).body.version === 'v3', 5000);
await post(`${BASE(PORTS.control)}/releases/verify`, {});

// 阻塞下一次 end 直到连接断开：complete 先落盘终态，end 挂在缓存端，此时 SIGKILL 控制端
await post(`${BASE(PORTS.cache)}/__release/__hook`, { endBlockUntilClose: true });
const completePromise = post(`${BASE(PORTS.control)}/releases/complete`, {}, 8000);
await waitFor('控制端已落盘终态（end 窗口中）', async () => {
  const rel = (await get(`${BASE(PORTS.control)}/releases/current`)).body;
  return rel.status === 'completed';
}, 4000);
await crash(controlProc);
await completePromise.catch(() => undefined);
// 给被阻塞的连接一点时间感知对端关闭
await sleep(200);

// 共享缓存一直锁在旧发布
const stuck = await cacheStats();
check('收尾崩溃后缓存仍锁在旧轮保护', stuck.activeEpoch === r2Epoch && stuck.pinned === r2Pinned.length);
const stuckDisk = JSON.parse(fs.readFileSync(path.join(DATADIR, 'cache', 'releases.json'), 'utf8'));
check('保护状态已落盘（缓存自身重启也能恢复）',
  stuckDisk.activeEpoch === r2Epoch &&
  stuckDisk.releases.some((x: any) => x.epoch === r2Epoch && x.status === 'active'));

// 重启控制端：按已落盘的 completed 终态自动对账，解除保护
controlProc = launchControl('control-restart-B');
await waitPort(PORTS.control);
await waitFor('重启对账解除残留保护', async () => (await cacheActive()).active === false, 8000);
const afterBoot = await cacheStats();
check('重启后残留 pin 全部解除、常态淘汰恢复', afterBoot.pinned === 0 && afterBoot.activeEpoch === null);
const terminalRel = (await get(`${BASE(PORTS.control)}/releases/current`)).body;
check('本地状态保持已落盘的完成终态', terminalRel.status === 'completed' && terminalRel.epoch === r2Epoch);
// 缓存端落盘记录标记为 ended
const endedDisk = JSON.parse(fs.readFileSync(path.join(DATADIR, 'cache', 'releases.json'), 'utf8'));
check('缓存落盘记录已标记 ended',
  endedDisk.activeEpoch === null &&
  endedDisk.releases.some((x: any) => x.epoch === r2Epoch && x.status === 'ended'));

// =====================================================================
// 5. 下一轮可提交；旧轮迟到通知不得改变新轮保护
// =====================================================================
section('5. 复用发布 ID 的新轮次 + 旧轮迟到 start/end 通知防护');
const planR3 = {
  id: 'rel-hand', // 再次复用同一 ID
  batches: [['node-1'], ['node-2']],
  targetConfigs: { 'node-1': v2, 'node-2': v2 },
};
const s3 = await post(`${BASE(PORTS.control)}/releases/submit`, planR3);
check('解保护后下一轮（复用 ID）可以提交', s3.status === 200);
const r3 = await cacheStats();
const r3Epoch = r3.activeEpoch;
check('第三轮 epoch 继续单调递增', typeof r3Epoch === 'number' && r3Epoch > r2Epoch);
const r3Pinned = [...r3.pinnedKeys].sort();

// 5a. 旧轮（r2）迟到的 end：不得解除新轮保护
const lateEnd = await post(`${BASE(PORTS.cache)}/__release/end`, { releaseId: 'rel-hand', epoch: r2Epoch });
check('旧轮迟到 end 被识别为 stale 且不动当前保护',
  lateEnd.status === 200 && lateEnd.body.stale === true && lateEnd.body.unpinned === 0);
const afterLateEnd = await cacheStats();
check('迟到 end 后新轮保护状态与集合不变',
  afterLateEnd.activeEpoch === r3Epoch &&
  JSON.stringify([...afterLateEnd.pinnedKeys].sort()) === JSON.stringify(r3Pinned));

// 5b. 旧轮（r1、r2）迟到的 start：不得改变新轮保护
const lateStart1 = await post(`${BASE(PORTS.cache)}/__release/start`, { releaseId: 'rel-hand', epoch: r1Epoch });
const lateStart2 = await post(`${BASE(PORTS.cache)}/__release/start`, { releaseId: 'rel-hand', epoch: r2Epoch });
check('旧轮迟到 start 一律拒绝（stale）',
  lateStart1.status === 409 && lateStart1.body.stale === true &&
  lateStart2.status === 409 && lateStart2.body.stale === true);
const afterLateStart = await cacheStats();
check('迟到 start 后新轮保护状态与集合不变',
  afterLateStart.activeEpoch === r3Epoch &&
  JSON.stringify([...afterLateStart.pinnedKeys].sort()) === JSON.stringify(r3Pinned));

// 5c. 同 epoch 重复 start 仍然幂等（控制端重发场景）
const sameStart = await post(`${BASE(PORTS.cache)}/__release/start`, { releaseId: 'rel-hand', epoch: r3Epoch });
check('当前轮重发 start 幂等且集合不变',
  sameStart.status === 200 && sameStart.body.idempotent === true &&
  JSON.stringify([...sameStart.body.pinned].sort()) === JSON.stringify(r3Pinned));

// 5d. 代理保护闸门在真实发布链路中生效：本轮配置只在保护期内应用，
//     且保护持续到本轮终态。r3 提交时自动推送第一批（node-1 -> v2）。
await waitFor('node-1 在保护期内切到 r3 目标 v2',
  async () => (await get(`${BASE(PORTS.agent1)}/effective`)).body.version === 'v2', 5000);
const eff1R3 = (await get(`${BASE(PORTS.agent1)}/effective`)).body;
check('保护期内首批配置已应用（版本与 fence 均更新）', eff1R3.version === 'v2' && eff1R3.fence > 1);
// node-2 仍是上一轮 v3，尚未收到第二批（批次纪律）
const eff2Pending = (await get(`${BASE(PORTS.agent2)}/effective`)).body;
check('第二批节点在本批推送前保持原版本', eff2Pending.version === 'v3');
// 回退结束本轮：保护应持续到回退终态才解除
const rb = await post(`${BASE(PORTS.control)}/releases/rollback`, {});
check('回退完成并全部核实', rb.status === 200 && rb.body.release.status === 'rolled_back');
const afterRb = await cacheStats();
check('保护持续到回退终态才解除', afterRb.activeEpoch === null && afterRb.pinned === 0);
const back1 = (await get(`${BASE(PORTS.agent1)}/effective`)).body;
check('回退后节点恢复起始版本 v1', back1.version === 'v1');

// 5e. 终态之后再收到本轮迟到 end：无害且不影响后续
const lateEndR3 = await post(`${BASE(PORTS.cache)}/__release/end`, { releaseId: 'rel-hand', epoch: r3Epoch });
check('终态后迟到 end 被幂等吸收', lateEndR3.status === 200 && lateEndR3.body.stale === true);

// =====================================================================
// 6. 缓存端自身重启：保护从落盘恢复，代理仍可读
// =====================================================================
section('6. 缓存端重启后保护状态恢复（控制端停机场景补充）');
const planR4 = {
  id: 'rel-hand',
  batches: [['node-1'], ['node-2']],
  targetConfigs: { 'node-1': v3, 'node-2': v3 },
};
const s4 = await post(`${BASE(PORTS.control)}/releases/submit`, planR4);
check('第四轮提交成功', s4.status === 200);
const r4 = await cacheStats();
const r4Epoch = r4.activeEpoch;
const r4Pinned = [...r4.pinnedKeys].sort();
const cacheIdx = children.findIndex((c) => (c as any).spawnargs?.includes('cache/server.js'));
const cacheProc = children[cacheIdx];
await stop(cacheProc);
children.splice(cacheIdx, 1);
const rebornCache = launch('cache-reborn', 'cache/server.js', [
  '--port', String(PORTS.cache),
  '--capacity', String(CAPACITY),
  '--data-dir', path.join(DATADIR, 'cache'),
]);
await waitPort(PORTS.cache);
const restored = await cacheActive();
check('缓存重启后保护期与 pin 集合从落盘恢复',
  restored.active === true && restored.epoch === r4Epoch &&
  JSON.stringify([...restored.pinned].sort()) === JSON.stringify(r4Pinned));
// 条目内容丢失但冷读可重新回源完成；代理读取不受影响
const restoredRead = await agentRead(PORTS.agent1, 'dep/team/sdk.json');
check('缓存重启后代理冷读仍完成', !!restoredRead.content);
void rebornCache;
// 收尾：回退解除保护
await post(`${BASE(PORTS.control)}/releases/rollback`, {});
await waitFor('回退后保护解除', async () => (await cacheActive()).active === false, 6000);

// ---------- 收尾 ----------
await stopAll();
// 部分测试钩子（end 阻塞监听）可能残留句柄，断言完成后显式退出
setTimeout(() => process.exit(failures.length ? 1 : 0), 300).unref();
console.log('\n════════════════════════════════════════════════════════');
console.log(`交接专项：通过 ${passed} 项，失败 ${failures.length} 项`);
if (failures.length) {
  console.log('失败项:');
  for (const f of failures) console.log(`  - ${f}`);
  process.exit(1);
}
console.log('全部交接场景验证通过 ✔');
console.log('════════════════════════════════════════════════════════');

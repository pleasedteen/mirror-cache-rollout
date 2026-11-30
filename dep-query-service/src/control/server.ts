/**
 * 控制端：发布控制服务（单实例状态机）
 *
 * 发布生命周期：
 *   submit -> running(forward) --pause--> paused --resume--> running
 *   所有批次核实生效 -> complete -> completed
 *   任意非终态 -> rollback -> 全部节点恢复起始版本并核实 -> rolled_back
 *
 * 可靠性：
 * - 全部状态原子写入本地 JSON（data/control/release.json），
 *   fence 在发请求前分配并落盘；进程崩溃重启后可凭状态重新核实、续推或回退。
 * - 节点注册信息持久化到 nodes.json，控制端重启不丢失节点地址。
 * - 推送应答丢失不影响正确性：节点实际生效以 /effective 核实为准。
 *
 * 推进规则：
 * - 同一时间只允许一轮未结束的发布；
 * - 发布未暂停、且当前批所有节点核实生效后，才能推进下一批；
 * - 所有批次核实后才能确认完成。
 */
import fs from 'node:fs';
import path from 'node:path';
import { parseArgs, atomicWriteJson, readJsonOr, ensureDir, nowIso } from '../common/util';
import { getJson, postJson, readJsonBody, sendJson, startServer, waitHealthy } from '../common/http';
import type { AgentConfig, EffectiveResponse } from '../common/types';

const args = parseArgs(process.argv.slice(2));
const port = Number(args.port ?? 0);
const dataDir = path.resolve(args['data-dir'] ?? './data/control');
const cacheUrl = args.cache ? args.cache.replace(/\/$/, '') : null;
ensureDir(dataDir);

type ReleaseStatus = 'running' | 'paused' | 'completed' | 'rolled_back';
type Phase = 'forward' | 'rollback';
type NodeStatus =
  | 'pending'
  | 'push_failed'
  | 'verified'
  | 'rollback_pending'
  | 'rollback_failed'
  | 'rollback_verified';

interface NodeRuntime {
  nodeId: string;
  status: NodeStatus;
  targetVersion: string;
  lastAttemptFence: number | null;
  observedVersion: string | null;
  observedFence: number | null;
  verifiedAt: string | null;
  lastError: string | null;
}

interface NodeSnapshot {
  fence: number;
  config: AgentConfig | null;
}

interface ReleaseEvent {
  t: string;
  type: string;
  detail: string;
}

interface ReleaseState {
  id: string;
  createdAt: string;
  updatedAt: string;
  status: ReleaseStatus;
  phase: Phase;
  nextFence: number;
  currentBatch: number;
  batches: NodeRuntime[][];
  targetConfigs: Record<string, AgentConfig>;
  startSnapshots: Record<string, NodeSnapshot>;
  events: ReleaseEvent[];
}

interface RegistryEntry {
  url: string;
  lastRegisterAt: string;
}

const stateFile = path.join(dataDir, 'release.json');
const registryFile = path.join(dataDir, 'nodes.json');
const baselineFile = path.join(dataDir, 'baseline.json');
let registry = readJsonOr<Record<string, RegistryEntry>>(registryFile, {});
let release = readJsonOr<ReleaseState | null>(stateFile, null);
/**
 * 全局基线：每个节点首次出现在发布中时捕获的起始配置。
 * 任何一轮发布的回退都以基线为准，保证“回退完成后恢复各自的起始版本”，
 * 而不是回到上一轮发布的版本。
 */
let baseline = readJsonOr<Record<string, NodeSnapshot>>(baselineFile, {});

function saveRegistry(): void {
  atomicWriteJson(registryFile, registry);
}

function saveBaseline(): void {
  atomicWriteJson(baselineFile, baseline);
}

function logEvent(rel: ReleaseState, type: string, detail: string): void {
  rel.events.push({ t: nowIso(), type, detail });
  if (rel.events.length > 200) rel.events = rel.events.slice(-200);
}

function persist(rel: ReleaseState): void {
  rel.updatedAt = nowIso();
  atomicWriteJson(stateFile, rel);
}

function active(): ReleaseState | null {
  if (!release) return null;
  return release.status === 'completed' || release.status === 'rolled_back' ? null : release;
}

function allNodeRefs(rel: ReleaseState): NodeRuntime[] {
  return rel.batches.flat();
}

function findNode(rel: ReleaseState, nodeId: string): NodeRuntime | undefined {
  return allNodeRefs(rel).find((n) => n.nodeId === nodeId);
}

function isVerified(n: NodeRuntime): boolean {
  return n.status === 'verified';
}

function isRollbackVerified(n: NodeRuntime): boolean {
  return n.status === 'rollback_verified';
}

function sameConfig(a: AgentConfig | null, b: AgentConfig | null): boolean {
  if (a === null || b === null) return a === b;
  return a.version === b.version && JSON.stringify(a.routes) === JSON.stringify(b.routes);
}

/** 向单个节点推送配置，fence 先分配落盘再发请求（崩溃安全） */
async function pushToNode(rel: ReleaseState, nr: NodeRuntime, config: AgentConfig): Promise<void> {
  const entry = registry[nr.nodeId];
  const fence = rel.nextFence++;
  nr.lastAttemptFence = fence;
  persist(rel);
  if (!entry) {
    nr.status = rel.phase === 'rollback' ? 'rollback_failed' : 'push_failed';
    nr.lastError = '节点未注册';
    persist(rel);
    return;
  }
  try {
    const r = await postJson(`${entry.url}/config`, { fence, config }, 2500);
    if (r.status === 200) {
      nr.status = rel.phase === 'rollback' ? 'rollback_pending' : 'pending';
      nr.lastError = null;
    } else {
      nr.status = rel.phase === 'rollback' ? 'rollback_failed' : 'push_failed';
      nr.lastError = `节点返回 ${r.status}: ${r.body.slice(0, 160)}`;
    }
  } catch (err) {
    // 应答可能丢失：节点也许已生效，保持待核实状态，由 verify 探活确认
    nr.status = rel.phase === 'rollback' ? 'rollback_failed' : 'push_failed';
    nr.lastError = `推送异常（应答可能丢失）: ${String((err as Error).message ?? err)}`;
  }
  persist(rel);
}

/** 核实一批节点的实际生效版本；无法探活的节点保持待确认 */
async function verifyBatch(rel: ReleaseState, batch: NodeRuntime[]): Promise<boolean> {
  for (const nr of batch) {
    if (isVerified(nr)) continue;
    const entry = registry[nr.nodeId];
    if (!entry) {
      nr.lastError = '待确认：节点未注册';
      continue;
    }
    try {
      const eff = await getJson<EffectiveResponse>(`${entry.url}/effective`, 1800);
      nr.observedVersion = eff.version;
      nr.observedFence = eff.fence;
      const fenceOk = nr.lastAttemptFence === null || eff.fence >= nr.lastAttemptFence;
      if (rel.phase === 'rollback') {
        const start = baseline[nr.nodeId]?.config ?? null;
        if (fenceOk && sameConfig({ version: eff.version, routes: eff.routes } as AgentConfig, start)) {
          nr.status = 'rollback_verified';
          nr.verifiedAt = nowIso();
          nr.lastError = null;
        } else {
          nr.status = 'rollback_failed';
          nr.lastError = `待确认：当前 ${eff.version} 与起始版本 ${start?.version ?? '?'} 不一致`;
        }
      } else if (fenceOk && eff.version === nr.targetVersion) {
        nr.status = 'verified';
        nr.verifiedAt = nowIso();
        nr.lastError = null;
      } else {
        nr.status = nr.status === 'verified' ? 'verified' : 'pending';
        nr.lastError = `待确认：当前 ${eff.version}(fence ${eff.fence})，目标 ${nr.targetVersion}`;
      }
    } catch (err) {
      // 探活失败：不覆盖既有观察值，展示“待确认”
      nr.lastError = `待确认：探活失败 ${String((err as Error).message ?? err)}`;
      if (rel.phase === 'rollback' && nr.status !== 'rollback_verified') nr.status = 'rollback_failed';
      else if (nr.status !== 'verified') nr.status = 'push_failed';
    }
  }
  persist(rel);
  return batch.every((n) => (rel.phase === 'rollback' ? isRollbackVerified(n) : isVerified(n)));
}

async function notifyCacheReleaseEnd(rel: ReleaseState): Promise<void> {
  if (!cacheUrl) return;
  try {
    await postJson(`${cacheUrl}/__release/end`, { releaseId: rel.id }, 2000);
  } catch (err) {
    logEvent(rel, 'cache_end_failed', String((err as Error).message ?? err));
  }
}

const server = startServer(async (req, res, url) => {
  if (req.method === 'GET' && url.pathname === '/__health') {
    sendJson(res, 200, { ok: true, activeRelease: active()?.id ?? null });
    return;
  }

  // 代理自注册（控制端重启后代理也会周期性重试注册）
  if (req.method === 'POST' && url.pathname === '/nodes/register') {
    const body = await readJsonBody<{ nodeId?: string; url?: string }>(req);
    if (!body.nodeId || !body.url) {
      sendJson(res, 400, { error: '需要 {nodeId,url}' });
      return;
    }
    registry[body.nodeId] = { url: body.url.replace(/\/$/, ''), lastRegisterAt: nowIso() };
    saveRegistry();
    sendJson(res, 200, { ok: true });
    return;
  }

  if (req.method === 'GET' && url.pathname === '/nodes') {
    sendJson(res, 200, registry);
    return;
  }

  // 代理拉取自身当前应生效配置（控制端重启后的补推通道）
  if (req.method === 'GET' && url.pathname.startsWith('/configs/')) {
    const nodeId = decodeURIComponent(url.pathname.slice('/configs/'.length));
    const rel = active();
    if (!rel) {
      sendJson(res, 404, { error: '无活动发布' });
      return;
    }
    const nr = findNode(rel, nodeId);
    if (!nr) {
      sendJson(res, 404, { error: '节点不属于当前发布' });
      return;
    }
    const config =
      rel.phase === 'rollback' ? baseline[nodeId]?.config ?? null : rel.targetConfigs[nodeId];
    sendJson(res, 200, { fence: nr.lastAttemptFence ?? 0, config });
    return;
  }

  if (req.method === 'GET' && url.pathname === '/releases/current') {
    if (!release) {
      sendJson(res, 404, { error: '无发布记录' });
      return;
    }
    sendJson(res, 200, release);
    return;
  }

  if (req.method === 'GET' && url.pathname.startsWith('/releases/')) {
    const id = decodeURIComponent(url.pathname.slice('/releases/'.length));
    if (!release || release.id !== id) {
      sendJson(res, 404, { error: `发布不存在: ${id}` });
      return;
    }
    sendJson(res, 200, release);
    return;
  }

  // ---- 提交发布 ----
  if (req.method === 'POST' && url.pathname === '/releases/submit') {
    if (active()) {
      sendJson(res, 409, { error: `已有进行中的发布: ${active()!.id}，请先完成或回退` });
      return;
    }
    const body = await readJsonBody<{
      id?: string;
      batches: string[][];
      targetConfigs: Record<string, AgentConfig>;
    }>(req);
    if (!body.batches?.length || !body.targetConfigs) {
      sendJson(res, 400, { error: '需要 {id?, batches:string[][], targetConfigs}' });
      return;
    }
    const allNodes = body.batches.flat();
    if (new Set(allNodes).size !== allNodes.length) {
      sendJson(res, 400, { error: '节点在批次中重复出现' });
      return;
    }
    for (const n of allNodes) {
      if (!body.targetConfigs[n]) {
        sendJson(res, 400, { error: `缺少节点 ${n} 的目标配置` });
        return;
      }
      if (!registry[n]) {
        sendJson(res, 400, { error: `节点 ${n} 尚未注册` });
        return;
      }
    }

    // 捕获各节点当前配置；首次出现的节点写入全局基线（回退的最终目标）
    const snapshots: Record<string, NodeSnapshot> = {};
    let maxFence = 0;
    for (const n of allNodes) {
      try {
        const cur = await getJson<{ fence: number; config: AgentConfig | null }>(
          `${registry[n].url}/config`,
          2000,
        );
        snapshots[n] = { fence: cur.fence, config: cur.config };
        maxFence = Math.max(maxFence, cur.fence);
        if (!baseline[n]) {
          baseline[n] = { fence: cur.fence, config: cur.config };
          saveBaseline();
        }
      } catch (err) {
        sendJson(res, 400, { error: `无法读取节点 ${n} 的起始配置: ${String((err as Error).message ?? err)}` });
        return;
      }
    }

    const rel: ReleaseState = {
      id: body.id ?? `rel-${Date.now()}`,
      createdAt: nowIso(),
      updatedAt: nowIso(),
      status: 'running',
      phase: 'forward',
      nextFence: maxFence + 1,
      currentBatch: 0,
      batches: body.batches.map((batch) =>
        batch.map((nodeId) => ({
          nodeId,
          status: 'pending' as NodeStatus,
          targetVersion: body.targetConfigs[nodeId].version,
          lastAttemptFence: null,
          observedVersion: null,
          observedFence: null,
          verifiedAt: null,
          lastError: null,
        })),
      ),
      targetConfigs: body.targetConfigs,
      startSnapshots: snapshots,
      events: [],
    };

    // 通知缓存端进入发布期：pin 住当前已驻留条目
    if (cacheUrl) {
      try {
        const r = await postJson(`${cacheUrl}/__release/start`, { releaseId: rel.id }, 2000);
        if (r.status !== 200) throw new Error(r.body);
      } catch (err) {
        sendJson(res, 502, { error: `缓存端进入发布期失败: ${String((err as Error).message ?? err)}` });
        return;
      }
    }

    release = rel;
    logEvent(rel, 'submit', `批次 ${rel.batches.length} 个，节点 ${allNodes.length} 个`);
    persist(rel);
    // 自动推送第一批
    for (const nr of rel.batches[0]) await pushToNode(rel, nr, rel.targetConfigs[nr.nodeId]);
    sendJson(res, 200, rel);
    return;
  }

  const rel = active();
  if (!rel) {
    sendJson(res, 409, { error: '没有进行中的发布' });
    return;
  }
  const action = url.pathname.split('/').pop();

  // ---- 推送当前批（失败重试/崩溃续推） ----
  if (req.method === 'POST' && action === 'push') {
    const batch = rel.batches[rel.currentBatch];
    if (rel.phase === 'rollback') {
      for (const nr of allNodeRefs(rel)) {
        if (!isRollbackVerified(nr)) {
          const start = baseline[nr.nodeId]?.config ?? null;
          if (start) await pushToNode(rel, nr, start);
        }
      }
    } else {
      for (const nr of batch) {
        if (!isVerified(nr)) await pushToNode(rel, nr, rel.targetConfigs[nr.nodeId]);
      }
    }
    sendJson(res, 200, rel);
    return;
  }

  // ---- 核实当前批（回退阶段核实全部节点） ----
  if (req.method === 'POST' && action === 'verify') {
    const ok =
      rel.phase === 'rollback'
        ? await verifyBatch(rel, allNodeRefs(rel))
        : await verifyBatch(rel, rel.batches[rel.currentBatch]);
    sendJson(res, 200, { ok, release: rel });
    return;
  }

  // ---- 推进下一批 ----
  if (req.method === 'POST' && action === 'advance') {
    if (rel.phase === 'rollback') {
      sendJson(res, 409, { error: '回退阶段不能推进批次' });
      return;
    }
    if (rel.status === 'paused') {
      sendJson(res, 409, { error: '发布已暂停，请先 resume' });
      return;
    }
    const ok = await verifyBatch(rel, rel.batches[rel.currentBatch]);
    if (!ok) {
      sendJson(res, 409, { error: '当前批尚有节点未核实生效（见状态中的待确认）', release: rel });
      return;
    }
    if (rel.currentBatch >= rel.batches.length - 1) {
      sendJson(res, 409, { error: '已是最后一批，请调用 complete 确认完成' });
      return;
    }
    rel.currentBatch++;
    logEvent(rel, 'advance', `推进到第 ${rel.currentBatch + 1}/${rel.batches.length} 批`);
    persist(rel);
    for (const nr of rel.batches[rel.currentBatch]) {
      await pushToNode(rel, nr, rel.targetConfigs[nr.nodeId]);
    }
    sendJson(res, 200, rel);
    return;
  }

  // ---- 暂停 / 继续 ----
  if (req.method === 'POST' && action === 'pause') {
    if (rel.status !== 'running') {
      sendJson(res, 409, { error: `状态 ${rel.status} 不可暂停` });
      return;
    }
    rel.status = 'paused';
    logEvent(rel, 'pause', '暂停推送，节点版本保持不变');
    persist(rel);
    sendJson(res, 200, rel);
    return;
  }

  if (req.method === 'POST' && action === 'resume') {
    if (rel.status !== 'paused') {
      sendJson(res, 409, { error: `状态 ${rel.status} 不可继续` });
      return;
    }
    rel.status = 'running';
    logEvent(rel, 'resume', '继续发布');
    persist(rel);
    sendJson(res, 200, rel);
    return;
  }

  // ---- 确认完成 ----
  if (req.method === 'POST' && action === 'complete') {
    if (rel.phase !== 'forward') {
      sendJson(res, 409, { error: '回退阶段请等待回退核实自动结束' });
      return;
    }
    if (rel.status === 'paused') {
      sendJson(res, 409, { error: '暂停状态不能确认完成，请先 resume' });
      return;
    }
    const ok = await verifyBatch(rel, allNodeRefs(rel));
    if (!ok) {
      sendJson(res, 409, { error: '仍有节点未核实生效，不能确认完成', release: rel });
      return;
    }
    rel.status = 'completed';
    logEvent(rel, 'complete', '全部批次核实生效，发布完成');
    persist(rel);
    await notifyCacheReleaseEnd(rel);
    sendJson(res, 200, rel);
    return;
  }

  // ---- 回退 ----
  if (req.method === 'POST' && action === 'rollback') {
    if (rel.phase === 'rollback') {
      sendJson(res, 409, { error: '已在回退中，可继续 push/verify' });
      return;
    }
    rel.phase = 'rollback';
    rel.status = 'running';
    logEvent(rel, 'rollback', '开始回退到各节点起始版本');
    persist(rel);
    for (const nr of allNodeRefs(rel)) {
      const start = baseline[nr.nodeId]?.config ?? null;
      if (start) await pushToNode(rel, nr, start);
    }
    const ok = await verifyBatch(rel, allNodeRefs(rel));
    if (ok) {
      rel.status = 'rolled_back';
      logEvent(rel, 'rollback_done', '全部节点已恢复起始版本并核实');
      persist(rel);
      await notifyCacheReleaseEnd(rel);
    }
    sendJson(res, 200, { ok, release: rel });
    return;
  }

  sendJson(res, 404, { error: `未知操作: ${url.pathname}` });
}, port);

// 启动恢复：记录重启事件，不自动推送，由值班人员核实后续推/回退
if (release && (release.status === 'running' || release.status === 'paused')) {
  logEvent(release, 'control_restarted', `检测到未完成发布 ${release.id}，等待重新核实后续推`);
  persist(release);
}

waitHealthy(port || (server.address() as { port: number }).port).then(() => {
  const actual = (server.address() as { port: number }).port;
  try {
    fs.writeFileSync(path.join(dataDir, 'control.port'), String(actual));
  } catch {
    /* 忽略 */
  }
  console.log(
    JSON.stringify({
      role: 'control',
      port: actual,
      activeRelease: active()?.id ?? null,
      registeredNodes: Object.keys(registry),
    }),
  );
});

function shutdown(): void {
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 500).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

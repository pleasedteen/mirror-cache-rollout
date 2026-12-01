/**
 * 代理端：独立运行的只读查询节点
 *
 * 启动参数：
 *   --node-id   节点 ID（与发布计划中的节点对应）
 *   --port      监听端口
 *   --data-dir  本地持久化目录（配置快照落盘，控制端停机仍可服务）
 *   --control   控制端地址（可选，用于启动/定时拉取补漏）
 *   --cache     全组共享缓存端地址
 *
 * 关键语义：
 * 1. 每次 /read 在“收到请求的瞬间”捕获配置快照；路由匹配与镜像地址
 *    全部基于该快照，处理途中即使发生配置切换，返回的仍是原选中镜像的内容。
 * 2. 配置带单调递增 fence：只接受更大的 fence（迟到的旧发布请求无法改动版本）。
 * 3. 配置先原子落盘再生效，重启后以本地持久化配置继续服务。
 */
import fs from 'node:fs';
import path from 'node:path';
import { parseArgs, atomicWriteJson, readJsonOr, ensureDir, sleep } from '../common/util';
import { openStream, postJson, readJsonBody, request, sendJson, startServer, waitHealthy } from '../common/http';
import { matchRoute } from '../common/routing';
import type { AgentConfig, AgentReadResponse, CacheGetResponse, EffectiveResponse } from '../common/types';

const args = parseArgs(process.argv.slice(2));
const nodeId = args['node-id'] ?? `agent-${process.pid}`;
const port = Number(args.port ?? 0);
const dataDir = path.resolve(args['data-dir'] ?? `./data/${nodeId}`);
const controlUrl = args.control ? args.control.replace(/\/$/, '') : null;
const cacheUrl = args.cache ? args.cache.replace(/\/$/, '') : null;
ensureDir(dataDir);

interface PersistedState {
  fence: number;
  config: AgentConfig | null;
  /** 最近一次接受配置的时间，便于观察 */
  appliedAt: string | null;
}

const stateFile = path.join(dataDir, 'config.json');
let state: PersistedState = readJsonOr<PersistedState>(stateFile, { fence: 0, config: null, appliedAt: null });

const stats = {
  totalReads: 0,
  streamReads: 0,
  cacheHits: 0,
  upstreamReads: 0,
  coalescedReads: 0,
  rejectedStaleConfigs: 0,
  rejectedStaleRequests: 0,
};

function persist(): void {
  atomicWriteJson(stateFile, state);
}

/** 应用新配置：fence 必须严格递增，否则拒绝（迟到旧请求不可改动版本） */
function applyConfig(fence: number, config: AgentConfig): boolean {
  if (fence <= state.fence) {
    stats.rejectedStaleConfigs++;
    return false;
  }
  state = { fence, config, appliedAt: new Date().toISOString() };
  persist();
  return true;
}

const server = startServer(async (req, res, url) => {
  if (req.method === 'GET' && url.pathname === '/__health') {
    sendJson(res, 200, { ok: true, nodeId, fence: state.fence, version: state.config?.version ?? null });
    return;
  }

  // 控制端下发配置（也可由控制端直接调用）
  if (req.method === 'POST' && url.pathname === '/config') {
    const body = await readJsonBody<{ fence: number; config: AgentConfig }>(req);
    if (typeof body.fence !== 'number' || !body.config || !Array.isArray(body.config.routes)) {
      sendJson(res, 400, { error: '需要 {fence:number, config:AgentConfig}' });
      return;
    }
    const accepted = applyConfig(body.fence, body.config);
    sendJson(res, accepted ? 200 : 409, {
      nodeId,
      accepted,
      fence: state.fence,
      reason: accepted ? undefined : `过期 fence=${body.fence}，当前 fence=${state.fence}`,
    });
    return;
  }

  // 控制端核实节点实际生效版本
  if (req.method === 'GET' && url.pathname === '/effective') {
    const out: EffectiveResponse = {
      nodeId,
      fence: state.fence,
      version: state.config?.version ?? 'UNCONFIGURED',
      routes: state.config?.routes ?? [],
    };
    sendJson(res, 200, out);
    return;
  }

  // 返回完整持久化配置（含镜像地址表），控制端提交发布时据此捕获起始配置
  if (req.method === 'GET' && url.pathname === '/config') {
    sendJson(res, 200, { fence: state.fence, config: state.config, appliedAt: state.appliedAt });
    return;
  }

  if (req.method === 'GET' && url.pathname === '/__stats') {
    sendJson(res, 200, {
      nodeId, ...stats, currentFence: state.fence,
      currentVersion: state.config?.version ?? null,
      pid: process.pid, rssBytes: process.memoryUsage().rss,
    });
    return;
  }

  if (req.method === 'GET' && url.pathname === '/read') {
    const key = url.searchParams.get('key') ?? '';
    if (!key) {
      sendJson(res, 400, { error: '缺少 key 查询参数' });
      return;
    }
    // ★ 收到请求的瞬间捕获配置快照；此后全程只用 snap，不受切换影响
    const snap: PersistedState = state;
    if (!snap.config) {
      sendJson(res, 503, { error: '节点尚未收到任何配置' });
      return;
    }
    const rule = matchRoute(snap.config, key);
    if (!rule) {
      sendJson(res, 404, { error: `键 ${key} 无匹配路由（版本 ${snap.config.version}）` });
      return;
    }
    const mirrorName = rule.mirror;
    const endpoint = snap.config.mirrors[mirrorName];
    if (!endpoint) {
      sendJson(res, 502, { error: `快照中缺少镜像地址: ${mirrorName}` });
      return;
    }

    stats.totalReads++;
    let cacheResp: CacheGetResponse;
    try {
      if (!cacheUrl) throw new Error('未配置缓存端地址');
      const r = await postJson(
        `${cacheUrl}/get`,
        { mirror: mirrorName, key, base: endpoint.base },
        5000,
      );
      if (r.status !== 200) throw new Error(`缓存端返回 ${r.status}: ${r.body.slice(0, 160)}`);
      cacheResp = JSON.parse(r.body) as CacheGetResponse;
    } catch (err) {
      sendJson(res, 502, { error: `取数失败: ${String((err as Error).message ?? err)}` });
      return;
    }
    if (cacheResp.source === 'cache') stats.cacheHits++;
    else if (cacheResp.source === 'coalesced') stats.coalescedReads++;
    else stats.upstreamReads++;

    const out: AgentReadResponse = {
      nodeId,
      key,
      mirror: mirrorName,
      version: snap.config.version,
      fence: snap.fence,
      content: cacheResp.content,
    };
    sendJson(res, 200, out);
    return;
  }

  // 大对象流式读取：与 /read 同一处同步捕获快照，路由全程只看快照
  if (req.method === 'GET' && url.pathname === '/stream') {
    const key = url.searchParams.get('key') ?? '';
    if (!key) {
      sendJson(res, 400, { error: '缺少 key 查询参数' });
      return;
    }
    // ★ 与 /read 完全一致：收到请求的瞬间捕获配置快照
    const snap: PersistedState = state;
    if (!snap.config) {
      sendJson(res, 503, { error: '节点尚未收到任何配置' });
      return;
    }
    const rule = matchRoute(snap.config, key);
    if (!rule) {
      sendJson(res, 404, { error: `键 ${key} 无匹配路由（版本 ${snap.config.version}）` });
      return;
    }
    const mirrorName = rule.mirror;
    const endpoint = snap.config.mirrors[mirrorName];
    if (!endpoint) {
      sendJson(res, 502, { error: `快照中缺少镜像地址: ${mirrorName}` });
      return;
    }

    stats.totalReads++;
    stats.streamReads++;
    if (!cacheUrl) {
      sendJson(res, 502, { error: '未配置缓存端地址' });
      return;
    }
    let upstream: Awaited<ReturnType<typeof openStream>>;
    try {
      upstream = await openStream(
        'POST',
        `${cacheUrl}/stream`,
        { mirror: mirrorName, key, base: endpoint.base },
        30000,
      );
    } catch (err) {
      sendJson(res, 502, { error: `取数失败: ${String((err as Error).message ?? err)}` });
      return;
    }
    if (!upstream.stream) {
      res.writeHead(upstream.status, { 'content-type': 'application/json; charset=utf-8' });
      res.end(upstream.errorBody);
      return;
    }
    // 首块透传：响应头立刻下发，之后按缓存端的块节奏转发，全程不缓冲整对象
    res.writeHead(upstream.status, {
      'content-type': 'application/octet-stream',
      ...(upstream.headers['content-length']
        ? { 'content-length': upstream.headers['content-length'] }
        : {}),
      'x-dep-node': nodeId,
      'x-dep-mirror': mirrorName,
      'x-dep-key': key,
      'x-dep-version': snap.config.version,
      'x-dep-fence': String(snap.fence),
      'x-dep-source': String(upstream.headers['x-dep-source'] ?? ''),
    });
    // 慢客户端背压由管道自然传播回缓存端与镜像端；断开则拆除上游连接
    upstream.stream.on('data', (chunk: Buffer) => {
      if (!res.write(chunk)) upstream.stream!.pause();
    });
    res.on('drain', () => upstream.stream!.resume());
    upstream.stream.on('end', () => res.end());
    upstream.stream.on('error', (err) => res.destroy(err));
    res.on('close', () => {
      if (!res.writableEnded) upstream.stream!.destroy();
    });
    return;
  }

  sendJson(res, 404, { error: 'not found' });
}, port);

/** 定时向控制端拉取配置：控制端重启后可借此补推，控制端停机则静默跳过 */
async function pullLoop(): Promise<void> {
  while (true) {
    await sleep(1000);
    if (!controlUrl) continue;
    try {
      const selfUrl = `http://127.0.0.1:${(server.address() as { port: number }).port}`;
      await postJson(`${controlUrl}/nodes/register`, { nodeId, url: selfUrl }, 1500);
      const r = await request('GET', `${controlUrl}/configs/${encodeURIComponent(nodeId)}`, undefined, 1500);
      if (r.status === 200) {
        const body = JSON.parse(r.body) as { fence: number; config: AgentConfig } | null;
        if (body && body.fence > state.fence && body.config) applyConfig(body.fence, body.config);
      }
    } catch {
      // 控制端停机：代理照常服务，忽略拉取失败
    }
  }
}

waitHealthy(port || (server.address() as { port: number }).port).then(() => {
  const actual = (server.address() as { port: number }).port;
  // 端口文件方便测试脚本发现节点
  try {
    fs.writeFileSync(path.join(dataDir, 'agent.port'), String(actual));
  } catch {
    /* 忽略 */
  }
  console.log(JSON.stringify({ role: 'agent', nodeId, port: actual, fence: state.fence, version: state.config?.version ?? null }));
  void pullLoop();
});

function shutdown(): void {
  persist();
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 500).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

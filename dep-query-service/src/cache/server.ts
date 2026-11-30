/**
 * 缓存端：全组共享的独立缓存守护进程
 *
 * 复合键：(mirror, key)。不同镜像上的同名键互不影响。
 *
 * 容量与淘汰：
 * - 驻留条目数上限由 --capacity 指定。
 * - 常态下冷读回源成功后：有空位直接放入；满额时淘汰最久未用条目（LRU）。
 * - 发布期间（/__release/start 到 /__release/end）：
 *   发布开始时已驻留的条目全部 pin 保留，并且计入上限；
 *   pin 条目绝不淘汰，容量满时冷读仍回源完成但不新增驻留。
 * - 发布结束后解除 pin，恢复常态 LRU 淘汰。
 *
 * 并发去重：同一复合键的并发冷读共享一次回源（single-flight），
 * 第一个请求回源，其余请求搭车返回同一份内容。
 */
import { parseArgs } from '../common/util';
import { readJsonBody, request, sendJson, startServer, waitHealthy } from '../common/http';
import type { CacheGetRequest, CacheGetResponse } from '../common/types';

const args = parseArgs(process.argv.slice(2));
const port = Number(args.port ?? 0);
const capacity = Number(args.capacity ?? 100);
const upstreamTimeout = Number(args['upstream-timeout'] ?? 4000);

interface Entry {
  mirror: string;
  key: string;
  content: string;
  insertedAt: number;
}

/** Map 的迭代顺序即插入顺序；读/写时 delete+set 即可维护 LRU 顺序 */
const entries = new Map<string, Entry>();
/** 正在回源的复合键 -> 进行中的 Promise，实现冷读单飞 */
const inflight = new Map<string, Promise<string>>();
/** pin 中的复合键集合（发布开始时已驻留的条目） */
const pinned = new Set<string>();
/** 发布 ID；非 null 表示当前处于发布期 */
let activeReleaseId: string | null = null;
/** 统计：回源次数（含被搭车的那一次） */
let upstreamCalls = 0;
let coalescedCalls = 0;

function composite(mirror: string, key: string): string {
  return `${mirror} ${key}`;
}

function touch(id: string): Entry | undefined {
  const e = entries.get(id);
  if (e) {
    entries.delete(id);
    entries.set(id, e);
  }
  return e;
}

function insertAfterUpstream(mirror: string, key: string, content: string): void {
  const id = composite(mirror, key);
  if (entries.has(id)) {
    entries.delete(id);
    entries.set(id, { mirror, key, content, insertedAt: Date.now() });
    return;
  }
  const e: Entry = { mirror, key, content, insertedAt: Date.now() };
  if (entries.size < capacity) {
    entries.set(id, e);
    return;
  }
  if (activeReleaseId !== null) {
    // 发布期：容量被 pin 条目占满时，冷读照常完成，但不新增驻留
    return;
  }
  // 常态满额：LRU 淘汰最久未用条目
  const oldest = entries.keys().next().value as string | undefined;
  if (oldest !== undefined) entries.delete(oldest);
  entries.set(id, e);
}

async function fetchUpstream(base: string, mirror: string, key: string): Promise<string> {
  const existing = inflight.get(composite(mirror, key));
  if (existing) {
    coalescedCalls++;
    return existing;
  }
  const p = (async () => {
    upstreamCalls++;
    const r = await request(
      'GET',
      `${base.replace(/\/$/, '')}/read/${encodeURI(key)}`,
      undefined,
      upstreamTimeout,
    );
    if (r.status !== 200) throw new Error(`镜像 ${mirror} 返回 ${r.status}: ${r.body.slice(0, 120)}`);
    return r.body;
  })();
  inflight.set(composite(mirror, key), p);
  try {
    return await p;
  } finally {
    inflight.delete(composite(mirror, key));
  }
}

const server = startServer(async (req, res, url) => {
  if (req.method === 'GET' && url.pathname === '/__health') {
    sendJson(res, 200, { ok: true });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/get') {
    const body = await readJsonBody<CacheGetRequest>(req);
    const { mirror, key, base } = body;
    if (!mirror || !key || !base) {
      sendJson(res, 400, { error: '需要 {mirror,key,base}' });
      return;
    }
    const id = composite(mirror, key);
    const hit = touch(id);
    let source: CacheGetResponse['source'];
    let content: string;
    if (hit) {
      source = 'cache';
      content = hit.content;
    } else {
      try {
        const wasInflight = inflight.has(id);
        content = await fetchUpstream(base, mirror, key);
        source = wasInflight ? 'coalesced' : 'upstream';
        insertAfterUpstream(mirror, key, content);
      } catch (err) {
        sendJson(res, 502, { error: `回源失败: ${String((err as Error).message ?? err)}` });
        return;
      }
    }
    const out: CacheGetResponse = { mirror, key, content, source };
    sendJson(res, 200, out);
    return;
  }

  // ---- 发布期驻留保护 ----

  if (req.method === 'POST' && url.pathname === '/__release/start') {
    const body = await readJsonBody<{ releaseId?: string }>(req);
    if (activeReleaseId !== null && activeReleaseId !== body.releaseId) {
      sendJson(res, 409, { error: `已有发布进行中: ${activeReleaseId}` });
      return;
    }
    activeReleaseId = body.releaseId ?? `r-${Date.now()}`;
    // 发布开始时已驻留的条目全部 pin（重复 start 为重发，取并集即可）
    for (const id of entries.keys()) pinned.add(id);
    sendJson(res, 200, { ok: true, releaseId: activeReleaseId, pinned: [...pinned] });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/__release/end') {
    const before = pinned.size;
    pinned.clear();
    activeReleaseId = null;
    sendJson(res, 200, { ok: true, unpinned: before, resident: entries.size });
    return;
  }

  if (req.method === 'GET' && url.pathname === '/__stats') {
    sendJson(res, 200, {
      capacity,
      resident: entries.size,
      pinned: pinned.size,
      activeReleaseId,
      upstreamCalls,
      coalescedCalls,
      entries: [...entries.keys()],
      pinnedKeys: [...pinned],
    });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/__stats/reset') {
    if (activeReleaseId !== null) {
      sendJson(res, 409, { error: '发布期间不允许重置缓存统计' });
      return;
    }
    entries.clear();
    inflight.clear();
    pinned.clear();
    upstreamCalls = 0;
    coalescedCalls = 0;
    sendJson(res, 200, { ok: true });
    return;
  }

  sendJson(res, 404, { error: 'not found' });
}, port);

waitHealthy(port || (server.address() as { port: number }).port).then(() => {
  const actual = (server.address() as { port: number }).port;
  console.log(JSON.stringify({ role: 'cache', port: actual, capacity }));
});

function shutdown(): void {
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 500).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

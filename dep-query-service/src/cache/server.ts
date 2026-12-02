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
 * 崩溃安全与轮次标识：
 * - 每轮发布带控制端分配的单调递增 epoch，与 releaseId 一起标识一次保护期。
 *   下一轮可以复用 releaseId，但 epoch 必然更大；旧轮迟到的 start/end 只按
 *   epoch 匹配，命中已结束记录即为过期通知，绝不改变当前轮的保护状态或集合。
 * - 保护期状态（epoch、releaseId、首次 pin 快照、状态）原子落盘到
 *   <data-dir>/releases.json；缓存端重启后恢复保护，代理仍可经缓存读取。
 * - 同一 epoch 的重复 start 是重发：沿用首次保护集合，不重新快照，
 *   因此发布期后填入驻留的条目不纳入保护。
 *
 * 并发去重：同一复合键的并发冷读共享一次回源（single-flight），
 * 第一个请求回源，其余请求搭车返回同一份内容。
 */
import fs from 'node:fs';
import path from 'node:path';
import { parseArgs, atomicWriteJson, readJsonOr, ensureDir, nowIso } from '../common/util';
import { readJsonBody, request, sendJson, startServer, waitHealthy } from '../common/http';
import type { CacheGetRequest, CacheGetResponse } from '../common/types';

const args = parseArgs(process.argv.slice(2));
const port = Number(args.port ?? 0);
const capacity = Number(args.capacity ?? 100);
const upstreamTimeout = Number(args['upstream-timeout'] ?? 4000);
const dataDir = path.resolve(args['data-dir'] ?? './data/cache');
ensureDir(dataDir);

interface Entry {
  mirror: string;
  key: string;
  content: string;
  insertedAt: number;
}

type ReleaseStatus = 'active' | 'ended';

interface ReleaseRecord {
  epoch: number;
  releaseId: string;
  status: ReleaseStatus;
  /** 首次保护生效时的 pin 快照，整个保护期不可变 */
  pinned: string[];
  startedAt: string;
  endedAt: string | null;
}

interface ReleaseStore {
  activeEpoch: number | null;
  releases: ReleaseRecord[];
}

/** Map 的迭代顺序即插入顺序；读/写时 delete+set 即可维护 LRU 顺序 */
const entries = new Map<string, Entry>();
/** 正在回源的复合键 -> 进行中的 Promise，实现冷读单飞 */
const inflight = new Map<string, Promise<string>>();
/** 当前保护期的 pin 集合（首次保护快照，重启后由落盘记录恢复） */
const pinned = new Set<string>();
/** 当前保护期轮次；null 表示无发布期 */
let activeEpoch: number | null = null;
let activeReleaseId: string | null = null;
/** 统计：回源次数（含被搭车的那一次） */
let upstreamCalls = 0;
let coalescedCalls = 0;
/** 测试钩子：让下一次 start/end 先等待（模拟交接窗口），一次性 */
let startDelayMs = 0;
let endDelayMs = 0;
/** 阻塞模式：下一次 end 在客户端连接断开前不生效（模拟控制端在收尾窗口突然退出） */
let endBlockUntilClose = false;

const storeFile = path.join(dataDir, 'releases.json');

function saveStore(): void {
  const store: ReleaseStore = {
    activeEpoch,
    releases: persistedReleases,
  };
  atomicWriteJson(storeFile, store);
}

function loadStore(): void {
  const store = readJsonOr<ReleaseStore | null>(storeFile, null);
  if (!store) return;
  persistedReleases = store.releases ?? [];
  const active = persistedReleases.find((r) => r.status === 'active');
  if (active && store.activeEpoch === active.epoch) {
    // 缓存重启：条目内容本身不持久化（冷读会重新回源），但保护期与 pin 集合恢复
    activeEpoch = active.epoch;
    activeReleaseId = active.releaseId;
    for (const id of active.pinned) pinned.add(id);
  } else if (store.activeEpoch !== null) {
    // 落盘状态不自洽：以记录为准，活动指针置空，等待控制端对账
    activeEpoch = null;
    activeReleaseId = null;
  }
}

/** 落盘的轮次记录（含已结束，用于识别迟到通知），最多保留 20 条 */
let persistedReleases: ReleaseRecord[] = [];

function findRecord(epoch: number): ReleaseRecord | undefined {
  return persistedReleases.find((r) => r.epoch === epoch);
}

function upsertRecord(record: ReleaseRecord): void {
  const i = persistedReleases.findIndex((r) => r.epoch === record.epoch);
  if (i >= 0) persistedReleases[i] = record;
  else persistedReleases.push(record);
  // 已结束记录只留最近 20 条，活动记录永不裁剪
  const activeOnes = persistedReleases.filter((r) => r.status === 'active');
  const endedOnes = persistedReleases
    .filter((r) => r.status === 'ended')
    .sort((a, b) => b.epoch - a.epoch)
    .slice(0, 20);
  persistedReleases = [...activeOnes, ...endedOnes].sort((a, b) => a.epoch - b.epoch);
}

/** 解除当前保护：清 pin、活动指针置空、记录落盘为 ended */
function clearProtection(record: ReleaseRecord, endedAt: string): void {
  record.status = 'ended';
  record.endedAt = endedAt;
  upsertRecord(record);
  activeEpoch = null;
  activeReleaseId = null;
  pinned.clear();
  saveStore();
}

function composite(mirror: string, key: string): string {
  return `${mirror} ${key}`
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
  if (activeEpoch !== null) {
    if (pinned.has(id)) {
      // 缓存重启后受保护键被冷读回填：优先挤出一个非 pin 的 LRU 条目
      const victim = [...entries.keys()].find((k) => !pinned.has(k));
      if (victim !== undefined) {
        entries.delete(victim);
        entries.set(id, e);
      }
      // 驻留全是 pin：冷读照常完成，但不新增驻留
    }
    // 发布期满额：冷读照常完成，但不新增驻留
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

loadStore();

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
    const body = await readJsonBody<{ releaseId?: string; epoch?: number }>(req);
    const epoch = Number(body.epoch);
    const releaseId = body.releaseId ?? `r-${Date.now()}`;
    if (!Number.isInteger(epoch) || epoch <= 0) {
      sendJson(res, 400, { error: 'start 需要正整数 epoch（控制端分配的单调轮次号）' });
      return;
    }
    const known = findRecord(epoch);
    if (known) {
      if (known.status === 'active') {
        if (known.releaseId !== releaseId) {
          sendJson(res, 409, { error: `epoch ${epoch} 已属于发布 ${known.releaseId}`, stale: true });
          return;
        }
        // 同一轮次的重复 start（控制端重启/重发）：沿用首次保护集合，不重新快照
        if (startDelayMs > 0) startDelayMs = 0; // 幂等重发不消耗一次性钩子
        sendJson(res, 200, {
          ok: true,
          idempotent: true,
          releaseId: known.releaseId,
          epoch,
          pinned: [...known.pinned],
        });
        return;
      }
      // 该轮次已结束：迟到的旧轮 start，绝不改变任何当前保护状态
      sendJson(res, 409, { error: `epoch ${epoch} 的发布已结束，迟到的开始通知已忽略`, stale: true });
      return;
    }
    if (activeEpoch !== null) {
      if (epoch > activeEpoch) {
        // 新轮次 epoch 更大：控制端状态机保证旧轮已终态，自动接管并解除旧保护
        const old = findRecord(activeEpoch)!;
        clearProtection(old, nowIso());
      } else {
        sendJson(res, 409, {
          error: `已有发布进行中: epoch=${activeEpoch} release=${activeReleaseId}`,
          activeEpoch,
          stale: true,
        });
        return;
      }
    }
    // 首次保护生效：快照当前全部驻留条目；之后重发也沿用这份集合
    const snapshot = [...entries.keys()];
    for (const id of snapshot) pinned.add(id);
    const record: ReleaseRecord = {
      epoch,
      releaseId,
      status: 'active',
      pinned: snapshot,
      startedAt: nowIso(),
      endedAt: null,
    };
    upsertRecord(record);
    activeEpoch = epoch;
    activeReleaseId = releaseId;
    saveStore();
    // 测试钩子：保护已落盘、对外可见后再延迟应答，稳定复现“状态已生效但应答在途”的交接窗口
    if (startDelayMs > 0) {
      const ms = startDelayMs;
      startDelayMs = 0;
      await new Promise((r) => setTimeout(r, ms));
    }
    sendJson(res, 200, { ok: true, idempotent: false, releaseId, epoch, pinned: snapshot });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/__release/end') {
    if (endDelayMs > 0) {
      const ms = endDelayMs;
      endDelayMs = 0;
      await new Promise((r) => setTimeout(r, ms));
    }
    if (endBlockUntilClose) {
      // 阻塞到客户端连接关闭：控制端被 SIGKILL 时连接断开，本次 end 直接放弃、不改状态
      endBlockUntilClose = false;
      await new Promise((resolve) => {
        req.once('close', resolve);
        req.socket.once('close', resolve);
      });
      sendJson(res, 200, { ok: false, note: '连接已中断，本次 end 未生效' });
      return;
    }
    const body = await readJsonBody<{ releaseId?: string; epoch?: number }>(req);
    const epoch = Number(body.epoch);
    if (!Number.isInteger(epoch) || epoch <= 0) {
      sendJson(res, 400, { error: 'end 需要正整数 epoch' });
      return;
    }
    const known = findRecord(epoch);
    if (known && known.status === 'active' && activeEpoch === epoch) {
      const before = known.pinned.length;
      clearProtection(known, nowIso());
      sendJson(res, 200, { ok: true, stale: false, unpinned: before, resident: entries.size });
      return;
    }
    // 已结束轮次的迟到 end、或未知旧轮次的 end：一律不动当前保护
    sendJson(res, 200, {
      ok: true,
      stale: true,
      unpinned: 0,
      activeEpoch,
      activeReleaseId,
      note: known ? '该轮次已结束，迟到的结束通知已忽略' : '未知轮次，忽略结束通知',
    });
    return;
  }

  if (req.method === 'GET' && url.pathname === '/__release/active') {
    if (activeEpoch === null) {
      sendJson(res, 200, { active: false, epoch: null, releaseId: null, pinned: [] });
      return;
    }
    sendJson(res, 200, {
      active: true,
      epoch: activeEpoch,
      releaseId: activeReleaseId,
      pinned: [...pinned],
    });
    return;
  }

  // epoch 水位：控制端据此保证分配的轮次号在缓存视角全局单调（即便控制端数据被清空）
  if (req.method === 'GET' && url.pathname === '/__release/watermark') {
    const maxEpoch = persistedReleases.reduce((m, r) => Math.max(m, r.epoch), 0);
    sendJson(res, 200, { maxEpoch, activeEpoch });
    return;
  }

  // 测试钩子：让下一次 start/end 先延迟（一次性），用于稳定复现交接崩溃窗口
  if (req.method === 'POST' && url.pathname === '/__release/__hook') {
    const body = await readJsonBody<{ startDelayMs?: number; endDelayMs?: number; endBlockUntilClose?: boolean }>(req);
    if (typeof body.startDelayMs === 'number') startDelayMs = body.startDelayMs;
    if (typeof body.endDelayMs === 'number') endDelayMs = body.endDelayMs;
    if (typeof body.endBlockUntilClose === 'boolean') endBlockUntilClose = body.endBlockUntilClose;
    sendJson(res, 200, { ok: true, startDelayMs, endDelayMs, endBlockUntilClose });
    return;
  }

  if (req.method === 'GET' && url.pathname === '/__stats') {
    sendJson(res, 200, {
      capacity,
      resident: entries.size,
      pinned: pinned.size,
      activeEpoch,
      activeReleaseId,
      upstreamCalls,
      coalescedCalls,
      entries: [...entries.keys()],
      pinnedKeys: [...pinned],
    });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/__stats/reset') {
    if (activeEpoch !== null) {
      sendJson(res, 409, { error: '发布期间不允许重置缓存统计' });
      return;
    }
    entries.clear();
    inflight.clear();
    pinned.clear();
    persistedReleases = persistedReleases.filter((r) => r.status === 'active');
    upstreamCalls = 0;
    coalescedCalls = 0;
    saveStore();
    sendJson(res, 200, { ok: true });
    return;
  }

  sendJson(res, 404, { error: 'not found' });
}, port);

waitHealthy(port || (server.address() as { port: number }).port).then(() => {
  const actual = (server.address() as { port: number }).port;
  console.log(JSON.stringify({
    role: 'cache',
    port: actual,
    capacity,
    activeEpoch,
    activeReleaseId,
    restoredPins: pinned.size,
  }));
});

function shutdown(): void {
  try {
    saveStore();
  } catch {
    /* 尽力落盘 */
  }
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 500).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

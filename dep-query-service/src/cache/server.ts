/**
 * 缓存端：全组共享的独立缓存守护进程
 *
 * 复合键：(mirror, key)。不同镜像上的同名键互不影响。
 *
 * 两套取数入口（共享同一份驻留条目与同一次回源）：
 * - POST /get     原有 JSON 接口，语义与响应结构完全不变。
 * - POST /stream  流式接口：响应头先到、内容按 64 KiB 块透传，
 *                 供代理端的大对象流式读取使用。
 *
 * 冷读单飞（single-flight）多播：
 * - 同一复合键的首个冷读请求向镜像端发起一次流式回源，响应块先落本地
 *   spool 文件（磁盘缓冲，不进堆），再分发给所有订阅者。
 * - 后到的订阅者（哪怕首块已经发出、回源尚未结束）打开同一个 spool
 *   文件从第 0 字节追读，因此既能读全内容，也只会共享这一次回源。
 * - 每个订阅者独立背压：慢读者只阻塞自己的泵，不影响其他订阅者，
 *   也不会把对象整体缓存进内存；订阅者断开仅关闭自己的文件描述符。
 *
 * 驻留形态与容量淘汰（规则与仅支持 JSON 时完全一致）：
 * - 小对象（≤ --inline-bytes，默认 1 MiB）以内联字符串驻留；
 * - 大对象以 spool 落盘后的文件驻留（LRU/pin 按“条目数”计数，规则不变），
 *   命中时从文件分块读出，进程内不保留对象副本。
 * - 容量上限 --capacity：常态 LRU 淘汰最久未用条目；发布期 pin 条目
 *   零淘汰、满额冷读不新增驻留（冷读本身仍完整完成）。
 */
import fs from 'node:fs';
import path from 'node:path';
import { StringDecoder } from 'node:string_decoder';
import { parseArgs } from '../common/util';
import { openStream, readJsonBody, sendJson, startServer, waitHealthy } from '../common/http';
import type { CacheGetRequest, CacheGetResponse, CacheStreamRequest } from '../common/types';

const args = parseArgs(process.argv.slice(2));
const port = Number(args.port ?? 0);
const capacity = Number(args.capacity ?? 100);
const upstreamTimeout = Number(args['upstream-timeout'] ?? 30000);
const inlineThreshold = Number(args['inline-bytes'] ?? 1024 * 1024);
const dataDir = path.resolve(args['data-dir'] ?? './run/data/cache');
const spoolDir = path.join(dataDir, 'spool');
const objectDir = path.join(dataDir, 'objects');
const chunkBytes = 64 * 1024;

fs.mkdirSync(spoolDir, { recursive: true });
fs.mkdirSync(objectDir, { recursive: true });
// 进程内 Map 才是权威状态：启动时清掉上一进程残留的临时/驻留文件
for (const d of [spoolDir, objectDir]) {
  for (const f of fs.readdirSync(d)) fs.rmSync(path.join(d, f), { force: true });
}

interface Entry {
  mirror: string;
  key: string;
  /** 小对象：内联字符串（与历史版本一致） */
  content?: string;
  /** 大对象：磁盘驻留文件路径 */
  file?: string;
  size: number;
  insertedAt: number;
}

interface Subscriber {
  hub: Hub;
  fh: fs.promises.FileHandle;
  pos: number;
  res: import('node:http').ServerResponse;
  pumping: boolean;
  /** 终结标记：无论正常读完、断开还是回源失败，只清理一次、只放一次引用 */
  done: boolean;
}

interface Hub {
  id: string;
  mirror: string;
  key: string;
  base: string;
  spoolPath: string;
  /** 已确认落盘的字节数；订阅者读到该位置为止 */
  spoolLen: number;
  /** 回源完成（成功/失败）后 resolve/reject */
  ready: Promise<void>;
  markReady: () => void;
  failReady: (err: Error) => void;
  settled: boolean;
  failed: boolean;
  error: Error | null;
  /** spoolLen 推进或结束时的唤醒回调 */
  waiters: Array<() => void>;
  subscribers: Subscriber[];
  /** 引用计数：属主 1 + 每个订阅者/JSON 等待者；归零才允许清理 */
  refs: number;
  /**  settle 后小对象的内联结果（供 JSON 等待者使用） */
  resultContent: string | null;
  /** settle 后大对象的文件路径（驻留或待清理） */
  resultFile: string | null;
}

/** Map 的迭代顺序即插入顺序；读/写时 delete+set 即可维护 LRU 顺序 */
const entries = new Map<string, Entry>();
/** 正在回源的复合键 -> 多播 hub（冷读单飞） */
const inflight = new Map<string, Hub>();
/** pin 中的复合键集合（发布开始时已驻留的条目） */
const pinned = new Set<string>();
/** 发布 ID；非 null 表示当前处于发布期 */
let activeReleaseId: string | null = null;
/** 统计：回源次数（含被搭车的那一次） */
let upstreamCalls = 0;
let coalescedCalls = 0;
let streamReads = 0;

function composite(mirror: string, key: string): string {
  return `${mirror} ${key}`;
}

function objectFileName(id: string): string {
  return path.join(objectDir, `${Buffer.from(id, 'utf8').toString('base64url')}.obj`);
}

function spoolFileName(id: string): string {
  return path.join(spoolDir, `${Buffer.from(id, 'utf8').toString('base64url')}.${process.pid}.${Date.now()}.tmp`);
}

function touch(id: string): Entry | undefined {
  const e = entries.get(id);
  if (e) {
    entries.delete(id);
    entries.set(id, e);
  }
  return e;
}

function evict(id: string): void {
  const old = entries.get(id);
  entries.delete(id);
  if (old?.file) fs.rmSync(old.file, { force: true });
}

/** 小对象驻留：返回是否实际驻留（发布期满额可能不驻留） */
function insertInlineAfterUpstream(mirror: string, key: string, content: string): boolean {
  const id = composite(mirror, key);
  if (entries.has(id)) {
    evict(id);
    entries.set(id, { mirror, key, content, size: Buffer.byteLength(content), insertedAt: Date.now() });
    return true;
  }
  const e: Entry = { mirror, key, content, size: Buffer.byteLength(content), insertedAt: Date.now() };
  if (entries.size < capacity) {
    entries.set(id, e);
    return true;
  }
  if (activeReleaseId !== null) return false; // 发布期满额：冷读完成但不新增驻留
  const oldest = entries.keys().next().value as string | undefined;
  if (oldest !== undefined) evict(oldest);
  entries.set(id, e);
  return true;
}

/** 大对象驻留：文件已在 objectDir，按同样的 LRU/pin 规则决定保留与否 */
function insertFileAfterUpstream(mirror: string, key: string, file: string, size: number): boolean {
  const id = composite(mirror, key);
  if (entries.has(id)) evict(id);
  const e: Entry = { mirror, key, file, size, insertedAt: Date.now() };
  if (entries.size < capacity) {
    entries.set(id, e);
    return true;
  }
  if (activeReleaseId !== null) return false;
  const oldest = entries.keys().next().value as string | undefined;
  if (oldest !== undefined) evict(oldest);
  entries.set(id, e);
  return true;
}

function notifyWaiters(hub: Hub): void {
  const w = hub.waiters.splice(0);
  for (const fn of w) fn();
}

function waitForData(hub: Hub, pos: number): Promise<void> {
  return new Promise((resolve) => {
    const check = (): void => {
      if (hub.spoolLen > pos || hub.settled) {
        hub.waiters = hub.waiters.filter((fn) => fn !== check);
        resolve();
      } else {
        hub.waiters.push(check); // 本次唤醒时尚未满足，重新登记等待下一次
      }
    };
    hub.waiters.push(check);
  });
}

function onceDrain(res: import('node:http').ServerResponse): Promise<void> {
  return new Promise((resolve) => res.once('drain', resolve));
}

/**
 * 可中止的等待：订阅者终结（finishSubscriber）或连接关闭时立即 resolve，
 * 避免泵永久 park 在一个永远不会到来的 drain / 数据通知上。
 */
function abortableWait(sub: Subscriber, wait: Promise<void>): Promise<'done' | 'ready'> {
  return new Promise((resolve) => {
    let settled = false;
    const onDone = (): void => {
      if (settled) return;
      settled = true;
      sub.res.off('close', onDone);
      resolve('done');
    };
    wait.then(() => {
      if (settled) return;
      settled = true;
      sub.res.off('close', onDone);
      resolve('ready');
    });
    if (sub.done) {
      onDone();
      return;
    }
    sub.res.once('close', onDone);
  });
}

/** 订阅者泵：从自己的文件描述符当前位置读到 spool 末尾，慢读只阻塞自己 */
async function pumpSubscriber(sub: Subscriber): Promise<void> {
  if (sub.pumping || sub.done) return;
  sub.pumping = true;
  try {
    const buf = Buffer.allocUnsafe(chunkBytes);
    while (!sub.done) {
      if (sub.pos >= sub.hub.spoolLen) {
        if (sub.hub.settled) {
          if (sub.hub.failed) {
            finishSubscriber(sub);
            break;
          }
          if (sub.pos >= sub.hub.spoolLen) {
            sub.res.end();
            finishSubscriber(sub);
            break;
          }
          continue;
        }
        if ((await abortableWait(sub, waitForData(sub.hub, sub.pos))) === 'done') break;
        continue;
      }
      let bytesRead: number;
      try {
        bytesRead = (await sub.fh.read(buf, 0, chunkBytes, sub.pos)).bytesRead;
      } catch {
        break; // fd 已被 finishSubscriber 关闭等：直接退出，清理由 finish 幂等处理
      }
      if (bytesRead === 0) {
        // spoolLen 声称有数据但读不到：等落盘确认后重试
        if ((await abortableWait(sub, waitForData(sub.hub, sub.pos))) === 'done') break;
        continue;
      }
      sub.pos += bytesRead;
      if (!sub.res.write(buf.subarray(0, bytesRead))) {
        if ((await abortableWait(sub, onceDrain(sub.res))) === 'done') break;
      }
    }
  } catch (err) {
    if (!sub.res.headersSent) {
      sendJson(sub.res, 502, { error: `流式转发失败: ${String((err as Error).message ?? err)}` });
    } else {
      sub.res.destroy(err as Error);
    }
    finishSubscriber(sub);
  } finally {
    sub.pumping = false;
  }
}

/** 幂等的订阅者终结：关 fd、摘出集合、释放唯一一次 hub 引用 */
function finishSubscriber(sub: Subscriber): void {
  if (sub.done) return;
  sub.done = true;
  const idx = sub.hub.subscribers.indexOf(sub);
  if (idx >= 0) sub.hub.subscribers.splice(idx, 1);
  sub.fh.close().catch(() => undefined);
  notifyWaiters(sub.hub); // 唤醒 park 的泵，abortableWait 会让它立即退出
  releaseHubRef(sub.hub);
}

/** 客户端中途断开：停止泵并终结订阅者（其它订阅者与回源均不受影响） */
function detachSubscriber(sub: Subscriber): void {
  if (sub.done) return;
  if (!sub.res.writableEnded) sub.res.destroy();
  finishSubscriber(sub);
}

/** 驻留大对象的流式命中（无 hub）：独立打开文件分块读，受淘汰影响时 inode 仍存活到读完 */
async function pumpResidentFile(
  fh: fs.promises.FileHandle,
  res: import('node:http').ServerResponse,
): Promise<void> {
  const buf = Buffer.allocUnsafe(chunkBytes);
  let pos = 0;
  try {
    for (;;) {
      const { bytesRead } = await fh.read(buf, 0, chunkBytes, pos);
      if (bytesRead === 0) break;
      pos += bytesRead;
      if (!res.write(buf.subarray(0, bytesRead))) await onceDrain(res);
    }
    res.end();
  } catch (err) {
    res.destroy(err as Error);
  } finally {
    await fh.close().catch(() => undefined);
  }
}

/** 大对象走 JSON 接口时的有界流式序列化（单块 64 KiB，不整对象入堆） */
async function streamJsonFile(
  res: import('node:http').ServerResponse,
  entry: Entry,
  source: CacheGetResponse['source'],
  fh: fs.promises.FileHandle,
): Promise<void> {
  res.writeHead(200, { 'content-type': 'application/json; charset=utf-8' });
  res.write(
    `{"mirror":${JSON.stringify(entry.mirror)},"key":${JSON.stringify(entry.key)},"source":${JSON.stringify(source)},"content":"`,
  );
  const decoder = new StringDecoder('utf8');
  const buf = Buffer.allocUnsafe(chunkBytes);
  let pos = 0;
  try {
    for (;;) {
      const { bytesRead } = await fh.read(buf, 0, chunkBytes, pos);
      if (bytesRead === 0) break;
      pos += bytesRead;
      const text = decoder.write(buf.subarray(0, bytesRead));
      // JSON.stringify 字符串后去掉外层引号，即得到合法的 JSON 字符串内容转义
      res.write(JSON.stringify(text).slice(1, -1));
    }
    const tail = decoder.end();
    if (tail) res.write(JSON.stringify(tail).slice(1, -1));
    res.end('"}');
  } catch (err) {
    res.destroy(err as Error);
  } finally {
    await fh.close().catch(() => undefined);
  }
}

/** 打开（或搭车）一个冷读 hub；首个调用者发起唯一一次回源 */
function openHub(body: CacheStreamRequest): Hub {
  const id = composite(body.mirror, body.key);
  const existing = inflight.get(id);
  if (existing) {
    coalescedCalls++;
    return existing;
  }
  let markReady = (): void => undefined;
  let failReady = (_err: Error): void => undefined;
  const ready = new Promise<void>((resolve, reject) => {
    markReady = resolve;
    failReady = reject;
  });
  ready.catch(() => undefined); // 避免未处理 rejection 噪音
  const hub: Hub = {
    id,
    mirror: body.mirror,
    key: body.key,
    base: body.base,
    spoolPath: spoolFileName(id),
    spoolLen: 0,
    ready,
    markReady,
    failReady,
    settled: false,
    failed: false,
    error: null,
    waiters: [],
    subscribers: [],
    refs: 1, // 属主引用，settle 后释放
    resultContent: null,
    resultFile: null,
  };
  inflight.set(id, hub);
  upstreamCalls++;
  void runUpstream(hub);
  return hub;
}

async function runUpstream(hub: Hub): Promise<void> {
  let upstream: import('node:http').IncomingMessage | undefined;
  // 同步创建 spool 文件并接管 fd：openHub 一返回，订阅者即可打开同一路径，避免 ENOENT 竞态
  const spoolFd = fs.openSync(hub.spoolPath, 'w');
  const spool = fs.createWriteStream(hub.spoolPath, { fd: spoolFd });
  const fail = (err: Error): void => {
    if (hub.settled) return;
    hub.settled = true;
    hub.failed = true;
    hub.error = err;
    spool.destroy();
    fs.rmSync(hub.spoolPath, { force: true });
    for (const sub of [...hub.subscribers]) {
      if (!sub.res.headersSent) {
        sendJson(sub.res, 502, { error: `回源失败: ${err.message}` });
      } else {
        sub.res.destroy(err);
      }
      finishSubscriber(sub);
    }
    hub.failReady(err);
    notifyWaiters(hub);
    releaseHubRef(hub); // 属主
  };
  try {
    const r = await openStream(
      'GET',
      `${hub.base.replace(/\/$/, '')}/stream/${encodeURI(hub.key)}`,
      undefined,
      upstreamTimeout,
    );
    if (!r.stream || r.status !== 200) {
      fail(new Error(`镜像 ${hub.mirror} 返回 ${r.status}: ${(r.errorBody ?? '').slice(0, 120)}`));
      return;
    }
    upstream = r.stream;
    const up = upstream;
    up.on('data', (chunk: Buffer) => {
      const ok = spool.write(chunk, () => {
        // 仅在落盘确认后推进 spoolLen，订阅者不会读到未 durable 的位置
        hub.spoolLen += chunk.length;
        notifyWaiters(hub);
      });
      if (!ok) up.pause(); // spool 背压：镜像慢下来，内存里至多一个块
    });
    spool.on('drain', () => up.resume());
    up.on('error', (err) => fail(err));
    up.on('end', () => {
      spool.end(() => settleHub(hub));
    });
  } catch (err) {
    fail(err as Error);
  }
}

function settleHub(hub: Hub): void {
  if (hub.settled) return;
  hub.settled = true;
  try {
    if (hub.spoolLen <= inlineThreshold) {
      const content = fs.readFileSync(hub.spoolPath, 'utf8');
      const kept = insertInlineAfterUpstream(hub.mirror, hub.key, content);
      hub.resultContent = content;
      if (!kept) fs.rmSync(hub.spoolPath, { force: true });
    } else {
      const finalPath = objectFileName(hub.id);
      fs.renameSync(hub.spoolPath, finalPath); // 已打开的订阅者 fd 指向同一 inode，不受影响
      hub.resultFile = finalPath;
      const kept = insertFileAfterUpstream(hub.mirror, hub.key, finalPath, hub.spoolLen);
      if (!kept) fs.rmSync(finalPath, { force: true });
    }
    hub.markReady();
  } catch (err) {
    hub.failed = true;
    hub.error = err as Error;
    hub.failReady(err as Error);
    fs.rmSync(hub.spoolPath, { force: true });
  } finally {
    notifyWaiters(hub);
    releaseHubRef(hub); // 属主
  }
}

function releaseHubRef(hub: Hub): void {
  hub.refs--;
  if (hub.refs > 0 || !hub.settled) return;
  // 最后一个引用离开：摘除 hub；未驻留的大对象临时文件此时删除
  inflight.delete(hub.id);
  const resident = entries.get(hub.id);
  if (hub.resultFile && (!resident || resident.file !== hub.resultFile)) {
    fs.rmSync(hub.resultFile, { force: true });
  }
  if (!hub.failed) fs.rmSync(hub.spoolPath, { force: true });
}

const server = startServer(async (req, res, url) => {
  if (req.method === 'GET' && url.pathname === '/__health') {
    sendJson(res, 200, { ok: true });
    return;
  }

  // ---------------- 原有 JSON 接口（语义/响应结构不变） ----------------
  if (req.method === 'POST' && url.pathname === '/get') {
    const body = await readJsonBody<CacheGetRequest>(req);
    const { mirror, key, base } = body;
    if (!mirror || !key || !base) {
      sendJson(res, 400, { error: '需要 {mirror,key,base}' });
      return;
    }
    const id = composite(mirror, key);
    const hit = touch(id);
    if (hit) {
      if (hit.content !== undefined) {
        const out: CacheGetResponse = { mirror, key, content: hit.content, source: 'cache' };
        sendJson(res, 200, out);
        return;
      }
      // 大对象命中：有界流式拼出与历史一致的 JSON 结构
      const fh = await fs.promises.open(hit.file!, 'r');
      await streamJsonFile(res, hit, 'cache', fh);
      return;
    }

    const wasInflight = inflight.has(id);
    const hub = openHub(body);
    hub.refs++;
    try {
      await hub.ready;
      const source: CacheGetResponse['source'] = wasInflight ? 'coalesced' : 'upstream';
      if (hub.resultContent !== null) {
        const out: CacheGetResponse = { mirror, key, content: hub.resultContent, source };
        sendJson(res, 200, out);
      } else {
        const file = hub.resultFile!;
        const fh = await fs.promises.open(file, 'r');
        const entry: Entry = { mirror, key, file, size: hub.spoolLen, insertedAt: Date.now() };
        await streamJsonFile(res, entry, source, fh);
      }
    } catch (err) {
      if (!res.headersSent) sendJson(res, 502, { error: `回源失败: ${String((err as Error).message ?? err)}` });
    } finally {
      releaseHubRef(hub);
    }
    return;
  }

  // ---------------- 流式接口 ----------------
  if (req.method === 'POST' && url.pathname === '/stream') {
    const body = await readJsonBody<CacheStreamRequest>(req);
    const { mirror, key, base } = body;
    if (!mirror || !key || !base) {
      sendJson(res, 400, { error: '需要 {mirror,key,base}' });
      return;
    }
    streamReads++;
    const id = composite(mirror, key);
    const hit = touch(id);
    if (hit) {
      const headers: Record<string, string | number> = {
        'content-type': 'application/octet-stream',
        'x-dep-source': 'cache',
        'x-dep-mirror': mirror,
        'x-dep-key': key,
      };
      if (hit.content !== undefined) {
        const buf = Buffer.from(hit.content, 'utf8');
        headers['content-length'] = buf.length;
        res.writeHead(200, headers);
        res.end(buf);
        return;
      }
      headers['content-length'] = hit.size;
      res.writeHead(200, headers);
      const fh = await fs.promises.open(hit.file!, 'r');
      req.on('close', () => {
        if (!res.writableEnded) fh.close().catch(() => undefined);
      });
      await pumpResidentFile(fh, res);
      return;
    }

    const wasInflight = inflight.has(id);
    const hub = openHub(body);

    // hub 可能在本请求加入前就已 settle：spool 文件已被内联读取或改名，
    // 此时直接按最终形态服务，不能再打开 spoolPath。
    if (hub.settled) {
      if (hub.failed) {
        sendJson(res, 502, { error: `回源失败: ${hub.error?.message ?? 'unknown'}` });
        return;
      }
      const headers: Record<string, string | number> = {
        'content-type': 'application/octet-stream',
        'x-dep-source': wasInflight ? 'coalesced' : 'upstream',
        'x-dep-mirror': mirror,
        'x-dep-key': key,
      };
      if (hub.resultContent !== null) {
        const buf = Buffer.from(hub.resultContent, 'utf8');
        headers['content-length'] = buf.length;
        res.writeHead(200, headers);
        res.end(buf);
        return;
      }
      headers['content-length'] = hub.spoolLen;
      res.writeHead(200, headers);
      const fhDone = await fs.promises.open(hub.resultFile!, 'r');
      req.on('close', () => {
        if (!res.writableEnded) fhDone.close().catch(() => undefined);
      });
      await pumpResidentFile(fhDone, res);
      return;
    }

    const fh = await fs.promises.open(hub.spoolPath, 'r');
    const sub: Subscriber = { hub, fh, pos: 0, res, pumping: false, done: false };
    hub.subscribers.push(sub);
    hub.refs++;
    res.writeHead(200, {
      'content-type': 'application/octet-stream',
      'x-dep-source': wasInflight ? 'coalesced' : 'upstream',
      'x-dep-mirror': mirror,
      'x-dep-key': key,
    });
    // req 与 res 任一关闭都触发摘除（幂等）；慢客户端断开时其泵由 abortableWait 解除 park
    req.on('close', () => detachSubscriber(sub));
    res.on('close', () => detachSubscriber(sub));
    void pumpSubscriber(sub);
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
      streamReads,
      activeStreams: inflight.size
        ? [...inflight.values()].reduce((n, h) => n + h.subscribers.length, 0)
        : 0,
      spoolBytes: [...inflight.values()].reduce((n, h) => n + h.spoolLen, 0),
      pid: process.pid,
      rssBytes: process.memoryUsage().rss,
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
    if (inflight.size > 0) {
      sendJson(res, 409, { error: '存在进行中的流式回源，不允许重置' });
      return;
    }
    entries.clear();
    inflight.clear();
    pinned.clear();
    upstreamCalls = 0;
    coalescedCalls = 0;
    streamReads = 0;
    for (const d of [spoolDir, objectDir]) {
      for (const f of fs.readdirSync(d)) fs.rmSync(path.join(d, f), { force: true });
    }
    sendJson(res, 200, { ok: true });
    return;
  }

  sendJson(res, 404, { error: 'not found' });
}, port);

waitHealthy(port || (server.address() as { port: number }).port).then(() => {
  const actual = (server.address() as { port: number }).port;
  console.log(JSON.stringify({ role: 'cache', port: actual, capacity, inlineThreshold, dataDir }));
});

function shutdown(): void {
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 500).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

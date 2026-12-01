/**
 * 镜像端：本地只读静态 HTTP 服务
 * - GET /read/<key>        读取键内容（每次成功读取计数 +1）
 * - GET /stream/<key>      大对象流式读取（createReadStream 分块，首块即时下发）
 * - GET /__stats           每键读取次数、总读取次数
 * - POST /__delay          测试钩子：让指定键的下一次读取延迟 N 毫秒
 * - POST /__stats/reset    清空计数
 *
 * 只读语义：进程内除计数器/延迟钩子外不产生任何写入。
 */
import path from 'node:path';
import fs from 'node:fs';
import { parseArgs } from '../common/util';
import { sendJson, startServer, waitHealthy } from '../common/http';

const args = parseArgs(process.argv.slice(2));
const name = args.name ?? 'mirror';
const root = path.resolve(args.root ?? '');
const port = Number(args.port ?? 0);
if (!root || !fs.existsSync(root)) {
  console.error(`镜像 ${name} 的夹具目录不存在: ${root}`);
  process.exit(1);
}

/** key -> 读取次数（/read 与 /stream 共用同一计数器，一次完整读取算一次） */
const readCounts = new Map<string, number>();
/** key -> 下一次读取需要等待的毫秒数（一次性，/read 与 /stream 共用） */
const delays = new Map<string, number>();
/** key -> 流式读取时每块之间等待的毫秒数（一次性；首块不延迟，仅拖慢后续块） */
const throttles = new Map<string, number>();
/** 统计：流式读取次数、最近一次读取发完的时间（测试核对首块时机用） */
let streamReads = 0;
let lastReadEndAt: string | null = null;

/** 单块 64 KiB：既能即时发出首块，又把单连接缓冲压到几十 KiB 量级 */
const CHUNK_BYTES = 64 * 1024;

function safeResolve(key: string): string | null {
  // 阻止路径穿越：键只能是相对路径片段
  const clean = key.replace(/^\/+/, '');
  const full = path.resolve(root, clean);
  if (full !== root && !full.startsWith(root + path.sep)) return null;
  return full;
}

const server = startServer(async (req, res, url) => {
  if (req.method === 'GET' && url.pathname === '/__health') {
    sendJson(res, 200, { ok: true, name });
    return;
  }

  if (req.method === 'GET' && url.pathname === '/__stats') {
    sendJson(res, 200, {
      name,
      totalReads: [...readCounts.values()].reduce((a, b) => a + b, 0),
      streamReads,
      lastReadEndAt,
      perKey: Object.fromEntries([...readCounts.entries()].sort()),
      pendingDelays: Object.fromEntries(delays),
      pendingThrottles: Object.fromEntries(throttles),
      pid: process.pid,
      rssBytes: process.memoryUsage().rss,
    });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/__stats/reset') {
    readCounts.clear();
    delays.clear();
    throttles.clear();
    streamReads = 0;
    lastReadEndAt = null;
    sendJson(res, 200, { ok: true });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/__throttle') {
    const body = await new Promise<string>((resolve, reject) => {
      const chunks: Buffer[] = [];
      req.on('data', (c) => chunks.push(c));
      req.on('end', () => resolve(Buffer.concat(chunks).toString()));
      req.on('error', reject);
    });
    const { key, ms } = JSON.parse(body || '{}') as { key?: string; ms?: number };
    if (typeof key !== 'string' || typeof ms !== 'number') {
      sendJson(res, 400, { error: '需要 {key:string, ms:number}' });
      return;
    }
    throttles.set(key.replace(/^\/+/, ''), ms);
    sendJson(res, 200, { ok: true });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/__delay') {
    const body = await new Promise<string>((resolve, reject) => {
      const chunks: Buffer[] = [];
      req.on('data', (c) => chunks.push(c));
      req.on('end', () => resolve(Buffer.concat(chunks).toString()));
      req.on('error', reject);
    });
    const { key, ms } = JSON.parse(body || '{}') as { key?: string; ms?: number };
    if (typeof key !== 'string' || typeof ms !== 'number') {
      sendJson(res, 400, { error: '需要 {key:string, ms:number}' });
      return;
    }
    delays.set(key.replace(/^\/+/, ''), ms);
    sendJson(res, 200, { ok: true });
    return;
  }

  if (req.method === 'GET' && (url.pathname.startsWith('/stream/') || url.pathname.startsWith('/read/'))) {
    const isStream = url.pathname.startsWith('/stream/');
    const prefix = isStream ? '/stream/' : '/read/';
    const key = url.pathname.slice(prefix.length);
    const full = safeResolve(key);
    if (!full) {
      sendJson(res, 400, { error: '非法键（路径穿越）' });
      return;
    }
    const waitMs = delays.get(key);
    if (waitMs !== undefined) {
      delays.delete(key);
      await new Promise((r) => setTimeout(r, waitMs));
    }
    let stat: fs.Stats;
    try {
      stat = fs.statSync(full);
    } catch {
      sendJson(res, 404, { error: `键不存在: ${key}` });
      return;
    }
    // 文件确认可读即计数：与 /read 语义一致，一次读取计一次（含被缓存端单飞合并的场景）
    readCounts.set(key, (readCounts.get(key) ?? 0) + 1);
    if (isStream) streamReads++;

    if (!isStream) {
      let content: string;
      try {
        content = fs.readFileSync(full, 'utf8');
      } catch {
        sendJson(res, 404, { error: `键不存在: ${key}` });
        return;
      }
      res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
      res.end(content);
      return;
    }

    // 流式路径：立即写响应头与首块，不等整个文件读完。
    // 用确定性的“拉模式”异步泵：逐块 read -> 节流等待 -> write+背压，
    // 避免事件模式下 pause/resume 与 TCP 背压相互干扰导致节流时长不可控。
    const throttleMs = throttles.get(key);
    if (throttleMs !== undefined) throttles.delete(key);
    res.writeHead(200, {
      'content-type': 'application/octet-stream',
      'content-length': String(stat.size),
      'x-dep-key': key,
      'x-dep-mirror': name,
    });
    const fd = fs.openSync(full, 'r');
    let aborted = false;
    res.on('close', () => {
      if (!res.writableEnded) aborted = true; // 客户端断开：泵在下次 await 后自行退出并关 fd
    });
    void (async () => {
      const buf = Buffer.allocUnsafe(CHUNK_BYTES);
      let pos = 0;
      let chunkIndex = 0;
      try {
        while (!aborted) {
          const bytesRead = fs.readSync(fd, buf, 0, CHUNK_BYTES, pos);
          if (bytesRead === 0) break;
          pos += bytesRead;
          // 首块即时下发（这是“首块早于整对象发完”的关键）；仅后续块按钩子等待
          if (throttleMs && chunkIndex > 0) {
            await new Promise((r) => setTimeout(r, throttleMs));
            if (aborted) break;
          }
          chunkIndex++;
          if (!res.write(buf.subarray(0, bytesRead))) {
            await new Promise<void>((r) => res.once('drain', r)); // 下游慢：单连接只保留一个块
            if (aborted) break;
          }
        }
        if (!aborted) {
          lastReadEndAt = new Date().toISOString();
          res.end();
        }
      } catch (err) {
        if (!res.headersSent) sendJson(res, 404, { error: `键不存在: ${key}` });
        else res.destroy(err as Error);
      } finally {
        try { fs.closeSync(fd); } catch { /* 已关闭则忽略 */ }
      }
    })();
    return;
  }

  sendJson(res, 404, { error: 'not found' });
}, port);

waitHealthy(port || (server.address() as { port: number }).port).then(() => {
  const actual = (server.address() as { port: number }).port;
  console.log(JSON.stringify({ role: 'mirror', name, port: actual, root }));
});

function shutdown(): void {
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 500).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

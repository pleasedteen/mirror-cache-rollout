/**
 * 镜像端：本地只读静态 HTTP 服务
 * - GET /read/<key>       读取键内容（每次成功读取计数 +1）
 * - GET /__stats          每键读取次数、总读取次数
 * - POST /__delay         测试钩子：让指定键的下一次读取延迟 N 毫秒
 * - POST /__stats/reset   清空计数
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

/** key -> 读取次数 */
const readCounts = new Map<string, number>();
/** key -> 下一次读取需要等待的毫秒数（一次性） */
const delays = new Map<string, number>();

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
      perKey: Object.fromEntries([...readCounts.entries()].sort()),
      pendingDelays: Object.fromEntries(delays),
    });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/__stats/reset') {
    readCounts.clear();
    delays.clear();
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

  if (req.method === 'GET' && url.pathname.startsWith('/read/')) {
    const key = url.pathname.slice('/read/'.length);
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
    let content: string;
    try {
      content = fs.readFileSync(full, 'utf8');
    } catch {
      sendJson(res, 404, { error: `键不存在: ${key}` });
      return;
    }
    readCounts.set(key, (readCounts.get(key) ?? 0) + 1);
    res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
    res.end(content);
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

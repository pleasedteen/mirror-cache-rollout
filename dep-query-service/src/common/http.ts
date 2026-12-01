import http from 'node:http';
import type { AddressInfo } from 'node:net';

export interface HttpResponse {
  status: number;
  body: string;
}

export type HttpHandler = (req: http.IncomingMessage, res: http.ServerResponse, url: URL) => Promise<void> | void;

/** 统一的小 HTTP 服务封装，自动收集请求体 JSON */
export function startServer(handler: HttpHandler, port = 0): http.Server {
  const server = http.createServer((req, res) => {
    const url = new URL(req.url ?? '/', `http://127.0.0.1:${port}`);
    Promise.resolve()
      .then(() => handler(req, res, url))
      .catch((err) => {
        if (!res.headersSent) {
          res.writeHead(500, { 'content-type': 'application/json; charset=utf-8' });
          res.end(JSON.stringify({ error: String(err && err.message ? err.message : err) }));
        }
      });
  });
  server.listen(port, '127.0.0.1');
  return server;
}

export function serverPort(server: http.Server): number {
  return (server.address() as AddressInfo).port;
}

export function readBody(req: http.IncomingMessage, maxBytes = 4 * 1024 * 1024): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let size = 0;
    req.on('data', (c: Buffer) => {
      size += c.length;
      if (size > maxBytes) {
        reject(new Error('请求体过大'));
        req.destroy();
        return;
      }
      chunks.push(c);
    });
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.on('error', reject);
  });
}

export async function readJsonBody<T = unknown>(req: http.IncomingMessage): Promise<T> {
  const raw = await readBody(req);
  if (!raw) return {} as T;
  return JSON.parse(raw) as T;
}

export function sendJson(res: http.ServerResponse, status: number, obj: unknown): void {
  res.writeHead(status, { 'content-type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify(obj));
}

/** 带超时的 HTTP 请求；网络错误/超时抛异常，由调用方决定如何记录 */
export function request(method: string, url: string, body?: unknown, timeoutMs = 2000): Promise<HttpResponse> {
  return new Promise((resolve, reject) => {
    const u = new URL(url);
    const payload = body === undefined ? undefined : Buffer.from(JSON.stringify(body));
    const req = http.request(
      {
        hostname: u.hostname,
        port: u.port,
        path: u.pathname + u.search,
        method,
        headers: payload ? { 'content-type': 'application/json', 'content-length': payload.length } : {},
      },
      (res) => {
        const chunks: Buffer[] = [];
        res.on('data', (c: Buffer) => chunks.push(c));
        res.on('end', () => resolve({ status: res.statusCode ?? 0, body: Buffer.concat(chunks).toString('utf8') }));
      },
    );
    req.on('error', reject);
    req.setTimeout(timeoutMs, () => {
      req.destroy(new Error(`请求超时(${timeoutMs}ms): ${url}`));
    });
    if (payload) req.write(payload);
    req.end();
  });
}

export async function getJson<T = unknown>(url: string, timeoutMs?: number): Promise<T> {
  const r = await request('GET', url, undefined, timeoutMs);
  if (r.status !== 200) throw new Error(`GET ${url} -> ${r.status}: ${r.body.slice(0, 200)}`);
  return JSON.parse(r.body) as T;
}

export interface StreamResponse {
  status: number;
  headers: http.IncomingHttpHeaders;
  /** 成功（2xx）时为响应消息流；失败时消息体已被收集成字符串 */
  stream?: http.IncomingMessage;
  errorBody?: string;
}

/**
 * 打开一个流式 HTTP 请求并在收到响应头时即返回（不缓冲消息体），
 * 保证上游首块可以原样向下游透传。失败响应（非 2xx）会收集消息体后返回。
 * 在途缓冲由文件顶部的 setDefaultHighWaterMark 统一压低。
 */
export function openStream(
  method: string,
  url: string,
  body?: unknown,
  timeoutMs = 30000,
): Promise<StreamResponse> {
  return new Promise((resolve, reject) => {
    const u = new URL(url);
    const payload = body === undefined ? undefined : Buffer.from(JSON.stringify(body));
    const req = http.request(
      {
        hostname: u.hostname,
        port: u.port,
        path: u.pathname + u.search,
        method,
        headers: payload ? { 'content-type': 'application/json', 'content-length': payload.length } : {},
      },
      (res) => {
        const status = res.statusCode ?? 0;
        if (status >= 200 && status < 300) {
          resolve({ status, headers: res.headers, stream: res });
          return;
        }
        const chunks: Buffer[] = [];
        res.on('data', (c: Buffer) => chunks.push(c));
        res.on('end', () =>
          resolve({ status, headers: res.headers, errorBody: Buffer.concat(chunks).toString('utf8') }),
        );
        res.on('error', reject);
      },
    );
    req.on('error', reject);
    req.setTimeout(timeoutMs, () => {
      req.destroy(new Error(`流式请求超时(${timeoutMs}ms): ${url}`));
    });
    if (payload) req.write(payload);
    req.end();
  });
}

export async function postJson(url: string, body: unknown, timeoutMs?: number): Promise<HttpResponse> {
  return request('POST', url, body, timeoutMs);
}

export async function waitHealthy(port: number, timeoutMs = 5000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  let lastErr: unknown;
  while (Date.now() < deadline) {
    try {
      const r = await request('GET', `http://127.0.0.1:${port}/__health`, undefined, 800);
      if (r.status === 200) return;
    } catch (e) {
      lastErr = e;
    }
    await new Promise((r) => setTimeout(r, 60));
  }
  throw new Error(`端口 ${port} 健康检查失败: ${String(lastErr)}`);
}

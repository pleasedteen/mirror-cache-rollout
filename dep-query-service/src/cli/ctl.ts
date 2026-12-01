/**
 * ctl：值班人员命令行
 *
 * 用法：node dist/cli/ctl.js <命令> [--control http://127.0.0.1:PORT] [其他参数]
 *   submit --plan <plan.json>     提交配置与有序批次（自动推送第一批）
 *   status                        查看发布状态与各节点实际生效版本
 *   push                          重新推送当前批/回退配置（应答丢失/崩溃续推）
 *   verify                        重新核实节点生效情况
 *   advance                       核实当前批并推进下一批
 *   pause / resume                暂停 / 继续
 *   complete                      全部核实后确认完成
 *   rollback                      回退到各节点起始版本
 *   read --url <agent地址> --key <键>   手工向代理发起一次读取
 *   stream --url <agent地址> --key <键> [--out <文件>]  流式读取大对象
 */
import fs from 'node:fs';
import http from 'node:http';
import { parseArgs } from '../common/util';
import { getJson, postJson, request } from '../common/http';

const [, , cmd, ...rest] = process.argv;
const args = parseArgs(rest);
const control = (args.control ?? 'http://127.0.0.1:9100').replace(/\/$/, '');

function fail(msg: string): never {
  console.error(`✖ ${msg}`);
  process.exit(1);
}

async function call(pathname: string): Promise<{ status: number; body: any }> {
  const r = await postJson(`${control}${pathname}`, {}, 8000);
  let body: any;
  try {
    body = JSON.parse(r.body);
  } catch {
    body = r.body;
  }
  return { status: r.status, body };
}

function printStatus(rel: any): void {
  const phaseText = rel.phase === 'rollback' ? '回退中' : '正向发布';
  console.log('──────────────────────────────────────────────────────────');
  console.log(`发布 ID  : ${rel.id}`);
  console.log(`状态     : ${rel.status}（${phaseText}）`);
  console.log(`当前批次 : ${rel.currentBatch + 1}/${rel.batches.length}`);
  console.log(`更新时间 : ${rel.updatedAt}`);
  rel.batches.forEach((batch: any[], i: number) => {
    console.log(`  批次 ${i + 1}${i === rel.currentBatch ? '（当前）' : ''}:`);
    for (const n of batch) {
      const verified = n.status === 'verified' || n.status === 'rollback_verified';
      const shown = verified ? n.observedVersion ?? n.targetVersion : '待确认';
      const tag =
        n.status === 'verified'
          ? '✓ 已核实'
          : n.status === 'rollback_verified'
            ? '✓ 回退已核实'
            : '… 待确认';
      console.log(
        `    - ${n.nodeId.padEnd(10)} 目标=${n.targetVersion.padEnd(8)} 实际=${String(shown).padEnd(10)} ${tag}${n.lastError ? `  [${n.lastError}]` : ''}`,
      );
    }
  });
  console.log('最近事件:');
  for (const e of rel.events.slice(-6)) console.log(`  ${e.t}  ${e.type}  ${e.detail}`);
  console.log('──────────────────────────────────────────────────────────');
}

async function main(): Promise<void> {
  switch (cmd) {
    case 'submit': {
      if (!args.plan) fail('需要 --plan <plan.json>');
      const plan = JSON.parse(fs.readFileSync(args.plan, 'utf8'));
      const r = await postJson(`${control}/releases/submit`, plan, 10000);
      if (r.status !== 200) fail(`提交失败(${r.status}): ${r.body}`);
      console.log('✔ 发布已提交，第一批已推送');
      printStatus(JSON.parse(r.body));
      break;
    }
    case 'status': {
      const r = await getJson<any>(`${control}/releases/current`, 4000).catch(() => null);
      if (!r) fail('控制端不可达或尚无发布记录');
      printStatus(r);
      break;
    }
    case 'push':
    case 'verify':
    case 'advance':
    case 'pause':
    case 'resume':
    case 'complete':
    case 'rollback': {
      const { status, body } = await call(`/releases/${cmd}`);
      if (status >= 400) {
        if (body && body.release) printStatus(body.release);
        fail(`${cmd} 被拒绝(${status}): ${body?.error ?? body}`);
      }
      const rel = body.release ?? body;
      if (cmd === 'verify') console.log(body.ok ? '✔ 当前对象全部核实生效' : '… 仍有节点待确认');
      else console.log(`✔ ${cmd} 完成`);
      printStatus(rel);
      break;
    }
    case 'read': {
      if (!args.url || !args.key) fail('需要 --url <agent地址> --key <键>');
      const r = await request('GET', `${args.url.replace(/\/$/, '')}/read?key=${encodeURIComponent(args.key)}`);
      process.stdout.write(r.body + '\n');
      break;
    }
    case 'stream': {
      if (!args.url || !args.key) fail('需要 --url <agent地址> --key <键>');
      const target = new URL(`${args.url.replace(/\/$/, '')}/stream?key=${encodeURIComponent(args.key)}`);
      await new Promise<void>((resolve, reject) => {
        const out = args.out ? fs.createWriteStream(args.out) : process.stdout;
        const r = http.request(
          { hostname: target.hostname, port: target.port, path: target.pathname + target.search, method: 'GET' },
          (resp) => {
            if (resp.statusCode !== 200) {
              const chunks: Buffer[] = [];
              resp.on('data', (c) => chunks.push(c));
              resp.on('end', () => reject(new Error(`流式读取失败(${resp.statusCode}): ${Buffer.concat(chunks).toString('utf8')}`)));
              return;
            }
            console.error(`✔ 流式响应头: source=${resp.headers['x-dep-source']} mirror=${resp.headers['x-dep-mirror']} length=${resp.headers['content-length'] ?? '?'}`);
            resp.on('error', reject);
            out.on('error', reject);
            resp.pipe(out);
            out.on('finish', resolve);
          },
        );
        r.on('error', reject);
        r.end();
      });
      if (args.out) console.error(`✔ 已写入 ${args.out}`);
      break;
    }
    default:
      fail(`未知命令: ${cmd ?? '(空)'}。可用: submit/status/push/verify/advance/pause/resume/complete/rollback/read/stream`);
  }
}

main().catch((err) => fail(String(err?.message ?? err)));

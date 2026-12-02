#!/usr/bin/env bash
# 一条命令验证交接崩溃与迟到通知：
#   A. 提交交接窗口控制端崩溃 -> 重启接手原轮继续发布
#   B. 收尾交接窗口控制端崩溃 -> 重启按落盘终态解除缓存保护，恢复淘汰，下一轮可提交
#   C. 代理保护闸门 / pin 首次快照不可变 / 复用发布 ID 时旧轮迟到 start、end 失效
# 依赖安装与编译复用 run-tests.sh 的产物；本脚本测试本体硬上限 60 秒。
set -uo pipefail
cd "$(cd "$(dirname "$0")/.." && pwd)"

echo "==> [1/3] 依赖检查"
if [ ! -d node_modules ]; then
  npm install --no-audit --no-fund
fi

# 清理可能的残留本地进程与上轮运行目录，避免端口/夹具串扰
pkill -f 'dist/(mirror|cache|agent|control)/server.js' 2>/dev/null || true
sleep 0.2

echo "==> [2/3] 生成夹具并编译"
bash scripts/setup.sh >/dev/null
npm run build

echo "==> 运行交接专项端到端测试（硬上限 60 秒）"
T0=$(date +%s%3N)
timeout --kill-after=5s 60s node dist/tests/handoff.mjs
RC=$?
T1=$(date +%s%3N)
echo ""
echo "交接测试本体耗时: $(( (T1 - T0) )) ms（上限 60000 ms）"

if [ $RC -eq 124 ]; then
  echo "✖ 测试超过 60 秒被终止"
fi
exit $RC

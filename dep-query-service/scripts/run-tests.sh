#!/usr/bin/env bash
# 一条命令跑完所有测试：分批、暂停、故障接手、回退、缓存回归。
# 依赖安装单独计时；测试本体硬上限 80 秒。
set -uo pipefail
cd "$(cd "$(dirname "$0")/.." && pwd)"

echo "==> [1/3] 依赖安装（单独计时）"
T0=$(date +%s%3N)
if [ ! -d node_modules ]; then
  npm install --no-audit --no-fund
else
  echo "    node_modules 已存在，跳过安装"
fi
T1=$(date +%s%3N)
echo "    依赖安装耗时: $(( (T1 - T0) )) ms"

echo "==> [2/3] 生成镜像夹具"
bash scripts/setup.sh >/dev/null

echo "==> [3/3] 编译 TypeScript"
npm run build

echo "==> 运行端到端测试（硬上限 80 秒）"
TEST_T0=$(date +%s%3N)
# --kill-after 确保超时后强杀，不挂住 CI
timeout --kill-after=5s 80s node dist/tests/e2e.mjs
RC=$?
TEST_T1=$(date +%s%3N)
echo ""
echo "测试本体耗时: $(( (TEST_T1 - TEST_T0) )) ms（上限 80000 ms）"

if [ $RC -eq 124 ]; then
  echo "✖ 测试超过 80 秒被终止"
fi
exit $RC

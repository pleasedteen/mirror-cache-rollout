#!/usr/bin/env bash
# 生成内容不同的本地镜像夹具与初始/目标配置、发布计划。
# 用法: scripts/setup.sh [目标目录]
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OUT="${1:-$ROOT/fixtures}"
mkdir -p "$OUT"

# ---------- 三个内容互不相同的镜像 ----------
for M in mirrorA mirrorB mirrorC; do
  mkdir -p "$OUT/$M/dep/common" "$OUT/$M/dep/team" "$OUT/$M/other"
  case "$M" in
    mirrorA) V="A" ;;
    mirrorB) V="B" ;;
    mirrorC) V="C" ;;
  esac
  cat > "$OUT/$M/dep/common/lib.yaml" <<EOF
# $M 内容（版本标记 $V）
name: lib
mirror: $M
payload: common-from-$V
EOF
  cat > "$OUT/$M/dep/team/sdk.json" <<EOF
{"name":"sdk","mirror":"$M","payload":"sdk-from-$V"}
EOF
  cat > "$OUT/$M/dep/team/ui.json" <<EOF
{"name":"ui","mirror":"$M","payload":"ui-from-$V"}
EOF
  cat > "$OUT/$M/other/tool.txt" <<EOF
tool-content-served-by-$M
EOF
  # 每个镜像一个独有的键，用于验证不同镜像同名/异名键互不串扰
  cat > "$OUT/$M/only-$V.txt" <<EOF
only-on-$M
EOF
done

# ---------- 128 MiB 大对象夹具（流式读取/RSS 核对用） ----------
# 内容由确定性 LCG 生成并带每镜像标记，三个镜像内容互不相同，可按字节复算校验。
# 可用环境变量 BLOB_BYTES 覆盖大小（例如缩小到几 MiB 做快速冒烟）。
BLOB_BYTES="${BLOB_BYTES:-$((128 * 1024 * 1024))}" node -e '
const fs = require("node:fs");
const path = require("node:path");
const out = process.argv[1];
const total = Number(process.env.BLOB_BYTES);
const seeds = { mirrorA: 0xa11ce, mirrorB: 0xb0b1e, mirrorC: 0xc0ffe };
const block = Buffer.alloc(64 * 1024);
for (const [mirror, seed] of Object.entries(seeds)) {
  const file = path.join(out, mirror, "big/blob-128m.bin");
  fs.mkdirSync(path.dirname(file), { recursive: true });
  const stat = fs.existsSync(file) ? fs.statSync(file) : null;
  if (stat && stat.size === total) {
    console.log(`  跳过已存在且大小匹配的 ${mirror} 大对象 (${total} 字节)`);
    continue;
  }
  let state = seed >>> 0;
  let written = 0;
  const marker = Buffer.from(`BIG-OBJECT-MIRROR=${mirror}\n`, "utf8");
  const fd = fs.openSync(file, "w");
  try {
    while (written < total) {
      for (let i = 0; i < block.length; i++) {
        state = (Math.imul(state, 1103515245) + 12345) >>> 0;
        block[i] = state >>> 16;
      }
      if (written === 0) marker.copy(block, 0);
      const n = Math.min(block.length, total - written);
      fs.writeSync(fd, block, 0, n);
      written += n;
    }
  } finally {
    fs.closeSync(fd);
  }
  console.log(`  生成 ${mirror} 大对象: ${file} (${written} 字节)`);
}
' "$OUT"

# ---------- 初始配置（起始版本 v1）：两个节点一致 ----------
cat > "$OUT/config-v1.json" <<'EOF'
{
  "version": "v1",
  "routes": [
    { "prefix": "dep/", "mirror": "mirrorA" },
    { "prefix": "", "mirror": "mirrorB" }
  ],
  "mirrors": {
    "mirrorA": { "base": "http://127.0.0.1:__PORT_A__" },
    "mirrorB": { "base": "http://127.0.0.1:__PORT_B__" },
    "mirrorC": { "base": "http://127.0.0.1:__PORT_C__" }
  }
}
EOF

# ---------- 目标配置 v2：dep/ 切到 mirrorB，默认路由切到 mirrorC ----------
cat > "$OUT/config-v2.json" <<'EOF'
{
  "version": "v2",
  "routes": [
    { "prefix": "dep/", "mirror": "mirrorB" },
    { "prefix": "", "mirror": "mirrorC" }
  ],
  "mirrors": {
    "mirrorA": { "base": "http://127.0.0.1:__PORT_A__" },
    "mirrorB": { "base": "http://127.0.0.1:__PORT_B__" },
    "mirrorC": { "base": "http://127.0.0.1:__PORT_C__" }
  }
}
EOF

# ---------- 发布计划（有序两批，每批一个节点） ----------
cat > "$OUT/plan.json" <<'EOF'
{
  "id": "rel-demo",
  "batches": [["node-1"], ["node-2"]],
  "targetConfigs": {
    "node-1": "__V2__",
    "node-2": "__V2__"
  }
}
EOF

echo "fixtures 已生成: $OUT"
find "$OUT" -type f | sort

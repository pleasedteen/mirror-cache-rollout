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

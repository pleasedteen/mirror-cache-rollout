#!/usr/bin/env bash
# 手动演示：拉起 3 个镜像 + 缓存 + 2 个代理 + 控制端，注入 v1 配置。
# 停止：bash scripts/stop-all.sh
set -euo pipefail
cd "$(cd "$(dirname "$0")/.." && pwd)"
bash scripts/setup.sh >/dev/null
mkdir -p run/logs run/data

PA=9201 PB=9202 PC=9203 PCACHE=9300 PCTL=9100 P1=9401 P2=9402
node dist/mirror/server.js --name mirrorA --root fixtures/mirrorA --port $PA     >run/logs/mirrorA.log 2>&1 &
node dist/mirror/server.js --name mirrorB --root fixtures/mirrorB --port $PB     >run/logs/mirrorB.log 2>&1 &
node dist/mirror/server.js --name mirrorC --root fixtures/mirrorC --port $PC     >run/logs/mirrorC.log 2>&1 &
node dist/cache/server.js  --port $PCACHE --capacity 4                           >run/logs/cache.log   2>&1 &
node dist/agent/server.js  --node-id node-1 --port $P1 --data-dir run/data/node-1 \
  --control http://127.0.0.1:$PCTL --cache http://127.0.0.1:$PCACHE             >run/logs/agent1.log  2>&1 &
node dist/agent/server.js  --node-id node-2 --port $P2 --data-dir run/data/node-2 \
  --control http://127.0.0.1:$PCTL --cache http://127.0.0.1:$PCACHE             >run/logs/agent2.log  2>&1 &
sleep 0.5
node dist/control/server.js --port $PCTL --data-dir run/data/control \
  --cache http://127.0.0.1:$PCACHE                                               >run/logs/control.log 2>&1 &

# 等待健康
for P in $PA $PB $PC $PCACHE $P1 $P2 $PCTL; do
  for _ in $(seq 1 50); do
    curl -sf "http://127.0.0.1:$P/__health" >/dev/null && break
    sleep 0.1
  done
done
sleep 1

# 注入 v1（替换端口占位符）
node -e '
const fs=require("fs"),http=require("http");
let c=JSON.parse(fs.readFileSync("fixtures/config-v1.json","utf8"));
for(const m of Object.keys(c.mirrors))c.mirrors[m].base=c.mirrors[m].base
 .replace("__PORT_A__",process.argv[1]).replace("__PORT_B__",process.argv[2]).replace("__PORT_C__",process.argv[3]);
for(const p of [process.argv[4],process.argv[5]]){
  const data=JSON.stringify({fence:1,config:c});
  const r=http.request({port:p,path:"/config",method:"POST",headers:{"content-type":"application/json","content-length":data.length}},res=>res.resume());
  r.end(data);
}
' $PA $PB $PC $P1 $P2
sleep 0.3

# 生成可直接使用的发布计划
node -e '
const fs=require("fs");
const v2=JSON.parse(fs.readFileSync("fixtures/config-v2.json","utf8"));
for(const m of Object.keys(v2.mirrors))v2.mirrors[m].base=v2.mirrors[m].base
 .replace("__PORT_A__",process.argv[1]).replace("__PORT_B__",process.argv[2]).replace("__PORT_C__",process.argv[3]);
fs.writeFileSync("run/plan.json",JSON.stringify({id:"rel-demo",batches:[["node-1"],["node-2"]],targetConfigs:{"node-1":v2,"node-2":v2}},null,2));
' $PA $PB $PC

cat <<EOF

服务已启动：
  镜像   mirrorA=$PA mirrorB=$PB mirrorC=$PC   统计: curl http://127.0.0.1:$PA/__stats
  缓存   $PCACHE (capacity=4)                  统计: curl http://127.0.0.1:$PCACHE/__stats
  控制端 $PCTL
  代理   node-1=$P1  node-2=$P2

常用命令：
  node dist/cli/ctl.js read --url http://127.0.0.1:$P1 --key dep/team/sdk.json
  node dist/cli/ctl.js submit --plan run/plan.json
  node dist/cli/ctl.js status
  node dist/cli/ctl.js verify | advance | pause | resume | complete | rollback

停止：bash scripts/stop-all.sh
EOF

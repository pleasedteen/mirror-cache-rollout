# 本地只读依赖查询服务

一套用 TypeScript + Node.js（零运行时第三方依赖）实现的本地只读依赖查询系统，包含：

| 组件 | 入口 | 职责 |
| --- | --- | --- |
| 镜像端 ×N | `dist/mirror/server.js` | 只读静态文件服务，按镜像夹具目录提供键内容，统计每键读取次数；`/stream` 分块流式读大对象 |
| 缓存端 | `dist/cache/server.js` | 全组共享缓存：复合键 `(mirror,key)`、LRU、容量上限、冷读单飞、发布期驻留保护（pin）；大对象磁盘 spool 多播 |
| 代理端 ×N | `dist/agent/server.js` | 收请求时捕获配置快照做最长前缀匹配，经缓存端取数；fence 单调防护；配置本地持久化；`/stream` 大对象流式入口 |
| 控制端 | `dist/control/server.js` | 单发布状态机：提交/推进/暂停/继续/核实/完成/回退，状态原子落盘，崩溃可接手 |
| 值班 CLI | `dist/cli/ctl.js` | 面向值班人员的命令行 |

## 一条命令跑全部测试

```bash
bash scripts/run-tests.sh
```

- 依赖安装**单独计时**输出；
- 测试本体由 `timeout 80s` 强制限制（本机实测约 45 秒）；
- 覆盖 86 项断言：分批发布、暂停继续、应答丢失、控制端崩溃与双故障接手、
  回退到起始版本、迟到请求拒绝、最长前缀匹配、共享缓存单飞、发布期 pin 与 LRU 回归，
  以及 128 MiB 大对象流式读取（首块时机、冷读多播单飞、晚加入读全、慢读/断开隔离、
  路由快照、峰值 RSS ≤ 48 MiB）。

## 手动启动与核对

```bash
npm install
npm run build
bash scripts/setup.sh           # 生成内容不同的本地镜像夹具 fixtures/
bash scripts/start-all.sh       # 拉起 3 镜像 + 缓存 + 2 代理 + 控制端，并注入 v1
```

读取与发布操作：

```bash
node dist/cli/ctl.js read --url http://127.0.0.1:9401 --key dep/team/sdk.json
# 大对象流式读取（可落盘，避免整对象进内存）
node dist/cli/ctl.js stream --url http://127.0.0.1:9401 --key big/blob-128m.bin --out run/blob.bin
node dist/cli/ctl.js submit --plan run/plan.json
node dist/cli/ctl.js status      # 各节点实际生效版本；无法核实时显示“待确认”
node dist/cli/ctl.js verify
node dist/cli/ctl.js advance     # 当前批全部核实生效后才能推进
node dist/cli/ctl.js pause
node dist/cli/ctl.js resume
node dist/cli/ctl.js complete
node dist/cli/ctl.js rollback
bash scripts/stop-all.sh
```

核对镜像读取次数与全组缓存驻留数：

```bash
curl -s http://127.0.0.1:9201/__stats   # mirrorA：totalReads/streamReads/perKey/lastReadEndAt/pid/rssBytes
curl -s http://127.0.0.1:9300/__stats   # 缓存：capacity/resident/pinned/upstreamCalls/coalescedCalls/streamReads/activeStreams/spoolBytes
```

## 关键语义如何保证

### 1. 最长前缀匹配与读快照

- 代理在 `/read` 入口**同步捕获当前配置快照**（`const snap = state`），
  路由匹配、镜像地址全部取自该快照；处理途中配置切换不影响在途请求，
  返回的仍是收到请求时选中镜像的内容（测试第 3 节用 800ms 延迟 + 中途切换验证）。
- 匹配规则：所有 `key.startsWith(prefix)` 的规则中取 `prefix` 最长者；
  空前缀为默认路由。

### 2. 发布状态机与批次纪律

- 同一时间只允许一轮未结束发布（`completed`/`rolled_back` 为终态）。
- `advance` 先核实当前批：未暂停且**所有节点** `/effective` 版本与目标一致才推进；
  节点不可达时状态记为“待确认”，绝不误判。
- 全部批次核实后 `complete` 才成功。
- 状态通过“临时文件 + rename”原子写入 `run/data/control/release.json`；
  fence 在发请求前分配并落盘，崩溃重启后可 `verify` + `push` 续推或回退。

### 3. 故障模型

- **生效应答丢失**：推送异常不回滚 fence，节点可能已生效；`verify` 以
  `/effective` 探活为准重新核实。
- **控制端突然退出**：代理配置已本地持久化（`run/data/<node>/config.json`），
  读取完全不经过控制端，照常服务；代理每秒重注册 + 拉取，控制端恢复后自动补推。
- **双故障**：控制端停机时代理重启，仍从本地配置独立服务；控制端重启后凭
  状态文件接手（测试第 5 节全覆盖）。

### 4. 暂停与回退

- 暂停只改控制端状态机，不向节点下发任何东西，节点生效版本保持到继续或回退。
- 回退目标是控制端持久化的**全局基线**（节点首次进入发布时捕获的起始配置，
  `run/data/control/baseline.json`），因此无论经过几轮发布，回退后都恢复各自起始版本。
- fence 全局单调递增、代理只接受严格更大的 fence：迟到的旧发布请求返回 409，
  无法再改动版本。

### 5. 全组共享缓存

- 复合键 `(mirror, key)`：不同镜像上的同名键各自缓存、各自回源、互不串扰。
- **并发冷读单飞**：同一复合键的并发请求共享一次回源 Promise，
  镜像端只被读一次，其余请求标记 `coalesced`。
- 容量上限可配置（`--capacity`）：有空位缓存回源成功结果；满额时冷读仍完成，
  常态按 LRU 淘汰最久未用条目。
- **发布期驻留保护**：控制端提交发布时调用缓存端 `/__release/start`，
  当时已驻留的条目全部 pin 并计入上限；发布期 pin 条目零淘汰、满额冷读不新增驻留。
  这样切换后走旧镜像的热读、回退后恢复旧路由的热读都能立即命中。
  `complete`/`rollback` 终态时 `/__release/end` 解除 pin，恢复常态淘汰。

### 6. 大对象流式读取（`/stream`，原 JSON `/read` 完全保留）

- **入口与快照**：代理新增 `GET /stream?key=...`，与 `/read` 在同一处**同步捕获配置快照**，
  路由匹配、镜像地址全程只看该快照；处理途中配置切换不影响在途流式请求。
- **首块早到**：镜像端 `/stream/<key>` 用 64 KiB 块的拉模式泵，响应头与首块立即下发，
  不等整对象读完；缓存端收到上游首块即转发，故首块在镜像把整对象发完之前到达客户端。
- **冷读单飞多播（磁盘 spool）**：同一复合键的首个冷读只向镜像发起一次流式回源，
  响应块先落缓存端本地 spool 文件（不进堆），再分发给订阅者。后到的订阅者——
  哪怕在首块已送出、回源尚未结束时才加入——打开同一 spool 文件从第 0 字节追读，
  因此两边都读全、镜像只被读一次；统计上仍是一次 `upstream` + 一次 `coalesced`。
- **慢读/断开隔离**：每个订阅者独立文件描述符 + 独立背压泵，慢客户端只阻塞自己，
  不影响同 hub 的其他读者；任一客户端断开仅摘除自己的订阅者，回源与其他读者照常读完。
  泵的所有等待点都可被连接关闭中止，不会留下悬挂引用（hub 引用计数归零即摘除）。
- **驻留规则不变**：小对象（≤ `--inline-bytes`，默认 1 MiB）仍以内联字符串驻留；
  大对象以 spool 落盘后的文件驻留，LRU/pin 仍按“条目数”计数，规则与容量上限完全沿用，
  命中时分块从文件读出、进程内不保留对象副本。原 JSON `/get`、`/read` 的响应结构与语义不变。
- **内存有界**：流式全程每连接在途缓冲仅数十 KiB，128 MiB 对象不会整体进入任一进程内存；
  测试用 `/proc/<pid>/status` 的 `VmHWM` 核对镜像、缓存、参与读取的代理相对各自空闲峰值
  RSS 增量均 ≤ 48 MiB（测试进程以 `MALLOC_ARENA_MAX=2` 约束 glibc 多 arena 原生页保留）。

## 目录结构

```
src/
  common/      HTTP 封装（含流式 openStream）、原子写、路由匹配、类型
  mirror/      镜像端（只读 + 读取计数 + 延迟/节流测试钩子 + /stream 拉模式泵）
  cache/       共享缓存端（LRU + single-flight 多播 + pin + 大对象磁盘 spool）
  agent/       代理端（快照读取/流式 + fence 防护 + 本地持久化）
  control/     控制端（发布状态机 + 基线/状态持久化）
  cli/         ctl 值班命令行（read / stream）
tests/e2e.ts   端到端测试（86 项断言，含 128 MiB 流式与峰值 RSS 核对）
scripts/       setup / start-all / stop-all / run-tests
fixtures/      三个内容互不相同的镜像夹具（setup.sh 生成，含 128 MiB 大对象 big/blob-128m.bin）
```

## 端口约定（本地演示）

| 组件 | 端口 |
| --- | --- |
| mirrorA / mirrorB / mirrorC | 9201 / 9202 / 9203 |
| cache | 9300 |
| control | 9100 |
| agent node-1 / node-2 | 9401 / 9402 |

所有服务仅监听 `127.0.0.1`。

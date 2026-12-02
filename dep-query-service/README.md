# 本地只读依赖查询服务

一套用 TypeScript + Node.js（零运行时第三方依赖）实现的本地只读依赖查询系统，包含：

| 组件 | 入口 | 职责 |
| --- | --- | --- |
| 镜像端 ×N | `dist/mirror/server.js` | 只读静态文件服务，按镜像夹具目录提供键内容，统计每键读取次数 |
| 缓存端 | `dist/cache/server.js` | 全组共享缓存：复合键 `(mirror,key)`、LRU、容量上限、冷读单飞、发布期驻留保护（pin，按 epoch 标识并落盘） |
| 代理端 ×N | `dist/agent/server.js` | 收请求时捕获配置快照做最长前缀匹配，经缓存端取数；fence 单调防护；配置本地持久化；保护闸门（等 pin 生效才应用首批配置） |
| 控制端 | `dist/control/server.js` | 单发布状态机：提交/推进/暂停/继续/核实/完成/回退，状态原子落盘，崩溃可接手；启动与缓存端自动对账 |
| 值班 CLI | `dist/cli/ctl.js` | 面向值班人员的命令行 |

## 一条命令跑全部测试

```bash
bash scripts/run-tests.sh        # 主链路 58 项断言
bash scripts/run-handoff.sh      # 交接专项 45 项断言（两处崩溃 + 迟到通知 + 保护闸门）
```

- 依赖安装**单独计时**输出；
- 主测试本体由 `timeout 80s` 强制限制（本机实测约 4–6 秒），交接专项硬上限 60 秒（实测约 2–5 秒）；
- 主测试覆盖 58 项断言：分批发布、暂停继续、应答丢失、控制端崩溃与双故障接手、
  回退到起始版本、迟到请求拒绝、最长前缀匹配、共享缓存单飞、发布期 pin 与 LRU 回归。
- 交接专项覆盖 45 项断言：提交/收尾两个交接窗口的控制端突然退出与重启接手、
  pin 首次快照不可变、代理保护闸门、缓存保护落盘恢复、复用发布 ID 时旧轮迟到 start/end 失效。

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
node dist/cli/ctl.js submit --plan run/plan.json
node dist/cli/ctl.js status      # 各节点实际生效版本；无法核实时显示“待确认”
node dist/cli/ctl.js verify
node dist/cli/ctl.js advance     # 当前批全部核实生效后才能推进
node dist/cli/ctl.js pause
node dist/cli/ctl.js resume
node dist/cli/ctl.js complete
node dist/cli/ctl.js rollback
node dist/cli/ctl.js reconcile-cache   # 崩溃交接后手工触发控制端与缓存端保护对账
bash scripts/stop-all.sh
```

核对镜像读取次数与全组缓存驻留数：

```bash
curl -s http://127.0.0.1:9201/__stats   # mirrorA：totalReads / perKey 每键读取次数
curl -s http://127.0.0.1:9300/__stats   # 缓存：capacity/resident/pinned/upstreamCalls/coalescedCalls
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
- **交接崩溃（提交/收尾窗口）**：
  - 提交时控制端**先原子落盘发布状态、再调用缓存 start**；若在该窗口崩溃，
    重启后凭落盘状态识别未完成轮次，自动向缓存端重发幂等 start 接手原轮，
    值班人员 `push`/`verify`/`advance` 即可继续发布。
  - `complete`/`rollback` **先落盘终态、再发缓存 end**；若 end 未送达进程就退出，
    pin 会一直锁在旧发布。控制端重启时按已落盘终态自动对账、补发 end 解除保护，
    恢复常态淘汰，下一轮即可提交；也可用 `reconcile-cache` 手工触发对账。
  - 缓存端把保护期状态（epoch、releaseId、首次 pin 快照）原子落盘到
    `run/data/cache/releases.json`，缓存自身重启后保护依旧有效。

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
- **发布期驻留保护（pin）**：
  - 控制端提交发布时调用缓存端 `/__release/start`，当时已驻留的条目全部 pin
    并计入上限；发布期 pin 条目零淘汰、满额冷读不新增驻留。这样切换后走旧镜像的
    热读、回退后恢复旧路由的热读都能立即命中。
  - 每轮发布带控制端分配的单调递增 **epoch**（`run/data/control/release-seq.json`）。
    同一 epoch 的重复 start 是重发，**沿用首次 pin 快照、不重新快照**，因此发布期
    后填入驻留的条目不纳入保护；`complete`/`rollback` 终态时 `/__release/end` 解除 pin。
  - **下一轮可以复用同一个发布 ID**：缓存端只按 epoch 判定轮次。旧轮迟到的 start
    命中已结束记录返回 409(stale)、迟到的 end 返回 200(stale) 且 `unpinned=0`，
    都不会改变新轮的保护状态或集合。
  - 控制端提交前查询缓存 `/__release/watermark` 对齐 epoch 水位，即便控制端数据
    被清空重建，新轮 epoch 在缓存视角仍然严格单调。
- **代理保护闸门**：带 epoch 的发布配置必须等缓存端同 epoch 保护生效（
  `/__release/active` 核实）才应用，否则返回 503 等待控制端重推/拉取循环重试；
  保护持续到本轮完成或回退。不带 epoch 的直接注入（运维/起始配置）保持旧行为不走闸门。

## 目录结构

```
src/
  common/      HTTP 封装、原子写、路由匹配、类型
  mirror/      镜像端（只读 + 读取计数 + 测试延迟钩子）
  cache/       共享缓存端（LRU + single-flight + 按 epoch 落盘的 pin）
  agent/       代理端（快照读取 + fence 防护 + 保护闸门 + 本地持久化）
  control/     控制端（发布状态机 + 基线/状态/epoch 持久化 + 缓存对账）
  cli/         ctl 值班命令行
tests/e2e.ts       端到端测试（58 项断言）
tests/handoff.ts   交接专项测试（45 项断言：两处崩溃 + 迟到通知 + 闸门）
scripts/       setup / start-all / stop-all / run-tests / run-handoff
fixtures/      三个内容互不相同的镜像夹具（setup.sh 生成）
```

## 端口约定（本地演示）

| 组件 | 端口 |
| --- | --- |
| mirrorA / mirrorB / mirrorC | 9201 / 9202 / 9203 |
| cache | 9300 |
| control | 9100 |
| agent node-1 / node-2 | 9401 / 9402 |

所有服务仅监听 `127.0.0.1`。

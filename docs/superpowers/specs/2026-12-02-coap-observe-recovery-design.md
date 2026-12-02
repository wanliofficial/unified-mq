# CoAP Observe 跨节点与崩溃恢复 — 设计稿

> 状态：**设计评审中**（2026-12-02）。本稿把 ADR-031 冻结为「非目标」的
> **「Observe 跨节点与崩溃恢复」**（`docs/todo.md` P3）解冻为独立交付，走
> spec → ADR → plan → 实现。评审通过后另立 **ADR-038** 记录解冻与冻结决策，
> 本稿与 ADR-038 冲突时以 ADR-038 为准。
>
> 前置：S11-A/B（CoAP + Observe，ADR-031 §D2）、S12-D（owner 权威日志 + 跨节点
> 读写路由，ADR-034）、会话复制（`broker_subscription` 三层持久化 + ra 复制）。

## 1. 背景：为什么是「非目标」，以及现在为什么能解冻

RFC 7641 的 Observe 关系（`{IP,Port,Token}` → dest/tenant/seq/…）与未确认通知
表 `pending` 都在 `coap_listener` 进程内存里（ADR-031 §D2：`coap_observe` 是纯
函数，订阅本身在 `broker_subscription`，listener 兼 notify pid）。因此：

- **listener 重启 / 节点崩溃** → 两张表清空，对端在 `Max-Age` 内收不到通知，只能
  自己重新 `Observe=0`；
- **跨节点**（多节点部署 + 外部 LB 把客户端重钉到另一节点）→ 同理，新节点不认识
  这个观察关系。

ADR-031 把它列为非目标，是**当时**的克制：跨节点需要「观察关系成为集群共享
状态」，而 S11-B 只做单进程内存。现在 S12-D 的 owner 路由 + `broker_subscription`
的持久化/复制底座已经就位，具备了把它做成集群能力的地基。

## 2. 目标 / 非目标

**目标**：

1. **单节点崩溃 / 重启恢复**——同一节点 `coap_listener` 重启（配置变更、优雅
   重启、进程崩溃但节点存活）后，既有观察关系与**订阅**自动恢复，客户端在
   `Max-Age` 内无感继续收通知，无需重新 `Observe=0`。
2. **跨节点故障转移**——多节点 + 外部 LB，客户端固定节点 A，A 宕掉后 LB 重钉到
   节点 B，B 接管该观察并继续向同一 `{IP,Port}`（DTLS/OSCORE 为当前
   `{IP,Port}`）发通知。

**非目标**（本稿明确不做，避免范围蔓延）：

- **通知不变成 QoS 1 / 不补投崩溃前丢失的消息**——跨故障间隙的通知是
  **at-most-once**（见 §3）。
- **`pending`（未确认 CON 重传表）不跨重启 / 故障保留**——重传定时器是进程内、
  绑 socket 的，未确认通知本就是 best-effort，恢复后丢弃是诚实口径。
- **group OSCORE / OSCORE 叠加 Observe**（ADR-037 已冻结，另属非目标）。
- **CoAP over TCP/WebSocket**（RFC 8323，独立非目标）。

## 3. 诚实合约（交付前写清、可被测试钉住）

> **观察关系 survive 并恢复；跨故障间隙的个别通知 at-most-once（可能丢失，
> 绝不重复致腐）。**

依据 RFC 7641：客户端用 Observe 序列**只为**检测乱序 / 重复并丢弃 seq ≤ 已见值，
且只要求序列**单调**、不要求**连续**。所以故障转移后 B 从「最后持久化的检查点
seq」之上续发，间隙里 A 发了但没落盘的若干条要么丢失（未到）、要么在边界被
客户端按 seq 丢弃——都不会致腐。这与既有「CON 通知 = datagram 级重传、**不是**
QoS 1」的口径一致。

## 4. 关键决策

- **D1 — 持久键双栈（身份 + 五元组）**。观察关系的持久键
  `Key = {key_kind, key}`：
  - `key_kind = principal`：`key` = `broker_security` 主体（DTLS / OSCORE）。身份
    稳定、可跨节点可靠恢复，对端点变化鲁棒。
  - `key_kind = endpoint`：`key` = `{IP,Port,Token}`（明文 UDP）。五元组随传输，
    **依赖 LB 保留客户端源 IP:port 且重钉**（见 D7）。
  - 运行时热路径仍按 `{IP,Port,Token}` 索引（`observes` map 不变），持久键只是
    registry 的寻址方式。
- **D2 — registry 用 ra 组 + 本地缓存镜像**。新 `coap_observe_registry`：一个
  ra 组持有复制的 `#{Key => Record}` map；register/deregister 是 ra **Op**（低频），
  `seq` 检查点是**摊销** ra Op；**读全部走本地缓存镜像**，绝不在 ra 热路径上
  （ADR-010 数据路径原则）。Record：
  `#{key_kind, key, dest, tenant, max_age, checkpointed_seq, last_notified}`。
- **D3 — active notifier = 持有客户端 socket 的节点**。`coap_listener` 继续是
  notify pid 且持有 UDP socket；它对自己 socket 收到的客户端就是 active
  notifier。`observes` 内存 map 是该 registry 的本地投影，启动时从镜像填充、
  register/deregister 时更新。通知热路径 = 内存 map + socket 发送 + 摊销检查点，
  **零 ra**。
- **D4 — CoAP 订阅改 `persist=true`**。观察订阅从 `attach(<<"coap">>, self(),
  false)` 改为 `persist=true`，让 `broker_subscription` 持久化并复制订阅；重启 /
  故障转移后新 listener 能 `attach(self())` 续为 notify pid。**订阅层不重造**
  （复用既有三层持久化 + `session_replicator`）。共享 `<<"coap">>` 客户端
  订阅可被多节点 listener 同时 attach（fanout 订阅，已支持）。
- **D5 — `pending` 不持久**。未确认 CON 重传表留在各节点进程内存，不复制。恢复 /
  故障转移后丢弃（at-most-once，§3）。
- **D6 — seq 检查点摊销**。active notifier 在内存推进 `seq`，每
  `observe_seq_checkpoint_advances`（默认 64）次前进或 `observe_seq_checkpoint_ms`
  （默认 1000）ms 把 `checkpointed_seq`/`last_notified` 摊销落 ra。与
  `coap_oscore_replay` 的 `flush_advances`/`flush_ms` 同一套摊销纪律。
- **D7 — 明文 UDP 故障转移依赖前置 LB 假设（如实声明）**。明文 UDP 的 `{IP,Port}`
  跨节点稳定要求：**源保持 + 重钉**的 LB，理想是 floating VIP（客户端视角源
  IP:port 与目的端口在 A/B 上一致）。DTLS/OSCORE 走 principal 键、不依赖此
  假设（端点变了也能认出主体并续）。此假设写进能力矩阵，不隐藏。

## 5. 架构与组件

```
                 ┌──────────────────────────────────────────┐
                 │  ra 组: coap_observes (复制 map)           │
                 │  #{Key => #{dest,tenant,max_age,          │
                 │            checkpointed_seq,last_notified}}│
                 └───────────────▲────────────┬─────────────┘
                      摊销检查点 Op│            │本地缓存镜像读
   register/dereg Op│             │            ▼
                 ┌───────────────┴───────────────────────────┐
  节点 A         │ coap_observe_registry (API/镜像 + ra Op)     │
                 └───────────────▲────────────┬─────────────┘
                                │镜像         │
                 ┌──────────────┴──┐   ┌──────┴───────────────┐
                 │ coap_listener A  │   │ coap_listener B       │
                 │ observes(内存)   │   │ observes(内存)        │
                 │ pending(内存)    │   │ pending(内存)         │
                 │ UDP socket ──────┼──▶│ UDP socket            │
                 └───────┬──────────┘   └──────────────────────┘
                         │attach(persist=true) 续 notify pid
                 ┌────────┴───────────────────────────────────┐
                 │ broker_subscription (订阅持久化+复制, 复用) │
                 └────────────────────────────────────────────┘
```

- **`coap_observe_registry`**（新）——ra 组的所有者 + 本地镜像。纯 API：
  `register/1`、`deregister/1`、`checkpoint/2`、`lookup/1`、`all/0`（镜像读）。
  ra 组定义照 `broker_rebalance` / 会话分区配置组的既有套路。
- **`coap_listener`**（改）——启动序列从镜像 `reload observes` → 逐条重新
  `attach` 到已持久化订阅 → 续；register/deregister 写 registry；seq 推进 +
  摊销检查点。
- **`broker_subscription`**（复用，不改语义）——CoAP 订阅 `persist=true`。

## 6. 数据流

1. **Observe=0**：`registry:register`（ra Op）→ `subscribe(<<"coap">>,dest,0,Tenant)`
   + `attach(self(), persist=true)` → 回初始 `2.05 Observe:0`。
2. **kernel publish → `broker_deliver`**：读本地 `observes` map → 造通知 → 内存推进
   `seq` → 发 socket → 摊销 `checkpoint` 到 ra。
3. **重启**：`coap_listener` init 从镜像读回 `observes` → 逐条 `attach` 到持久化的
   订阅 → 恢复（不主动重发，下一条 publish 从检查点 seq 续）。
4. **故障转移（明文 UDP）**：LB 把客户端重钉到 B；B 的镜像里已有
   `{endpoint,{IP,Port,Token}}` 观察；B 收到该端点+token 的报文即重新匹配并发通知
   到 `{IP,Port}`。**恢复时机 = 客户端下一次联系 B**（重钉后客户端的下一条报文 /
    CON 重传触发匹配），B 不会主动向旧端点推送——这是诚实口径，不是无缝主动推送。
5. **故障转移（DTLS/OSCORE）**：客户端在 B 完成握手 / 解保护后带 principal；B 的
   镜像里有 `{principal, P}` 观察；B 绑定当前 `{IP,Port}` 续发——端点变了也认得出。
   同为「客户端在 B 现身后续」，但 principal 使 B 能认出这是同一个观察。

## 7. 边界与错误处理

- **ra 组在 boot 不可用**：listener 以空 observes 启动（**降级 = 今天的行为**，
  观察靠客户端重 `Observe=0` 重建），记 warning。单节点也跑 ra，故常态仍走 registry。
- **重启后订阅缺失**（订阅层未持久化或被清）：该观察是陈旧的，从 registry 删除
  （`deregister`），客户端自然重注册。
- **同键重复注册**（两节点同时注册同一 Key）：registry 按 Key 去重，第二次是幂等
  更新。
- **seq 边界复用**：故障转移后新节点从 `checkpointed_seq+1` 续；若与 A 未落盘的
  若干条重叠，客户端按 seq ≤ 已见值**丢弃**，不致腐（§3）。
- **时钟**：`last_notified` 与既有同口径（单调钳制，避免负 epoch 反转比较）。

## 8. 配置

- `observe_persistence`（默认 `true`）——总开关；`false` = **完全等于今天的行为**
  （内存 only、不 HA），零回归。
- `observe_seq_checkpoint_advances`（默认 `64`）、`observe_seq_checkpoint_ms`
  （默认 `1000`）——摊销旋钮，对应 OSCORE 的 `flush_advances`/`flush_ms`。
- 全部走 listener env，缺省不改既有部署行为。

## 8.5 实现风险与开放问题（评审须拍板）

这些不是本稿能单方面定死的，plan 阶段须逐条确认或转 ADR 决策：

1. **跨节点通知出口（最关键）**。S11-B 的 `broker_deliver` 是**本地** fanout（订阅
   的 owner 节点把消息投给本地 attach 的 notify pid）。但故障转移后，**持有客户端
   socket 的节点 B 未必是订阅 owner 节点 A**。因此要么：
   - (a) ADR-034 的跨节点读路由已能把消息送达 B 上的 attach（需核实其 fanout 是否
     覆盖非 owner 节点上的 notify pid）；或
   - (b) 新增「owner → socket 节点」的跨节点通知路由。
   这是本 spec 最大的技术不确定性，plan 第一步必须先验证 ADR-034 现有能力再定方案。
2. **共享 `<<"coap">>` 客户端多节点 attach**。明文 UDP 全部观察共用固定
   `<<"coap">>` 客户端订阅；多节点 listener 同时 `attach` 到同一订阅是否被
   `broker_subscription` 支持、会不会互相踩 attachment，须核实（DTLS/OSCORE 各
   principal 独立客户端，风险较低）。
3. **ra 组新增成本**。新 ra 组的 boot / join / snapshot 与既有组的交互；须确认不
   引入 boot 期 ra 依赖环（ADR-008/010 约束）。
4. **故障转移的 seq 边界体验**。边界几条被客户端按 seq 丢弃，功能上无损，但 CT 要
   如实断言「恢复后 seq 单调、无重复致腐」，不假装零丢失。

## 9. 测试计划（CT + 真实证据）

- **`coap_observe_registry_SUITE`**（新，纯）：ra Op 往返、按 Key 去重、seq 单调、
  镜像读不与 ra 写竞争、检查点摊销。
- **单节点崩溃 / 重启恢复**（真实 UDP，`port => 0`）：注册观察 → 杀掉 listener →
  重启 → 断言观察关系**已恢复**、订阅**已重新 attach**、下一条 publish 无需客户端
  重 `Observe=0` 即通知到。
- **跨节点故障转移**（真实 dist，2 节点 + LB 模拟）：节点 A「死」→ 客户端流量重钉
  B → B 向同一客户端端点续发通知。
- **双栈键**：DTLS/OSCORE principal 键（端点变化后仍续）vs 明文 UDP endpoint 键。
- **源码级变异（各只打红目标用例，证明非空转）**：
  - 检查点从不推进（`checkpointed_seq` 恒 0）→ 故障转移 seq 复用 / 恢复 seq 例红；
  - 重启时不读 registry 镜像 → 崩溃恢复例红；
  - `persist=true` 改回 `false` → 崩溃恢复例红（订阅不持久）。
- **全量门禁**：`rebar3 ct` 零回归、`dialyzer` 0 新增、`xref` 不变、
  `rebar3 release` 装配成功。

## 10. 文档与 ADR

| 文件 | 改动 |
|---|---|
| `docs/adr/038-coap-observe-recovery.md` | **新 ADR**：解冻 P3「Observe 跨节点与崩溃恢复」；记录 D1–D7、at-most-once 合约、LB 假设、`pending` 不持久 |
| `docs/adr/031-coap-frontend-boundary.md` | 「非目标」中「Observe 跨节点 / 崩溃恢复」一条标注「已由 S11-F 交付（ADR-038）」，冻结文本不改、只加指链 |
| `docs/protocol-compatibility.md` | §4.24 能力列 Observe 行追加「跨节点 / 崩溃恢复（S11-F）」；限制清单去掉「Observe 无跨节点 / 崩溃恢复」，`此前：` changelog 首段 |
| `docs/security.md` | §12.6（CoAP）追加恢复边界；若 §12 有对应未实现项清单则同步 |
| `docs/roadmap.md` | S11 子阶段表新增 S11-F 行；Gate S11 证据追加 |
| `docs/todo.md` | P3「Observe 跨节点与崩溃恢复」标记已交付（ADR-038） |
| `progress.md` / `README.md` | 追加 S11-F 交付条 |

## 11. 交付签认（Gate S11-F）

- [ ] 单节点崩溃 / 重启恢复：观察 + 订阅自动恢复，客户端无感续（CT 钉住）
- [ ] 跨节点故障转移：A 死 → B 续发同一客户端端点（真实 dist CT）
- [ ] 双栈键：DTLS/OSCORE principal 键、明文 UDP endpoint 键均覆盖
- [ ] at-most-once 合约写入能力矩阵 + ADR-038（不伪装成 QoS 1）
- [ ] 源码级三条变异各自只打红目标用例
- [ ] 全量门禁：CT 零回归 / dialyzer 0 新增 / xref 不变 / release 成功
- [ ] `docs/protocol-compatibility.md` §4.24、`docs/security.md`、roadmap、todo、progress、README 同步

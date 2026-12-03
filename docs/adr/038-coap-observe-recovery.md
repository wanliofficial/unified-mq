# ADR-038：CoAP Observe 跨节点与崩溃恢复——durable registry 双栈键、ra 复制 + 本地镜像、at-most-once 合约

- **状态**：已采纳（S11-F 设计评审签认，2026-12-02；实现证据在「落地证据」节随交付追加）
- **日期**：2026-12-02
- **关联**：ADR-001（协议 Adapter 与消息内核分离）、ADR-007（可靠性三档）、ADR-010（ra 为唯一真相 + 本地 ETS 镜像、数据路径不碰 ra）、ADR-013（cursor 订阅）、ADR-016（可观测最小集）、ADR-031（CoAP 前端边界：Observe 归订阅层、CON 为 datagram 级确认）、ADR-037（OSCORE；本 ADR 与之正交）
- **关联文档**：设计 [`docs/superpowers/specs/2026-12-02-coap-observe-recovery-design.md`](../superpowers/specs/2026-12-02-coap-observe-recovery-design.md)、计划 [`docs/superpowers/plans/2026-12-02-coap-observe-recovery.md`](../superpowers/plans/2026-12-02-coap-observe-recovery.md)、[`docs/protocol-compatibility.md`](../protocol-compatibility.md) §4.24、[`docs/security.md`](../security.md) §12.6
- **事实来源**：RFC 7641（Observe）、RFC 7252 §4.8.2/§5.2.1；OTP 29.1.2 实测；`ra`（`ra_machine`、`ra:process_command/3`、`ra:local_query/2`、`ra:start_or_restart_cluster/3`）

## 背景（Context）

S11-B 把 Observe（RFC 7641）映射到 `broker_subscription` + ADR-013 cursor，**观察关系表 `observes` 与未确认通知表 `pending` 都在 `coap_listener` 进程内存里**。S11-B 收口时如实留了一条缺口：**listener 重启即空、跨节点不可见**；对端不会收到错误，只会在 `Max-Age` 内收不到通知，需自己重新 `Observe=0`。这条缺口被冻在 P3「明确不做」里（ADR-031 非目标）。

它之所以能解冻，是因为两件先前不存在的事现在存在了：

1. **S12-D 跨节点投递**（ADR-034）让「发布到任一节点 → 通知落到持有客户端 socket 的节点」成为既有能力，故障转移不再需要第二套消息内核。
2. **`ra` 元数据组**（`broker_cluster_meta`）已证明「低频 Op 走 ra、读走本地 ETS 镜像」这套形状在 OTP 29 上可用（ADR-010）。

于是 S11-F 拆成两阶段并各自独立交付：**Phase 1 = 单节点崩溃/重启恢复**（durable 节点本地 store + 启动重 attach），**Phase 2 = 跨节点故障转移**（ra 复制注册表 + 本地镜像并集重载）。两阶段共用一份 `coap_observe_registry` 纯核心与同一套持久键。

## 诚实合约（交付前写清、可被测试钉住）

> **观察关系 survive 并恢复；跨故障间隙的个别通知 at-most-once（可能丢失，绝不损坏/乱序）。**

拆开是三条可验证的承诺：

1. **关系恢复**：listener 重启（Phase 1）或客户端被 LB 重钉到另一节点（Phase 2）后，后续 publish **继续**向同一客户端 socket 发通知，`Observe` 序列**严格单调递增**（`Seq2 > Seq1`，同 token）。
2. **at-most-once**：故障间隙内可能有一条通知没发出（`pending` 不持久，D5）；恢复后**不会**补发、**不会**重复、**不会**回退序列。要「一条不丢」不是本 ADR 的承诺，也不假装成 QoS 1（ADR-031 §D3 不变）。
3. **绝不损坏**：恢复出的关系是一个**完整、可继续**的关系；不存在「序列倒退」「token 错配」「把关系挂到错误端点」这类损坏态。

**没有**承诺的部分（如实声明）：exactly-once 通知、`pending` 跨崩溃保活、principal 键（DTLS/OSCORE）关系的自动重 attach（D1 边界，见下）。

## 决策

### D1. 持久键双栈：`{principal, P}` 优先，否则 `{endpoint, {IP,Port,Token}}`

观察关系的持久键 `Key = {key_kind, key}`：

| `key_kind` | `key` | 适用 | 恢复语义 |
|---|---|---|---|
| `principal` | `broker_security` 主体（DTLS / OSCORE） | 有稳定身份 | 身份稳定、对端点变化鲁棒；**Phase 1 只持久化、不自动重 attach**（transport 无法确定性重建，见「边界」） |
| `endpoint` | `{IP, Port, Token}` | 明文 UDP（`principal = undefined`） | 可完整重建（re-subscribe + attach）；**依赖 LB 保留客户端源 `IP:port` 且重钉**（D7） |

`observe_key(IP, Port, Token, St)` 先看 `endpoint_identity({IP,Port}, St)` 是否给出 binary `Principal`：是则用 principal 键，否则退回五元组端点键。**运行时热路径仍按 `{IP,Port,Token}` 索引**（`observes` map 不变）——持久键只是 registry 的**寻址方式**，不改变通知路径。

### D2. 注册表用 ra 组 + 本地 ETS 镜像；读绝不在 ra 热路径上

新 `coap_observe_registry`（**纯核心**）+ `coap_observe_ra`（facade）+ `coap_observe_ra_machine`（`ra_machine`）：

- ra 组（cluster `coap_observe`，server id `{coap_observe_ra, Node}`）持有复制的 `#{Key => Record}`；`register`/`deregister`/`checkpoint` 是 **ra Op**（低频）。
- `apply/3` 把每次提交**镜像**进节点本地 ETS `coap_observe_ra_mirror`；**所有读走本地镜像**（`mirror_lookup`/`mirror_all`），绝不 `ra:local_query` 到热路径（ADR-010 数据路径原则）。
- 写走 `ra:process_command({?SERVER, node()}, Op, Timeout)`——**不能**用 `{local, ServerId}`（ra 不接受，实测 `{local,_}` 非法）；这是唯一的共识往返，且只在 register/deregister/checkpoint 时发生。
- 启动水合：facade `init/1` 用 `ra:local_query/2` 把已提交状态灌进镜像，因此 follower / facade 重启也能从复制状态重建本地视图。

Record 形状：`#{dest, tenant, max_age, checkpointed_seq, last_notified}`（key 由 map 键承载）。

### D3. active notifier = 持有客户端 socket 的节点

`coap_listener` 仍是 notify pid 且持有 UDP socket；它对本 socket 收到的客户端就是 **active notifier**。`observes` 内存 map 是该 registry 的本地投影，启动时从镜像填充、`register`/`deregister` 时更新。通知热路径 = 内存 map + socket 发送 + 摊销检查点，**零 ra**（D2）。

这与 S12-D 的分工一致：**谁持有 socket 谁发通知**，注册表只解决「关系在哪、怎么找回」，不解决「谁发」。

### D4. CoAP 订阅改写 `persist=true`

观察订阅从 `attach(<<"coap">>, self(), false)` 改为 `persist=true`，让 `broker_subscription` 持久化并复制该订阅；重启后 re-subscribe 拿回**同一个 SubRef**（`attach/3` 幂等）。这是关系「重 attach 后立刻能收到通知」的前置条件——没有它，恢复出的关系是空壳。

### D5. `pending` 不持久

未确认 CON 重传表留在各节点进程内存，**不复制、不落盘**。恢复/故障转移后丢弃。理由：`pending` 是「本次传输的在途重传」而非「观察关系的状态」，持久化它等于承诺补发，与 at-most-once 合约冲突，还会引入跨节点重传去重这类复杂度。代价是故障间隙内的一条在途通知丢失——这正是合约第 2 条。

### D6. seq 检查点摊销（不每次通知都写 ra）

active notifier 在内存推进 `seq`，按 `observe_seq_checkpoint_advances`（默认 **64** 次通知）**或** `observe_seq_checkpoint_ms`（默认 **1000** ms）取先到者，把 `checkpointed_seq` 落一次 durable/ra。`= 1` 退化为每通知一次（高保证档，代价是每通知一次共识往返，测试用它保证确定性）。`= 0` 语义同 write-through（`N1 >= 0` 恒真）。

**崩溃窗口**：两次检查点之间的通知丢失是「at-most-once」，不是损坏——重启从 `checkpointed_seq` 续号，客户端对 `seq <= 已见` 的通知**本来就丢弃**（RFC 7641 §4.4），所以重发/重叠是安全的、不可见的。

**注意**：`observe_checkpoint` 只在**存在节点本地 `coap_observe_store`**（`observe_store() = whereis(coap_observe_store)`）时才触发；没有 store 时 seq 前进**不**被检查点、也不进 ra 镜像（但 `register` 仍经 `store_put` 镜像）。这是 Phase 1/2 一致性的一处已知细节：要跨节点序列单调，部署必须开 store。

### D7. 明文 UDP 故障转移依赖前置 LB 假设（如实声明）

明文 UDP 的 `{IP,Port}` 跨节点稳定，要求一个**源保持 + 重钉**的 LB（理想是 floating VIP：客户端视角源 `IP:port` 与目的端口在 A/B 上一致）。本 ADR **不**实现 LB，也**不**在协议层做客户端重定向；DTLS/OSCORE 走 principal 键、**不依赖**此假设（但受 D1 的 Phase 1 边界约束）。若部署的 LB 不满足源保持，则端点键在故障转移后指向错误端点——这是部署形态问题，不是实现缺陷，测试无法替部署方保证。

### D8. supervisor 门控：单节点保持原子进程列表不变

- `coap_observe_store` 子进程：仅当 `observe_persistence = true`（默认）**且** `observe_store_mode = durable`（默认 `memory`）时启动。出厂默认 **memory → 不起 store 进程**，行为与改进前逐字节一致。
- `coap_observe_ra` 子进程：仅当 `broker_cluster, members` 长度 **> 1**（`clustered/0`，直接读 env、无 meta 进程依赖）时启动，`restart => transient`（组起不来不拖垮 `one_for_all` 前端；listener 的 store seam 保持 no-op，Phase 1 语义照旧）。
- 单节点：`coap_app_SUITE` 仍看到**一个** listener 子进程，`clustered/0 = false` → 不加 ra 子进程。

## 架构与组件

| 模块 | 职责 | 阶段 |
|---|---|---|
| `coap_observe_registry` | 纯核心：record 构造、`register/4`、`checkpoint/4`、`apply/2`、`lookup/2`、`all/1` | Phase 1 |
| `coap_observe_store` | 节点本地 durable 存储（`gen_server`）：整表 temp/fsync/rename 到 `<data_dir>/observe/observes.ber`；`memory` 模式只持内存 | Phase 1 |
| `coap_observe_ra` | ra facade（`gen_server`，ctl 名 `coap_observe_ra_ctl`）：`start_link/ensure_running/running/stop/put/delete/checkpoint/lookup/all` | Phase 2 |
| `coap_observe_ra_machine` | `ra_machine`：`apply/3` 维护 ETS 镜像 `coap_observe_ra_mirror`；`snapshot_installed/4` 重建镜像 | Phase 2 |
| `coap_listener` | seam：`store_put/store_delete` 同时写本地 store **与** ra 镜像（facade 运行时）；`reload_observes` 启动并集重 attach；`observe_checkpoint` 摊销 | Phase 1+2 |

**数据流（通知）**：publish → 内核 dispatch → `dispatch_notifications/2` → 每条匹配关系 `notify_one/5`（内存 map 读）→ socket 发送 → `observe_checkpoint`（每 N 次/每 ms）。**恢复**：listener `init/1` → `reload_observes/1` → `maps:merge(ra_all(), local_all())`（本地胜）→ 逐条 `reload_one/6`（re-subscribe `persist=true` + attach + 从 `checkpointed_seq` 续号）。

## 边界与未实现项

- **principal 键关系：Phase 1 只持久化、不自动重 attach**。DTLS/OSCORE 的 transport 无法确定性重建（会话密钥、握手状态不在 registry 里），因此 `reload_observes` 的 fold 对 `{principal, _}` 键**跳过**（保留记录、不重建关系）。这是一个**诚实的文档化边界**，不是 bug：要恢复 principal 关系需要把 transport 状态也复制，那是另一个 ADR 的事。客户端重连（重新 `Observe=0`）即可恢复。
- **`pending` 不持久**（D5）：故障间隙在途通知丢失，at-most-once。
- **LB 假设**（D7）：明文端点键的跨节点稳定依赖源保持 + 重钉 LB。
- **不做**：exactly-once 通知、跨块/大表示通知分块（S11-E 非目标不变）、group Observe、Observe + OSCORE 叠加（OSCORE 非目标不变）。

## 落地证据

**提交**（`feat/coap-observe-recovery`，未合并 main）：

- Phase 1：`d7a0ff1`（纯核心 `coap_observe_registry`）→ `78481fa`（`coap_observe_store`）→ `6831290`（supervision + env）→ `d41278a`（boot 恢复重 attach）→ `9cf8cc3`（seq 摊销检查点）→ `2880586`/`9e10f3f`（Phase 1 门禁 + 变异证据）。
- Phase 2：`d521f66`（`coap_observe_ra` + `coap_observe_ra_machine` + 2 节点 `coap_observe_dist_SUITE`）→ `9e74de2`（listener seam + supervisor 门控集成）→ `916386d`（as-built + bug 记录）→ `a96f9ba`（跨节点故障转移用例）。
- Task 10：ADR-038（本文件）+ 文档同步 + 全量门禁。

**测试**：`coap_observe_registry_SUITE` 7、`coap_observe_store_SUITE` 6、`coap_observe_dist_SUITE` **4**（含 `cross_node_failover_continues_observe`），加 listener 的恢复/摊销用例；**全量 CoAP 门禁 111/111**（listener 25 / observe 10 / observe_store 6 / observe_registry 7 / observe_dist 4 / dtls 17 / oscore 19 / oscore_listener 14 / app 9）。

**跨节点故障转移用例**（`cross_node_failover_continues_observe`）：真实 `coap_listener` 在节点 A 观察并通知（`advances=1` → 每次通知检查点进 ra 镜像，`Seq1 > 0`）；停止 A 的 listener；B 起全新 listener（B 本地 store 为空 → **唯一来源是复制镜像**），publish 重钉到 B 后**继续**向同一客户端 socket 发通知，`Seq2 > Seq1`、同 token。这钉住的正是「镜像可见」用例证不到的一半：恢复出的关系**端到端可用**。

**变异证据**：facade 退化为 Phase-1 本地 stub → `cross_node_mirror_converges` 红（B 看不到 A 的写）；单节点重载禁用 → `observe_survives_listener_restart` 红。

**踩到并修掉的真 bug（`9e74de2`）**：`reload_observes` 最初写成 `case Merged of #{} -> St; _ -> fold`。Erlang 里**空 map 模式 `#{}` 匹配任意 map**（它只要求「是 map、无必需键」），所以对非空注册表该分支永远命中、fold 成死代码——单节点重启恢复被**静默禁用**，`observe_survives_listener_restart` 立刻变红（`timeout_waiting_for,con,{response,2,5}}`）。改成直接 `lists:foldl`（空 map fold 出 `{#{}, St}` → `St` 不变），语义正确且无该陷阱。**教训：判定 map 空勿用 `case M of #{} ->`，用 `map_size(M) =:= 0`。**

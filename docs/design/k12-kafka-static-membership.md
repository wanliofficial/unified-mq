# K-12 静态成员（KIP-394）设计（`docs/design/k12-kafka-static-membership.md`）

状态：2026-12-13 起草并落地。对应 [`docs/kafka-remediation-plan.md`](../kafka-remediation-plan.md) 的 **K-12**（批次 D 首个落地项），依据 KIP-394 静态成员与 `pegasus` §7.2 的成员模型。改动集中在 `apps/broker_proto_kafka/src/kafka_group.erl`（协调器状态机）与 `kafka_conn.erl`（一处 `kafka_sync_result` 应答分支），无协议版本变更、无存储改动。

## 1. 背景与要解决的问题

经典（非 flexible）消费组的 JoinGroup 以 **member.id** 为身份：每次 JoinGroup 都开一个新 generation、把其它成员标为「必须重加入」。对长连接服务（Kafka Connect、Flink）而言，一次滚动重启或瞬时断线就会触发一轮全组再平衡（stop-the-world）。KIP-394 引入 `group.instance.id`：**实例身份与 member.id 解耦**，实例短暂离线不应惊动全组。

`kafka_group` 此前只在成员元数据里透传 `instance_id`，**不参与身份/去重**（`kafka_group.erl:270` 的旧注释），重启后拿不到原分配。

## 2. 语义契约

`group.instance.id` 非空时，它是一个实例的稳定身份。本实现据此定义：

1. **静态重加入走快路径（不触发再平衡）**：一个实例已被某成员持有时，新的 JoinGroup 不是「新成员」，而是「该实例的重加入」。若组处于 `Stable`（无进行中的再平衡），协调器**就地在原 member.id 上刷新**（更新 `last_seen`/`protocols`/`session_timeout`），沿用当前 generation、分配与 leader，**不开再平衡**，直接回 JoinGroup 应答。
2. **重启接管（同实例换新 member.id）**：Java 客户端不持久化 coordinator 给的 member.id，重启后会以**空 member.id** 握手、拿到新 member.id、但仍带**同一 `group.instance.id`**。这被视为同一实例的接管：协调器把实例**就地迁移到新 member.id**，**存储分配与 leader 一并迁移**，generation 不变，然后正常回 JoinGroup。旧 member.id 随之失效（见 §4 fencing）。这是 KIP-394 的核心收益：连「换 id 的重启」都不惊动全组。
3. **实例冲突 → fencing**：若该实例当前**不属于**本次 join 的 member.id（即旧 id 与新 id 不同），旧成员被 fence：从成员表/分配表移除，leader 若指向旧 id 则改回 `undefined`（由 `leader/2` 重新推导），其 **parked JoinGroup 回 `FENCED_INSTANCE_ID(73)`**、parked SyncGroup 经连接进程异步回 73。新 id 正常加入。
4. **静态成员豁免 session 超时扫**：`sweep_group` 不再按 session 超时淘汰静态成员（`member_alive` 对 `instance_id =/= undefined` 恒真）。**这是文档化权衡**：一个死掉的静态成员会钉住它的分配，直到被「同实例的新 join」fence 或显式 LeaveGroup 移除——与真实 Kafka 一致（application 负责 fence/remove）。
5. **连接关闭 ≠ 离开**：`kafka_conn:terminate/2` 对每个组调用 `close_member/3`。`close_member` 走 **transient** 路径：**跳过静态成员**（保留其槽位与分配），因此瞬断后重连不触发再平衡；动态成员维持原「连接关闭即移除并再平衡」行为。
6. **显式 LeaveGroup 仍删除**：`leave/3` 走 **permanent** 路径，**无条件删除**成员（含静态）并对幸存者开再平衡——客户端主动放弃实例。

动态成员（`group.instance.id == null`）的既有行为完全不变。

## 3. 代码路径

改动全部在 `kafka_group.erl`：

- **`do_join/10`** 拆成调度器 + 原屏障逻辑。先看 `static_owner(InstanceId, Grp)`：
  - 实例无人持有 → `do_rebalance_join/10`（即原 `do_join` 体，行为不变：动态成员与「该实例的首次 join」都走它）。
  - 实例已被 `OwnerId` 持有 → `static_rejoin/10`。
- **`static_rejoin/10`**：若组 `rebalancing`（有进行中的再平衡）→ 先 `maybe_fence/3`（同 id 时为空操作；换 id 时先 fence 旧 id，避免实例被计入两次），再走 `do_rebalance_join/10` 参与这一轮再平衡。否则（`Stable`）→ `adopt_static/9` 就地接管 + `maybe_fence_waiters/3`（换 id 时取消旧 id 的 parked 请求）+ 回 `{ok, join_reply(...)}`。
- **`adopt_static/9`**：`members` 去掉 `OwnerId`、加 `MemberId => Member`；`assignments` 用 `maps:take(OwnerId, ...)` 把存储分配迁到 `MemberId`；`leader` 若等于 `OwnerId` 则改 `MemberId`。
- **`fence_member/3` / `fence_waiters/3`**：移除旧 id 的成员/分配、修 leader，`gen_server:reply` 其 parked JoinGroup 回 73，`Pid ! {kafka_sync_result, Group, Gen, OldId, {error, 73}}` 其 parked SyncGroup。
- **`remove_member/4`**：`Mode` 参数化 `permanent`（leave，删）与 `transient`（close，`transient + 静态` 时直接跳过）；删除体抽到 `do_remove_member/4`。
- **`member_alive/2`**：静态成员恒 `true`。
- 新增 `put_group/3` 复用 `State#{groups := ...#{Group => Grp}}`。

`kafka_conn.erl`：`handle_info({kafka_sync_result, ...})` 的成功/错误分支改为经 `sync_result_body/1` 编码——成功走 `bytes(Assignment)` 原样、错误走 `<<Code:16, 0:32>>`（空分配 + 错误码，与 `handle_sync_group/3` 的 `{error, _}` 分支同形）。JoinGroup 的 `{error, Code}` 分支本就透传任意错误码，FENCED_INSTANCE_ID 无需额外改动。

## 4. fencing 与 generation 的边界

- fencing 只针对「旧 member.id 仍持有着被新 join 抢占的实例」这一情形。同 id 重加入（同 id + 同实例）不是 fencing，是纯刷新（`maybe_fence`/`maybe_fence_waiters` 在同 id 时为空操作）。
- `FENCED_INSTANCE_ID = 73` 是 Kafka 规范码，本模块此前未用到；现新增 `-define(FENCED_INSTANCE_ID, 73)`。
- 快路径**不改 `generation`、不改分配字节**，只改成员的 `last_seen`/`protocols`/`session_timeout`。因此 `SyncGroup` 之后读到的分配与断开前完全一致。
- 若组正处于再平衡（`rebalancing = true`），静态成员也走常规屏障路径——此时 fencing 旧 id 保证实例只被计入一次；这是正确但非「零再平衡」的情形，如实记录。

## 5. 已知限制（协议对端可观察）

1. **静态成员不因 session 超时被移除**：死静态成员会钉住其分配，直到被同实例的新 join fence 或 LeaveGroup 移除（§2.4，与 Kafka 一致）。
2. **再平衡进行中的静态成员**：若组正开再平衡而某静态成员迟迟不重加入，rebalance timeout 到期后它仍会被当作缺席成员移除（`complete_rebalance` 只保留 `joined` 成员）。即「静态成员豁免 session 超时」只针对**session 超时扫**，不针对**再平衡超时**。
3. **快路径不重新投票 assignor**：同实例重加入沿用当前 `protocol`，不因成员 `protocols` 变化重选——重加入不是再平衡。
4. **单协调器**：实例归属只在**本节点**内成立；FindCoordinator 已把每个组指向本节点，与 K-11/K-10 一致。

## 6. 测试与门禁

- `kafka_group_SUITE` +6：静态重加入沿用 generation 与分配；重启（换 member.id、同实例）沿用 generation 并迁移分配、旧 id 失效；静态成员豁免 session 超时扫；parked SyncGroup 被 fence 回 73；`close_member` 保留静态成员而 `leave` 删除且不开再平衡；静态成员 leave 仍触发再平衡。
- `kafka_conn_SUITE` +2：wire 级——静态重加入沿用分配与 generation、重启接管；同实例抢占实例把旧成员 parked SyncGroup fence 回 73（经 `sync_result_body` 的 73 分支）。
- **先红后绿**：对全部 8 例，仅回退两源文件（保留测试）后逐例确认红（重加入 generation 变动 / 换 id 被再平衡而非接管 / session 扫掉静态成员 / parked SyncGroup 超时而非 73 / 关闭连接把静态成员删掉 / wire 层 generation 变动与 73 超时），恢复后全绿。
- **门禁**：`rebar3 ct` **2970 passed / 0 skipped / 0 failed**（2962 基线 +8）；`dialyzer` 仅既有 `pulsar_conn.erl:255`；`xref` 540（未变）；`rebar3 as prod release` 装配成功；`rebar.lock` 提交前已还原。

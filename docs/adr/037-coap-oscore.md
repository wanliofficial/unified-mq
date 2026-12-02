# ADR-037：CoAP OSCORE——端到端保护、单一重放窗口进程、响应复用请求 nonce

- **状态**：已采纳（S11-E 设计评审签认，2026-12-01；实现证据在「落地证据」节随交付追加）
- **日期**：2026-12-01
- **关联**：ADR-001（协议 Adapter 与消息内核分离）、ADR-007（可靠性三档）、ADR-016（可观测最小集、无外部依赖）、ADR-031（CoAP 前端边界：自写编解码 / Observe 归订阅层 / DTLS 接 `broker_security`）、ADR-032~035（集群边界，本 ADR 不触碰）
- **关联文档**：设计 [`docs/superpowers/specs/2026-12-01-coap-oscore-design.md`](../superpowers/specs/2026-12-01-coap-oscore-design.md)、计划 [`docs/superpowers/plans/2026-12-01-coap-oscore.md`](../superpowers/plans/2026-12-01-coap-oscore.md)、[`docs/security.md`](../security.md) §12.6、[`docs/protocol-compatibility.md`](../protocol-compatibility.md) §4.24
- **事实来源**：RFC 8613（OSCORE）、RFC 8152（COSE）、RFC 5869（HKDF）、RFC 7252 §5.4.1/§4.8.2、RFC 7641、RFC 7959；OTP 29.1.2 实测（`crypto_one_time_aead/7` 支持 `aes_128_ccm`；`crypto` **无** HKDF；仓库无 COSE/CBOR 库）；libcoap v4.3.5（`-DENABLE_OSCORE=ON`）

## 背景（Context）

S11-A/B/C/D 把 CoAP 前端从「自写编解码 + 资源映射」做到「DTLS-PSK」再到「coaps 证书 / mTLS」。
每一阶段的收口都如实留了一条同样的缺口：**明文 UDP 上没有任何凭据通道**
（`principal = undefined`、ACL 无法拒绝），而 DTLS 只提供**逐跳**保护——加密止于 broker。
端到端场景（客户端 → 代理 → broker）与「不愿运维证书、但也不接受明文」的部署都覆盖不到；
`require_auth` 也因此只能列 `coaps`，列 `coap` 会在启动时被拒。

OSCORE（RFC 8613）补的正是这一格：消息自带的端到端加密 + 完整性 + 重放保护，密钥来自
`broker_security` 的 `users` 表，因此身份 / 租户 / ACL 与 PSK、证书两条路径**同一套语义**。
它与 DTLS **正交**：可单独跑在明文 UDP 上，也可与 PSK/证书叠加。

## 决策

### D1. 纯模块实现，不引入 COSE 库；wire 知识留在 `coap_codec`

新增 5 个模块（全部在 `broker_proto_coap` 内，不新增 app / 端口 / 依赖）：

| 模块 | 职责 |
|---|---|
| `coap_oscore_cbor` | **只编码** OSCORE 需要的 CBOR 子集（`bstr/tstr/uint/int/nil/array`） |
| `coap_oscore_context` | 配置校验、HKDF-SHA-256、Sender/Recipient Key、Common IV、nonce、上下文指纹 |
| `coap_oscore` | OSCORE option 值、plaintext/AAD 组装、AEAD seal/open |
| `coap_oscore_replay` | 重放窗口纯代数（无 IO、无进程） |
| `coap_oscore_store` | 唯一 `gen_server`：上下文 + 窗口 + 串行裁决 + 落盘刷写 |

`coap_codec` 只加两件事：option 9 的名字映射，以及 `encode_inner/3` / `decode_inner/1`
（Code + Inner options + `0xFF` payload 的裸 CoAP 片段，选项 delta 从 0 起算）。

**为什么不用现成 COSE 库**：OSCORE 只用未加 tag 的 `COSE_Encrypt0`，且**头部压缩**后线上
根本不出现 COSE 结构（只有 OSCORE option + 密文）。引入完整 COSE 序列化器是为一个永不产生的
字节格式付维护费。反过来也**不需要解析** CBOR：需要解析的 `kid` / partial IV / kid context
是 OSCORE option 的位域。CBOR 方向只有编码，且只有两个固定形状（`info` 与 `external_aad`），
两者都有 RFC 字节向量兜底（RFC 8613 附录 C.1/C.4）。

### D2. 上下文来自 `users` 记录的 `oscore` 子 map；`master_secret` 显式、不从口令派生

```erlang
{<<"dev-01">>, #{tenant_id => <<"t1">>,
                 oscore => #{master_secret => "0102030405060708090a0b0c0d0e0f10",
                             master_salt   => "9e7ca92223786340",
                             id_context    => "37cbf3210017a2d3",
                             local_id      => "01",
                             peer_id       => "",
                             replay_window => 32}}}
```

- **必须显式给 `master_secret`**（16 字节 hex）。RFC 8613 §12.3 要求 Master Secret 有好的
  随机性；从口令派生会把 OSCORE 强度拉到口令强度，并与 S11-C 的 PSK 派生共享同一输入（同一口令
  产出两把不同用途的密钥，运维无法解释哪把是「真的」）。缺省 / 非法 → **启动失败**
  （`{stop, {oscore_config, Reason}}`），错误信息直接给 `openssl rand -hex 16`。
- 全部二进制参数用 hex 字符串；启动时校验长度与格式。`local_id`/`peer_id` ≤ 7 字节
  （nonce 里 ID 补零到 7 字节），`id_context` ≤ 255，`replay_window` ∈ 1..63。
- 同一 `users` 表内 `peer_id` 重复是配置错误（RFC 8613 §3.3：ID 要唯一标识上下文）。

### D3. 响应复用请求 nonce；broker 不持有发送序列号

响应不带 Partial IV、不带 kid，OSCORE option 值为空；AEAD nonce 直接用请求的
`(ID_PIV, PIV)`（RFC 8613 §5.2 末段允许，附录 C.7 就是这种形态）。

结构性收益：broker **从不生成发送序列号**，因此不需要持久化发送序列号，也就不存在
「重启后序列号回退 → nonce 复用」这类最经典的 OSCORE 事故。唯一持久状态是**接收**重放窗口。

代价：服务器侧 nonce 唯一性完全等价于「同一 `(kid, PIV)` 至多被接受一次」，这条保证由重放
窗口承担——所以 D5 的窗口必须持久化，D6 的刷盘策略是安全参数（见「后果」）。

### D4. 每个 listener 的姿态 `disabled | optional | required`（默认 disabled）

| 姿态 | OSCORE 请求 | 明文请求 |
|---|---|---|
| `disabled` | 4.02 Bad Option | 现状不变（`principal = undefined`） |
| `optional` | 走 OSCORE，身份来自上下文 | 现状不变 |
| `required` | 走 OSCORE | 4.01 Unauthorized，无 payload，Outer Max-Age: 0 |

`disabled` 对 option 9 答 4.02 而不是继续当明文：option 9 是 critical（奇数），按
RFC 7252 §5.4.1 只有「不认识该选项就拒绝」这一种正确回答；今天这类请求会得到 4.04（因为
`uri_path` 在密文里），是「能读、但不是它要的」应答。

`required` 对 `/.well-known/core` **不设例外**：一个端口一种安全等级，否则「这条请求有没有
被保护」要看 payload 才能回答。

### D5. 单一 `coap_oscore_store` 进程持有上下文与窗口

两个 listener 可能服务同一上下文；窗口各存一份就是**两份真相**，而 RFC 8613 §7.2 要求
「读并递增」原子。所以：store 只在至少一个 listener 启用 OSCORE 时启动，持有全部上下文与
窗口，listener 每个受保护请求做**一次**同步调用
`accept(Kid, KidContext, Piv) -> ok | {error, replay | unknown_context | unavailable}`，
返回 `ok` 时窗口已前进（并按规定刷盘）。不做 ETS 缓存、不做第二个计数器表。

### D6. 管线顺序：限流 → 解码 → CON 去重 → OSCORE 解保护/重放 → 资源层 → 保护响应

- **先验签，再动窗口**（2026-12-02 修订，原稿把 `accept` 放在解密之前）：PIV 在外层 option
  里、`kid` 常为空，先 `accept` 会让任何人用一条伪造 tag 的高 PIV 报文把高水位推到接近 2^40，
  真实客户端此后全部 4.01，且 durable 模式下重启也恢复不了——一条报文的持久拒绝服务。
  现在先 `unprotect`（AAD 已绑定 `request_piv`/`request_kid`），只有已认证的 PIV 才交给
  `coap_oscore_store:accept/4` 做原子裁决与推进；并发同 PIV 由该调用串行化，nonce 唯一性不变。
  回归用例 `forged_piv_does_not_advance_the_window`。
- **去重先于重放**：RFC 7252 §4.8.2 的重传是同一 CON 的重发，客户端期待逐字节相同的应答；
  若重放窗口先裁决，合法重传会被 4.01 打回。去重缓存里存的本来就是**已保护的**字节。
- **保护只在单点发生**：`respond/5` 拆成 `oscore_open` + `respond_plain`（返回 map）+
  `oscore_close`；`coap_codec:encode/1` 只在 `handle_message` 调用一次。今天 `respond/5` 有
  5 个出口各自编码，分散加密必然漏一个。

### D7. 身份 / 租户 / ACL / 吊销与 DTLS 同语义

解保护成功即得到 `users` 键：`principal` 来自请求携带的上下文（`{IP,Port}` 端点表退为回退
路径），`tenant` 走 `broker_security:tenant_id/1`；`broker_security:revoked/1` 在解保护后
**立刻**检查，被吊销的 principal 得 4.01（不泄露「账号存在但被吊销」），并写
`auth.failure` 审计。

## 后果（Consequences）

1. **nonce 唯一性依赖重放窗口**。崩溃最多丢 `oscore_flush_advances - 1` 次窗口前进：
   最多这么多个「已接受 PIV」在重启后可被再次接受。要形成实际风险，攻击者还需
   **录到过**该 PIV 的原始响应且资源内容已变化，才能得到两个同 nonce 密文。默认 64；
   高保证部署设 `oscore_flush_advances => 1`（每请求 fsync），代价进容量报告。
2. **`oscore_replay_mode => memory`** 重启后窗口为空，**任一**旧 PIV 都可被重放。默认不选；
   只在无 on-path 攻击者、短生命周期的部署使用，`docs/security.md` 单列。
3. **没有密钥热轮换**：改 `users` 后重启生效。窗口文件名带上下文指纹（SHA-256 前 8 字节），
   轮换后客户端序列号从头开始也不会被旧高水位全判成重放。
4. **窗口文件损坏 = fail-closed**：原子 rename 使半写文件在结构上不可能，所以损坏只有磁盘
   故障或篡改两种解释；该上下文全部 4.01，**不自动重建**（重建等于静默丢弃重放保护）。
5. **`require_auth` 语义扩展**：列 `<<"coap">>` 只在「每个 UDP listener 都是
   `oscore => required`」时被接受，否则 `{require_auth_needs_oscore, coap}`；
   `<<"coaps">>` 的既有规则不变。两条可同时列（DTLS + OSCORE 双层）。
6. **默认零变化**：`oscore` 缺省 `disabled`，store 不启动、不建目录、不开进程；
   现有 141 例 CoAP 测试零回归。

## 非目标（行为，不只是文字）

| 非目标 | v1 行为 |
|---|---|
| OSCORE + Observe（RFC 8613 §4.1.3.5） | Inner Observe 忽略：不注册、响应无 Observe。Observe 是 elective，按 RFC 7252 §5.4.1 必须忽略。**`required` 部署因此没有通知能力**，已知并被接受 |
| Inner Block-wise | Inner `block1`/`block2` → 4.02（critical）；`size1`/`size2`（elective）忽略。**大于单数据报的表示无法分块读取** |
| Outer Block-wise（代理分片） | 4.02 |
| 组 OSCORE | 不做，不预留配置位 |
| 附录 B.1.2 Echo 恢复 | 不做；「上下文丢失」的运维手段只有持久窗口与轮换主密钥 |
| COSE 其他算法 | 只支持 alg 10 / HKDF -10；配置别的值 → 启动失败 |
| OSCORE over TCP / WebSocket | 不做（RFC 8323 整体未做） |
| 服务器发送 PIV / 通知 | 不做（D3） |

## 备选方案与否决理由

- **把 OSCORE 交给 DTLS 层做**：DTLS 是逐跳的，端到端场景无解；且会让「加密」出现第二套
  边界语义。否决。
- **用口令派生 `master_secret`**：省事但把强度绑定到口令熵，且与 PSK 派生共享输入。否决（D2）。
- **服务端生成自己的发送序列号（响应带 PIV）**：需要持久化发送序列号并在每次响应前落盘，
  引入的正是本 ADR 想避免的「重启序列号回退 → nonce 复用」类事故；还让响应多 1~6 字节。
  否决（D3）。
- **每个 listener 各持窗口 / 用 ETS 缓存窗口**：两份真相，且不满足「读并递增」原子。否决（D5）。
- **`disabled` 下把 OSCORE 请求当明文处理**：客户端拿到无法解密的应答，是最坏的一种「成功」。
  否决（D4）。

## 落地证据

> 交付日期：2026-12-02。以下均为实测证据，命令与路径可复跑。

### 1. RFC 8613 附录 B/C 字节向量（`coap_oscore_SUITE`）

`context_matches_rfc8613_c1`、`context_matches_rfc8613_c2_without_salt`、
`context_matches_rfc8613_c3_with_id_context` 逐字节核对 C.1–C.3；
`protect_matches_rfc8613_c4`、`..._c5_with_one_byte_id`、`..._c6_with_kid_context`、
`..._c7_response` 核对保护输出；`unprotect_reads_rfc8613_c4` 核对解密。
套件另有 `rejects_a_tampered_tag`、`response_with_server_piv_is_out_of_scope`
（断言保护响应比 C.8 带 PIV 的形态短 2 字节），CBOR 边界（空 bstr / nil / 长度≥24 /
L=13、16）与配置校验（非法 hex / 长度错 / 重复 RID / `replay_window` 越界 → 启动失败）。
`coap_oscore_SUITE` 共 **19** 例，全绿。

### 2. CT 例数

- CoAP OSCORE 相关四套件：OSCORE 19 + 重放窗口 21 + 管线/身份 14 + `coap_app` 9
  = **63/63** 全绿（本轮 `rebar3 ct` 已复跑确认）。
- 全量 `rebar3 ct`：**2370/2370**（本轮全量复跑确认；已知 flake
  `broker_cluster_conn_fsm_takeover_dist_SUITE:live_connection_zero_reconnect_on_owner_crash`
  未失败）。

### 3. 第三方客户端互操作（`test/protocol-compatibility/s11e/libcoap/`）

libcoop 的 `coap-client` **v4.3.5**（`-DENABLE_OSCORE=ON`），驱动一个
`oscore => required` 的 UDP 监听器，共享 RFC 8613 C.2 向量。**8/8 通过**：
`oscore-well-known` / `-put-get` / `-post` / `-delete` / `-wrong-key` / `-plaintext` /
`-replay` / `-block2`。报告落 `run/report.json`（`run/` 为 gitignored 产物，由该
harness 重跑生成）。CON 去重与 Observe 两项 libcoap 无法确定性驱动，已由
`coap_oscore_listener_SUITE` 覆盖（README「What this client cannot cover」如实说明）。

### 4. 四条源码级变异（各只打红目标用例，均已还原）

| # | 变异 | 打红的用例 |
|---|---|---|
| 1 | `coap_oscore_context:nonce/3` 去掉 `S` 字节 | `coap_oscore_SUITE` 里全部依赖 nonce 的向量（C.1–C.7 + tampered-tag + C.8-shape）；CBOR/HKDF/配置用例仍绿 |
| 2 | CON 去重短路由被跳过（重放裁决挪到去重之前） | `coap_oscore_listener_SUITE:duplicate_con_gets_identical_protected_reply`（唯一红） |
| 3 | `request_identity/3` 忽略 OSCORE 证明、回退 `endpoint_identity/2` | `coap_oscore_listener_SUITE:identity_and_acl_apply`（唯一红，`revoked` 仍绿） |
| 4 | `load_windows` 重启时忽略已落盘窗口（从空窗口重装） | `coap_oscore_replay_SUITE:a_flushed_piv_is_not_accepted_again_after_restart`（§9.2-10 目标）+ `contexts_are_isolated_by_kid`（同样依赖重启装载） |

> 变异 4 的 spec 简写是「刷盘阈值改成永不刷」，但该字面变异打红的是
> §9.2-9（`a_flush_resets_the_amortisation_counter`），不打红 §9.2-10。故改用
> 「重启装载忽略已落盘窗口」，它直接打红 §9.2-10 的重启装载用例；如实记录。

### 5. 门禁

- **dialyzer**：**0 新增**，仅剩 pre-existing 的 `apps/broker_proto_pulsar/src/pulsar_conn.erl:238`。
  清理了 S11-E 引入的 8 处新告警（`coap_codec` 的 `oscore` map key + `coap_oscore_store`
  的类型/`b64url` OTP-29 拼写），见 commit `07f17e1`。
- **xref**：**413** unused-export，与 clean HEAD 完全不变，无新增类别。
- **release**：`rebar3 release` 装配成功（`unified_mq-0.1.0`）。

### 6. 容量报告

`docs/benchmarks/2026-12-02-s11e-oscore-capacity.md`（原始 JSON：
`test/protocol-compatibility/s11e/bench/results/oscore_capacity.json` +
`oscore_flush_capacity.json`，归档第 3 次运行，`generated_at = 2026-12-02T07:53:44Z`）。
本机 Ryzen 7 4800U / 16 线程 / 16 GiB / Linux 6.18.48，OTP 29，3 次矩阵中位数，
4 类传输 × 3 并发档 + 1 个 `flush_advances => 1` 高耐久档，错误数全为 0。

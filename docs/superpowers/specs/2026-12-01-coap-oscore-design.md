# CoAP OSCORE（RFC 8613）— 设计（S11-E，2026-12-01）

> 状态：**已交付**（2026-12-02；spec 评审通过 2026-12-01，计划见 `docs/superpowers/plans/2026-12-01-coap-oscore.md`，交付签认见 `docs/roadmap.md` §13.3，落地证据见 `docs/adr/037-coap-oscore.md`「落地证据」）。
> 评审结论：§12 的四项开放选择按推荐方案定稿 —— ①重放窗口 `durable` + `flush_advances = 64`
> （`1` 作为高保证部署选项写进运维文档与容量报告）；②`master_secret` **只允许显式配置**，
> 缺省即启动失败；③`required` 对 `/.well-known/core` **不设例外**，一律 4.01；
> ④OSCORE-Observe 在 v1 **不叠加**，Inner Observe 按 elective 规则忽略并作为显式非目标留痕。
> 触发：`docs/todo.md` P3 与 `docs/adr/031-coap-frontend-boundary.md` §183 把 OSCORE 冻结为
> 「下一个独立 spec」；S11-D 交付后它是 CoAP 前端最后一块已声明的安全缺口。
> 前置：S11-A（编解码 / 资源映射）、S11-B（Observe）、S11-C（DTLS-PSK + 身份/ACL）、
> S11-D（coaps 证书 / mTLS）全部已交付。
> 本 spec 只做**端到端（应用层）保护**，与 DTLS **正交**：可单独跑在明文 UDP 上，
> 也可与 DTLS/证书叠加。

## 1. 问题与硬约束

现状（S11-D 之后）：

- 明文 UDP listener 没有任何凭据通道：`principal = undefined`，ACL 无法拒绝（S11-A/C 已如实记录）；
- DTLS listener 提供**逐跳**保护：加密止于 broker，且要求客户端与 broker 之间先握手。
  端到端场景（客户端 → 代理 → broker）、以及「证书运维成本太高、但又不接受明文」的部署，
  两者都覆盖不到；
- `require_auth` 目前只能列 `coaps`：列 `coap` 会因「UDP 数据报没有凭据字段」在启动时被拒
  （`broker_proto_coap_app:guard/0`）。

OSCORE 补的正是这一格：**消息自带的端到端加密 + 完整性 + 重放保护**，密钥来自
`broker_security` 的 `users` 表，因此身份、租户、ACL 与 PSK/证书两条路径**同一套语义**。

**硬约束（决定全部形态）**：

1. **身份必须落回同一张 `users` 表**。OSCORE 的安全上下文按「用户名」配置，解保护成功后
   `principal` = 该用户名，`tenant` 走 `broker_security:tenant_id/1`。不新增第二套身份/租户。
2. **零新增凭据存储**（ADR-031 §53）。密钥材料写在现有 `users` 记录里，与 `password`/`token`
   并列，不引入 KMS、不建 key 表、不引入新 app。
3. **不写第二套消息内核**（ADR-001）。解保护后的请求进入**现有** `run_resource/4` 路径：
   同一份资源层、同一份 ACL、同一份 Observe/Block1/Block2 代码。
4. **不得静默降级**。一个 listener 声明 `oscore => required` 后，任何明文请求都必须被拒，
   包括 `/.well-known/core`；混配（同一端口既收明文又收 OSCORE）不存在。
5. **nonce 绝不重复**是 AEAD 的生死线（RFC 8613 §7.2）。本设计的「服务器不持有发送序列号」
   只有配合**重放窗口的持久化**才成立，§8.3 给出完整论证与残余窗口。
6. **诚实标注非目标**。Observe / Block-wise / 组 OSCORE / Echo 恢复 / TCP 一律不做，
   且必须在**协议行为**上 fail-loud（§7），不能只是文档里写一句。

## 2. 决策

### D1 — 纯模块实现 OSCORE，编解码仍归 `coap_codec`

新 app 内新增 5 个模块，全部在 `apps/broker_proto_coap/src/`：

| 模块 | 职责 | 大致规模 |
|---|---|---|
| `coap_oscore_cbor.erl` | 只**编码**（不解析）OSCORE 需要的 CBOR 子集：`bstr / tstr / uint / int / nil / array` | ~50 行 |
| `coap_oscore_context.erl` | 配置校验、HKDF-SHA-256、Sender/Recipient Key 与 Common IV 派生、nonce 构造、上下文指纹 | ~150 行 |
| `coap_oscore.erl` | OSCORE option 值编解码、plaintext/AAD 组装、AEAD seal/open、`seal/2`（请求方向）与 `seal_response/4`（响应方向）、`unprotect/3` | ~240 行 |
| `coap_oscore_replay.erl` | 重放窗口的**纯**代数（无 IO、无进程） | ~60 行 |
| `coap_oscore_store.erl` | 唯一的 `gen_server`：持有全部上下文与窗口、串行化裁决、落盘刷写 | ~180 行 |

`coap_codec` 只增加两件事：OSCORE option 号（9）的名字映射，以及
`encode_inner/3` / `decode_inner/1`（Code + Inner options + `0xFF` payload 的**裸** CoAP 片段，
选项 delta 从 0 起算）。wire 知识留在 codec，OSCORE 语义留在 `coap_oscore`。

**为什么不用现成 COSE 库**：OSCORE 只用未加 tag 的 `COSE_Encrypt0`，且**头部压缩**后根本
不会在线上出现 COSE 结构（只出现一个 OSCORE option + 密文）。引入完整 COSE 序列化器是为
一个永不产生的字节格式付维护费；反过来我们也**不需要解析** CBOR —— 需要解析的那部分
（`kid`/`partial IV`/`kid context`）是 OSCORE option 的位域，不是 CBOR。所以 CBOR 方向只有
编码，且只编码两个固定形状（`info` 数组与 `external_aad`），两者都有 RFC 字节向量兜底（§3.4）。

### D2 — 上下文来自 `users` 记录的 `oscore` 子 map，**显式**主密钥

```erlang
{users, [
  {<<"dev-01">>, #{password  => <<"...">>,          %% 与 PSK 共用，可不填
                   tenant_id => <<"t1">>,
                   oscore    => #{master_secret => "0102030405060708090a0b0c0d0e0f10",
                                  master_salt   => "9e7ca92223786340",
                                  id_context    => "37cbf3210017a2d3",
                                  local_id      => "01",
                                  peer_id       => "",
                                  replay_window => 32}}}}
]}
```

- `master_secret` **必须显式给出**（16 字节的 hex 字符串），不从 `password` 派生。
  依据 RFC 8613 §12.3：Master Secret 的核心要求是「有好的随机性」，而口令的熵不在我们控制内；
  从口令派生会把 OSCORE 的强度拉到口令强度，且与 S11-C 的 PSK 派生混淆（同一口令产出两把
  不同用途的密钥，运维无法解释哪一把是「真的」）。生成方式：`openssl rand -hex 16`。
- 全部二进制参数用 **hex 字符串**表达（`""` 表示空），启动时校验：偶数长度、合法 hex、
  `master_secret` 恰 16 字节、`local_id`/`peer_id` ≤ 7 字节且非空冲突、`id_context` ≤ 255 字节、
  `replay_window` ∈ 1..63。任一不合法 → **启动失败**（`{stop, {oscore_config, Reason}}`），
  不做「猜一个默认值」。
- 键名与 RFC 一致：`local_id` = 本端 SID（broker），`peer_id` = 对端 SID（客户端）。
  客户端配置里两者正好互换 —— 文档必须写清，这是唯一容易配反的地方。
- `master_salt` 允许为空（RFC C.2 覆盖该分支）；`id_context` 允许为空（C.1/C.4 分支）。
- 同一 `users` 表内 `peer_id` 重复是配置错误：不同上下文用同一 RID 会让 `kid` 解析歧义
  （RFC 8613 §3.3 要求 ID 在同一 key 下唯一地标识上下文）。

### D3 — 响应复用请求 nonce，服务器**不拥有**发送序列号

响应不带 `partial IV`、不带 `kid`，OSCORE option 值为空；AEAD nonce 直接复用请求的
`(ID_PIV, PIV)`（RFC 8613 §5.2 最后一段明确允许，附录 C.7 就是这种形态）。

推论（本 spec 最重要的结构性收益）：

- broker **从不生成**发送序列号 ⇒ 不需要持久化「服务器发送序列号」，也就不存在
  「重启后序列号回退 → nonce 复用」这一类最经典的 OSCORE 事故；
- broker 唯一的持久状态是**接收**重放窗口（§8）。

代价与约束见 §8.3：nonce 在服务器侧的唯一性完全由「同一 `(kid, PIV)` 只被接受一次」保证，
这条保证正是重放窗口的职责，也是 D4 默认 `durable` 的原因。

### D4 — 每个 listener 的 OSCORE 姿态：`disabled | optional | required`

```erlang
{listeners, [#{port => 5683, transport => udp, oscore => required}]}
```

| 姿态 | 收到 OSCORE 请求 | 收到明文请求 |
|---|---|---|
| `disabled`（默认） | **4.02 Bad Option**（不静默当作明文处理，见下） | 现状不变（`principal = undefined`） |
| `optional` | 走 OSCORE 路径，身份来自上下文 | 现状不变（`principal = undefined`） |
| `required` | 走 OSCORE 路径 | **4.01 Unauthorized**，无 payload，Outer Max-Age: 0 |

`disabled` 下把「带 OSCORE option 的请求」判 4.02 而不是继续当明文：今天这类请求会走到
资源层并得到 4.04（因为 `uri_path` 在密文里），客户端拿到的是一个**能读、但不是它要的**应答。
4.02 是 RFC 7252 §5.4.1 对「不认识的 critical option」唯一正确的回答（option 9 是 critical），
语义更诚实。这也是一处**有意的行为变更**，在 §9 能力矩阵里逐行留痕。

`required` 不给 `/.well-known/core` 开例外：发现面同样是攻击面，且「一个端口两种安全等级」
会让「这条请求到底有没有被保护」变成需要看 payload 才能回答的问题。

### D5 — 单一 `coap_oscore_store` 进程持有上下文与重放窗口

两个 listener（例如 udp + dtls 同进程）可能服务同一个上下文；窗口若各存一份就是**两份真相**，
且 RFC 8613 §7.2 要求「读并递增」原子。因此：

- `broker_proto_coap_sup` 在**至少一个 listener 启用 OSCORE** 时才起 `coap_oscore_store`；
- 它从 `broker_security` 的 `users` 一次性构建上下文表，持有所有窗口，负责落盘；
- listener 每个受保护请求做**一次**同步调用
  `coap_oscore_store:accept(Kid, KidContext, Piv) -> ok | {error, replay | unknown_context | unavailable}`，
  返回 `ok` 时窗口已前进（并按规定刷盘）；
- 进程崩了由 supervisor 重启，并从磁盘装载窗口（`durable` 模式）；装载失败按 §8.4 fail-closed。

不做 ETS 缓存、不做第二个计数器表：`accept/4` 的串行化本身就是 OSCORE 需要的原子性。

### D6 — 管线顺序：限流 → 解码 → **CON 去重** → OSCORE 解保护/重放 → 资源层 → 保护响应

```
on_packet → on_datagram（令牌桶）→ dispatch（codec:decode 外层）
          → handle_message（CON: {IP,Port,MID} 去重，命中则重放缓存字节）
          → respond
              → oscore_open   （定位上下文 / 解密 / 重放裁决）
              → block1_stream → reply_observe → run_resource   （未改动的既有路径）
              → oscore_close  （保护响应，外层 Code 2.04）
          → send_to
```

两个必须钉住的点：

1. **去重先于重放**。RFC 7252 §4.8.2 的重传是**同一个 CON 的重发**，客户端期待拿到逐字节相同
   的应答；若重放窗口先裁决，合法重传会被 4.01 打回，表现为「偶发首次请求失败」。去重缓存里
   存的本来就是**已保护的**字节（`respond/5` 的返回值），所以重发路径不需要任何 OSCORE 逻辑。
2. **保护只在单点发生**。`respond/5` 拆成 `oscore_open/5` + `respond_plain/5`（返回**未编码的
   应答 map**）+ `oscore_close/3`；`coap_codec:encode/1` 只在 `handle_message` 里调用一次。
   今天 `respond/5` 有 5 个出口各自 `coap_codec:encode`（Block1 continue/refusal、Observe 拒绝、
   Block2、普通应答），分散加密必然会漏一个。

### D7 — 身份/租户/吊销：与 DTLS 完全同语义

解保护成功即得到一个 `users` 键，于是：

- `run_resource/4` 的 `Ctx` 里 `principal` 来自**请求携带的上下文**，而不是 `{IP,Port}` 的
  端点表（`endpoint_identity/2` 保持为回退路径，明文/DTLS 行为不变）；
- `broker_security:revoked/1` 在解保护后立刻检查，被吊销的 principal 得 4.01（与其他协议一致，
  不泄露「账号存在但被吊销」）；
- ACL、租户隔离、`tenant_id/1`、审计（`auth.success`/`auth.failure`）全部复用现有代码。

## 3. 线格式与密码学

### 3.1 OSCORE option（number 9，critical，值非空）

```
    0 1 2 3 4 5 6 7
   +-+-+-+-+-+-+-+-+--------------------------------------
   |0 0 0|h|k|  n  |       Partial IV (n 字节) ...
```

- `n`（低 3 位）= PIV 长度，`0` 表示无 PIV，`6/7` 保留；
- `k`（bit 3）= 带 `kid`；`h`（bit 4）= 带 `kid context`（此时随后的 1 字节 `s` 是它的长度）；
- 服务端**请求**里：`h = (id_context =/= <<>>)`，`k = 1`，PIV = 客户端发送序列号的大端最短编码
  （值 0 编码为 `0x00`）；
- 服务端**响应**里：值恒为空 `<<>>`（D3）。

### 3.2 Inner（plaintext）与 Outer

```
plaintext = Code:8 || <Class E options，delta 从 0 起算> || [0xFF || Payload]
```

- Inner（加密）：Code、`uri_path`、`uri_query`、`content_format`、`accept`、`etag`、`if_match`、
  `if_none_match`、`location_*`、`observe`、`block1`、`block2`、`size1`、`size2`、Payload；
- Outer（明文）：Type、MID、Token、`uri_host`、`uri_port`、OSCORE；
- 请求的 Outer Code **恒为 0.02 (POST)**，响应的 Outer Code **恒为 2.04 (Changed)**
  （RFC 8613 §4.2）；接收方**丢弃** Outer Code，改用 plaintext 里的 Code。

> 附录 C.7 的向量容易读错：**未保护**响应是 `64 45 ...`（2.05，这是 *Inner* Code），
> **保护后**的响应是 `64 44 ...`（2.04，这是 *Outer* Code），两者与 §4.2 完全一致。
> 因此 C.7 可以整报文逐字节比对：外层 2.04、Inner 2.05、OSCORE option 空、密文
> `dbaad1e9…` 全部对得上。

### 3.3 AEAD nonce（RFC 5.2，13 字节）

```
nonce = CommonIV XOR ( S:8 || pad(ID_PIV, 7) || pad(PIV, 5) )
```

`S` = ID_PIV 的字节数，`ID_PIV` = 产生该 PIV 的一端的 Sender ID，PIV 左补零到 5 字节。
响应无 PIV 时，直接用请求的 `(ID_PIV, PIV)`（同一个 nonce）。
（1 + 7 + 5 = 13。用 C.1 校验：ID=`0x01`、PIV=0 时 `CommonIV[7] ^= 1` 得到
`4722d4dd6d9441**69**eefb54987c`；C.4 的 PIV=`0x14` 得到 `4622d4dd6d944168eefb5498**68**`。
这两个字节位置是 §9.1-2 的要点，写错 `pad(ID,7)` 为 `pad(ID,6)` 会被向量直接打红。）

### 3.4 CBOR 与 AAD 的字节级目标

`info`（HKDF 的 info，数组 5 项）：

```erlang
info = [ id :: bstr, id_context :: bstr | null, alg_aead :: 10,
         type :: "Key" | "IV", L :: 16 | 13 ]
```

`external_aad`：

```erlang
aad_array  = [ 1, [10], request_kid :: bstr, request_piv :: bstr, options :: bstr ]
external_aad = bstr .cbor aad_array          %% 注意：COSE 结构在 5.4 里是
%% ["Encrypt0", <<>>, external_aad] 的三元组；wire 上的全零 options 用空 bstr
```

CT 目标字节（来自附录 C.1/C.4，必须逐字节对上）：

| 用途 | 字节 |
|---|---|
| `info` Sender Key（client, ID=`""`） | `8540f60a634b657910` |
| `info` Recipient Key（client, ID=`0x01`） | `854101f60a634b657910` |
| `info` Common IV（ID=`""`，L=13） | `8540f60a6249560d` |
| `info` Sender Key（带 id_context `37cbf3210017a2d3`） | `85404837cbf3210017a2d30a634b657910` |
| `aad_array`（C.4） | `8501810a40411440` |
| `AAD`（外层 `["Encrypt0", <<>>, aad_array]`） | `8368456e63727970743040488501810a40411440` |

（`0x85` = array(5)、`0xf6` = null、`0x63 "Key"`、`0x62 "IV"`；`0x83` = array(3)、
`0x68 "Encrypt0"`、`0x40` = 空 bstr、`0x48` = 随后的 8 字节 aad_array。这 7 行就是
`coap_oscore_cbor` + `coap_oscore` 的验收线。）

### 3.5 AEAD

`AES-CCM-16-64-128`（COSE alg 10）：`crypto:crypto_one_time_aead(aes_128_ccm, Key, Nonce,
Plaintext, AAD, 8, true) -> {Ciphertext, Tag}`，线上 = `Ciphertext || Tag`。
HKDF-SHA-256（COSE -10）：OTP 29 的 `crypto` **没有** HKDF，用 `crypto:mac(hmac, sha256, ...)`
实现 Extract/Expand（L = 16 或 13，均 ≤ 32），并用 RFC 5869 附录 A.1–A.3 的向量钉住。

## 4. 数据流（一次受保护 GET）

1. UDP/DTLS 收到 35 字节 OSCORE 消息（附录 C.4 的形态）；
2. `coap_codec:decode/1` 得到外层 `#{type:=con, code:={method,post}, id, token, options, payload}`；
3. CON → 去重表按 `{IP,Port,MID}` 查，未命中继续（命中则回放缓存字节，**不进 OSCORE**）；
4. `oscore_open/5`：
   1. 取 option 9 值 → `parse_option/1` 得 `kid`、`kid_context`、`piv`；
   2. 定位上下文（`context/3`，只读），用 Rec(=peer) Key 与请求 nonce **解密**，
      AAD 里带 `request_kid`/`request_piv`；
   3. `coap_oscore_store:accept/4`（原子：重放裁决 → 窗口前进 → 必要时 fsync）；
      **只有通过 AEAD 校验的 PIV 才允许推进窗口**（2026-12-02 修订，见 §8.1）；
   4. `decode_inner/1` → Code + Inner options + Payload；
   5. 组装「逻辑请求」：Type/MID/Token 取外层，Code/Inner options/Payload 取内层，
      外层 `uri_host`/`uri_port` 丢弃（服务端不用），外层其它 option → 4.02；
  6. **非目标守卫**：Inner `block1`/`block2` → 4.02，`size1`/`size2` 忽略（elective），
     Inner `observe` 忽略（elective：不注册，响应无 Observe，客户端据此知道未订阅），
     外层 `proxy_uri`/`proxy_scheme` → 4.02；
5. 既有路径：`block1_stream`（普通请求直达 `single`）→ `reply_observe` → `run_resource`
   （`principal` = 用户名，`tenant` = `tenant_id/1`，ACL 生效）；
6. `oscore_close/3`：Inner Code/options/payload 进 plaintext，外层 Code 2.04，OSCORE option 空，
   nonce 复用请求的，key = 本端 Sender Key；
7. `send_to` + `remember`（去重缓存存**已保护**字节）。

## 5. 配置与向后兼容

```erlang
{broker_proto_coap, [
  {enabled, true},
  {listeners, [#{port => 5683, transport => udp, oscore => required}]},

  %% 重放窗口持久化（§8）。默认 durable；memory 为显式弱化。
  {oscore_replay_mode, durable},            %% durable | memory
  {data_dir, "data"},                       %% 窗口文件落在 <data_dir>/oscore/
  {oscore_flush_ms, 1000},                  %% 到期刷盘
  {oscore_flush_advances, 64}               %% 累积前进多少条后刷盘（1 = 每请求 write-through）
]}
```

- **默认零变化**：`oscore` 缺省 `disabled`、`oscore_replay_mode` 缺省 `durable` 但
  store 只在启用 OSCORE 时启动 ⇒ 现有部署不建目录、不开进程、行为逐字节不变。
- 与 DTLS 正交：`transport => dtls` + `oscore => required` 合法（先握手再端到端保护），文档给
  一个「只做 OSCORE」（明文 UDP）与「DTLS + OSCORE」的对照。
- `require_auth` 语义扩展（`broker_proto_coap_app:guard/0`）：
  - 列 `<<"coap">>`：仅当**每个** UDP listener 都是 `oscore => required` 时接受，
    否则 `{error, {require_auth_needs_oscore, coap}}`；
  - 列 `<<"coaps">>`：现有规则不变（每个 listener 必须 DTLS）；
  - 两者可同时列（DTLS + OSCORE 双层）。
- 密钥轮换：改 `users` 记录后**重启生效**（v1 不提供热轮换）。上下文指纹（§8.4）保证轮换后
  窗口文件不串味。

## 6. 错误处理与边界

| 场景 | 行为 |
|---|---|
| `oscore => required` 收到明文 | 4.01，无 payload，Outer Max-Age: 0（不可缓存） |
| `oscore => disabled` 收到 option 9 | 4.02 Bad Option（§D4） |
| option 9 位域非法（`n`=6/7、`s` 不足、长度溢出） | 4.02 |
| `kid`/`kid_context` 找不到上下文 | 4.01，无 payload（不区分「无此用户」与「密钥不对」） |
| AEAD tag 校验失败 | 4.01，无 payload |
| PIV 落在窗口内/已见 | 4.01，无 payload（RFC 7.4） |
| 上下文已吊销 | 4.01，无 payload，审计 `auth.failure`(`revoked`) |
| Inner message 解析失败 / 不是请求 Code | 4.00 Bad Request |
| Inner `block1`/`block2` | 4.02（critical option，不支持 = 不可忽略） |
| 外层 `proxy_uri`/`proxy_scheme` | 4.02（v1 无代理） |
| 窗口文件损坏（`durable`） | 该上下文全部 4.01 + ERROR 日志 + 启动/首次访问告警；**fail-closed**（§8.4） |
| store 进程 `unavailable` | 5.03 Service Unavailable（不静默放行） |
| 配置非法（hex/长度/重复 RID） | **启动失败** `{stop, {oscore_config, Reason}}` |
| 响应过大（> 单数据报） | 与现状相同：单数据报发出，无 Block2；文档写清 `required` 下的实际可读上限 |

错误应答本身**不加密**（没有可用上下文），这是 OSCORE 的固有可观察性；用 Outer Max-Age: 0
避免中间缓存把一次失败固化成「长期失败」。

## 7. 非目标（逐条给出**行为**，不只是文档）

| 非目标 | v1 的行为 |
|---|---|
| Observe（RFC 8613 §4.1.3.5） | Inner `observe` 忽略：不注册、响应无 Observe。elective 选项必须被忽略（RFC 7252 §5.4.1），因此不给 4.02 |
| Inner Block-wise | 4.02（critical）；`size1/size2` 忽略 |
| Outer Block-wise（代理分片） | 4.02（`block1/block2` 出现在外层即拒绝） |
| 组 OSCORE（Group OSCORE） | 不做，不预留配置位 |
| 附录 B.1.2 Echo 恢复 | 不做；改用「持久窗口 + 轮换」两条运维手段，文档写清二者边界 |
| COSE 其他算法 | 只支持 alg 10 / HKDF -10；配置里出现别的算法值 → 启动失败（不给「静默降级成 AES-CCM」的机会） |
| OSCORE over TCP / WebSocket | 不做（RFC 8323 整体未做） |
| 服务器发送 PIV / 通知 | 不做（D3）；因此 OSCORE + Observe 不可叠加 |
| 密钥热轮换 / 动态建上下文 | 不做；重启生效 |

## 8. 重放窗口与持久化

### 8.1 窗口语义

每上下文一个「最高已接受 PIV + 位图」窗口（默认 32，范围 1..63，63 上限来自 64 位位图）：

- `Piv > High` → 接受，窗口整体左移，写入最高位；
- `High - Piv < Window` 且该位为 0 → 接受并置位；
- 否则 → `replay`（**不回显**原因）。

PIV 是变长大端整数，最多 5 字节（RFC 7.2.1：< 2^40），超出直接判非法。

**只有已认证的 PIV 才推进窗口**（2026-12-02 修订，评审时 §4 曾把 `accept` 放在解密之前）：
解密（AEAD 校验 + AAD 里的 `request_kid`/`request_piv`）先做，`accept/4` 后做。
理由是可观察的攻击面：PIV 在**外层** option 里、`kid` 往往为空，任何能发包的人都能
伪造一个「PIV = 2^40−1」的垃圾报文；若窗口在验签前前进，高水位就被推到接近上限，
真实客户端此后所有合法请求都落在窗口之外（4.01），且**重启也恢复不了**（durable 模式下
这个高水位已落盘）——一条报文即可造成持久拒绝服务。先验签则只有持有上下文的一方能移动
窗口；代价是重放先付出一次 AEAD 的 CPU，这不是新的放大面（限流仍在最外层）。
并发同 PIV 的两个真实请求会都通过验签，再由 `accept/4` 的串行化裁决，只有一个得到响应，
因此 §8.3 的 nonce 唯一性不受影响。回归用例：
`coap_oscore_listener_SUITE:forged_piv_does_not_advance_the_window`（伪造高 PIV 后，
一个从未见过的小 PIV 仍须被接受）。

### 8.2 文件

```
<data_dir>/oscore/<b64url(username)>.<ctx-fingerprint-8B>.window
内容：term_to_binary({oscore_window, 1, High, Bitmap})   %% 读取用 [safe]
```

- 写入序列与 `broker_subscription_files` 完全一致：临时文件 → `file:sync` → `rename`。
  原子 rename 使**半写文件在结构上不可能**，所以「文件损坏」只有两种解释：磁盘故障或人为篡改
  ⇒ fail-closed 而不是「当作空窗口」。
- 文件名带上下文指纹 = `SHA-256(master_secret, master_salt, id_context, local_id, peer_id,
  alg)` 的前 8 字节。轮换 `master_secret` 后客户端序列号从头开始，指纹变化保证新上下文**不会**
  继承旧的高水位（否则会把合法请求全判成重放）。
- 首次启动无文件 = 合法空窗口（此时无法防「重启前录制的重放」，只能靠 §8.3 的刷盘策略缩小）。

### 8.3 nonce 唯一性与崩溃窗口（必须如实写进安全文档）

D3 让服务器不持有发送序列号，代价是：**服务器侧 nonce 的唯一性 ⇔ 同一 `(kid, PIV)` 至多被接受
一次**。若某个 PIV 被重放接受，服务器会用**同一个 nonce、同一把 Sender Key** 加密**新的**响应
（例如资源内容已变），构成 keystream 复用 / 伪造面。

因此刷盘策略就是安全参数：

- 每接受一条，窗口在内存前进；累计前进 `oscore_flush_advances` 条或距上次刷盘 `oscore_flush_ms`
  时，**在发出响应之前** fsync；
- 崩溃最多丢失 `oscore_flush_advances - 1` 次前进 ⇒ 最多这么多个「已接受 PIV」在重启后可被
  再次接受。攻击者还需要**录到过**这些 PIV 的原始响应、且该资源的内容与当时不同，才能得到
  两个同 nonce 密文；
- 默认 64 = 吞吐与暴露面的折中；高保证部署设 `oscore_flush_advances => 1`
  （每个受保护请求一次 fsync，实测数字进容量报告）；
- `oscore_replay_mode => memory`：重启后窗口为空，**任何**旧 PIV 都可被重放；
  只在「无 on-path 攻击者 + 短生命周期」的部署使用，安全文档单列，并给出默认不选的显式理由。

另一条非目标内的边界：附录 B.1.2 的 Echo 恢复**不做**，所以「上下文丢失」的运维手段只有
（a）持久窗口 + （b）轮换主密钥。二者都不做时（`memory` 模式）风险如上。

### 8.4 装载失败

`durable` 模式下，若文件存在但 `binary_to_term(..., [safe])` 失败、版本不符、或 PIV/位图
自洽性检查失败：该上下文标记为 `unavailable`，所有请求 4.01，`ERROR` 日志带路径与原因，
**不自动重建**（重建 = 静默丢弃重放保护）。恢复动作：运维删文件并重启（等价于接受一次
「窗口丢失」，与轮换主密钥同级，需写进 runbook）。

## 9. 测试与证据

### 9.1 纯向量（`coap_oscore_SUITE`，新套件）

1. RFC 5869 A.1–A.3（HKDF-SHA-256 单测，钉住手写实现）；
2. RFC 8613 C.1/C.2/C.3 的 12 组输出（Client/Server × 有盐/无盐/带 id_context）：
   Sender Key、Recipient Key、Common IV、sender/recipient nonce **逐字节相等**；
3. C.4/C.5/C.6：给出非保护请求 → 我们 `seal/2` 的 OSCORE option、密文、最终报文与向量**逐字节
   相等**（外层 Code 单独断言，见 §3.2 注）；
4. C.7：用 C.4 的请求上下文 `unprotect/3` → 得到 Inner 2.05 + `"Hello World!"`；再用我们的
   `seal_response/4` 复现 C.7 的 option（空）与密文，**整报文** 32 字节逐字节相等；
5. C.8（响应**带** PIV）记为**非目标**：`parse_option/1` 仍认得该形态（`0x0100` → PIV `0x00`，
   `kid` 空），但 `seal_response/4` 永不产生它 —— 我们不在响应里拥有发送序列号（D3）。
   用例断言「我们的保护响应比 C.8 短 2 字节」（无 PIV flag、无 PIV、无额外 option 字节），
   把「少什么」写成可执行断言而不是散文；
6. CBOR 边界：空 bstr、`nil`、长度 ≥ 24 的 text/bstr、`L=13/16` 的编码；
7. 配置校验：非法 hex、长度错、重复 RID、`replay_window` 越界 → 启动失败。

### 9.2 窗口与持久化（`coap_oscore_replay_SUITE` / store 用例）

8. 顺序 PIV、乱序在窗口内、窗口外旧 PIV、重复 PIV、`Piv > High` 的跳变；
9. 刷盘阈值：前进 64 条恰好落盘一次；`flush_advances => 1` 时每条都落盘；
10. 重启装载：落盘后重启接受高水位；**未落盘的尾部**在重启后被接受（把 §8.3 的窗口变成用例，
    而不是只写在文档里）；
11. 文件损坏 / 版本不符 → `unavailable`，请求 4.01，且**不**重建文件；
12. 指纹隔离：换 `master_secret` 后新窗口从空开始（不会把所有请求判重放）。

### 9.3 管线与身份（`coap_oscore_listener_SUITE`，真实 UDP，`port => 0`）

13. `required`：RFC C.4 形态的请求 → 2.05；明文同 URI → 4.01；
14. `optional`：OSCORE 与明文都通，后者 `principal = undefined`；
15. `disabled`：option 9 → 4.02；
16. **去重先于重放**：同一 CON 连发两次（同 MID、同字节）→ 两次得到**逐字节相同**的应答，
    第二次不进 OSCORE（用 store 调用计数或窗口高水位证明）；
17. 重放：同 PIV 换 MID → 4.01；窗口内的旧 PIV → 4.01；
18. 身份/租户/ACL：`users` → `principal`/`tenant`；ACL allow 与 deny 各一；
19. 吊销：`broker_security:revoke/1` 后 → 4.01 + 审计；
20. 错误路径：tag 篡改 → 4.01；未知 kid → 4.01；内层 block1 → 4.02；外层 proxy_uri → 4.02；
    内层 observe → 200 且**无** Observe option；
21. `require_auth` 门控：`coap` + 全 `required` → 启动成功；`coap` + 任一 `optional` →
    `{require_auth_needs_oscore, coap}`；`coaps` 现有行为零变化；
22. DTLS + OSCORE 叠加：`transport => dtls, oscore => required` 下，明文 CON 被 4.01、
    受保护请求身份正确；
23. **伪造 PIV 不推进窗口**：篡改 tag 的高 PIV 报文 → 4.01，随后一个从未见过的小 PIV
    仍被接受（§8.1 2026-12-02 修订；若先 `accept` 后解密，这条必红）。

### 9.4 真实第三方客户端（`test/protocol-compatibility/s11e/libcoap/`）

- 用 **libcoap v4.3.5**，`cmake -DENABLE_OSCORE=ON`，`coap-client -E <conf>[,seqfile]`；
  conf 关键字见 `man/coap-oscore-conf(5)`：`master_secret, master_salt, id_context,
  sender_id, recipient_id, replay_window, aead_alg, hkdf_alg, ssn_freq`；
- 用例（目标 ≥ 8）：GET `/`；GET `/.well-known/core`；PUT + GET 往返；DELETE；POST；
  错误 `master_secret` → 4.01；明文打 `required` 端口 → 4.01；**重放**（python 抓包重发同一
  数据报）→ 4.01（对 CON 重发同 MID 的那一发必须**成功**，是 §9.3-16 的真实客户端版）；
  Block2 请求 → 4.02；
- 输出 `run/report.json`（与 s11c/s11d 同格式），README 写明构建参数、conf 内容（密钥用文档
  里的向量，不落生产密钥）、以及「libcoap 自己也会持久化发送序列号（`ssn_freq`）」这一观察；
- **据其修正的互操作缺陷必须回写** `docs/protocol-compatibility.md`。

### 9.5 容量与门禁

- 开销实测：同机对比 明文 / OSCORE / DTLS-PSK / DTLS+OSCORE 的 RTT 与 req/s，字节开销
  （每请求 +13..22 B 量级：option 2 + tag 8 + Code 1），落 `docs/benchmarks/2026-12-XX-s11e-oscore-capacity.md`；
- 源码级变异（各只打红目标用例）：
  1. nonce 构造里去掉 `S` 字节 → C.1/C.4 向量红（证明向量测试非空转）；
  2. 把重放裁决挪到去重之前 → §9.3-16 红；
  3. `run_resource` 里把 principal 改回 `endpoint_identity/2` → §9.3-18 红；
  4. 刷盘阈值改成永不刷 → §9.2-10 红；
- dialyzer **0 新增**（唯一 pre-existing 仍在 `pulsar_conn.erl:238`）；xref 不变
  （新模块只导出被调用的函数，不留 unused-export）；`rebar3 release` 装配成功；
- 全量 `rebar3 ct` 零回归。

## 10. 文档与 ADR

| 文件 | 改动 |
|---|---|
| `docs/adr/037-coap-oscore.md` | **新 ADR**：D1–D7 冻结、§8.3 的 nonce 论证、非目标清单、`memory` 模式的显式风险 |
| `docs/adr/031-coap-frontend-boundary.md` | §183「OSCORE 冻结」后追加「落地：S11-E」，指向 ADR-037 |
| `docs/roadmap.md` | S11 阶段表新增 S11-E 行；§13.2 Gate S11 证据行追加 |
| `docs/security.md` §12.6 | OSCORE 面：密钥来源与熵、重放窗口、刷盘策略、`memory` 风险、吊销、错误应答不加密 |
| `docs/operations.md` | 配置示例、`openssl rand -hex 16` 生成密钥、`local_id`/`peer_id` 易配反的警告、窗口文件路径与删文件的后果、轮换流程 |
| `docs/protocol-compatibility.md` | 能力矩阵 CoAP 行加 OSCORE；新增 §4.24.11（能力 + 非目标 + 1 KB 上限）；`此前：` changelog 首段 |
| `docs/todo.md` P3 | OSCORE 移出「明确不做」，记为已交付；留下「Observe/Block-wise over OSCORE」为新的显式非目标 |
| `README.md` / `docs/progress.md` | 状态行（应用数不变、套件数与用例数、能力矩阵指针） |

## 11. 验收 Gate

1. §9.1 的 RFC 字节向量**全绿**（含 C.1–C.7；C.8 按 §9.1-5 的说明处理）；
2. §9.2/§9.3 的窗口、持久化、管线、身份、门控用例全绿；现有 CoAP 141 例零回归；
3. libcoap 真实客户端 ≥ 8 例 PASS，`report.json` 落盘；据其发现的问题已修复或如实记为限制；
4. §9.5 的四条变异各自只打红对应用例；
5. dialyzer 0 新增、xref 不变、全量 `rebar3 ct` 绿、`rebar3 release` 装配成功；
6. 容量报告落盘，数字全部来自实测（含 `flush_advances => 1` 的代价）；
7. 文档 §10 全部同步；ADR-037 定稿；`security.md` 里 §8.3 的风险**逐字**可查；
8. 非目标在能力矩阵里逐行留痕，且**行为**与 §7 表一致（有用例，不只是文字）。

## 12. 评审记录（2026-12-01）

以下四项在评审时逐条确认，均取推荐方案，并已并入上文 D2/D3/D4/§7/§8：

1. **重放窗口默认 `durable` + `oscore_flush_advances = 64`**。`= 1`（每请求 write-through）
   作为高保证部署选项写进 `docs/operations.md` 与容量报告，不在默认值里承担 fsync 成本。
2. **`master_secret` 只允许显式配置**，缺省即启动失败；错误信息直接给
   `openssl rand -hex 16`，拒绝从 `password` 派生（RFC 8613 §12.3 的熵要求）。
3. **`oscore => required` 对 `/.well-known/core` 不设例外**：同一端口只有一种安全等级。
4. **v1 不做 OSCORE-Observe**：Inner Observe 按 elective 规则忽略（不注册、响应无 Observe），
   作为显式非目标在能力矩阵与 `docs/security.md` 各留一行；`required` 部署因此没有通知能力，
   这是已知且被接受的功能缺口。

# CoAP over DTLS 证书 / mTLS — 设计（S11-D，2026-12-01）

> 状态：**设计已评审通过，待落实现计划**。
> 触发：`docs/roadmap.md` S11-C / `docs/todo.md` P3 把「证书/mTLS」列为冻结非目标；
> ADR-031 的 D5/R-T2 **原本 P0 要求**「`coaps://` 证书与凭据接 `broker_security_tls`，
> 不得默认自签」，落地时收窄为 PSK-only（`docs/adr/031-coap-frontend-boundary.md` §183 记为
> 「落地偏差」）。本设计把这一 P0 意图补回，作为 S11 的后续子阶段 **S11-D**。
> **OSCORE 不在本 spec 内**，作为紧随其后的独立 spec（见 §10）。

## 1. 问题与硬约束

CoAP 当前只有 **DTLS 1.2 + PSK-only、cert-free**（S11-C）：

- `coap_listener:cert_free_psk_suites/0` 只挑 `psk / dhe_psk / ecdhe_psk` 套件，注释明写
  「would drag in certificate handling」；
- `start_dtls/1` 的 `ssl:listen` **加载零证书**、`verify => verify_none`；
- 身份来自 `user_lookup_fun` → `broker_security:psk_for_identity/1`（口令派生、realm 绑定）；
- 服务端**从不证明自己**，客户端也只凭 PSK 证明。

证书/mTLS 从未实现，且被 `docs/todo.md` P3「明确不做」、`docs/security.md` §12.6、
`docs/operations.md` §549 一并写死为「不做」。本设计推翻这个冻结边界。

**硬约束（决定全部形态）**：

1. **身份必须仍落到同一张 `users` 表**。PSK 下「identity 字符串＝username」直接查表；
   cert 模式必须给出一个等价的、可查 `users` 的键，否则 ACL/租户隔离会出现第二套语义。
   取证书 **subject CN** 作键（与 PSK identity 同键），`tenant` 仍走
   `broker_security:tenant_id/1`。
2. **零新增凭据存储**。ADR-031 §53 明令「不引入 KMS、不新建凭据存储」。证书材料复用
   `broker_security_tls` 的同一份（与 MQTT/WSS 同一 `tls` 块），证书→身份的映射不落新表。
3. **向后兼容**。出厂 `tls.enabled => false` 时 `coaps` 行为必须**逐字节不变**（仍是 PSK）。
4. **不默认自签**。ADR-031 §52：生产用 `broker_security_tls` 的既有 CA 链材料，禁止默认
   自签；测试夹具可运行时生成临时证书（属测试资产，不入出厂配置）。
5. **复用既有 verify 旋钮**。`broker_security_tls` 已有 `verify` /
   `fail_if_no_peer_cert` / `cacertfile` / `versions`，cert 模式直接消费，不另造开关。

## 2. 决策

| # | 决策 | 取值 | 理由 |
|---|---|---|---|
| D1 | **共存模型** | 复用 `broker_security_tls`，**自动分叉**：配了服务器证书（`certfile`+`keyfile`）→ cert/mTLS；否则有 `users` → 现有 PSK。另加**可选** `broker_security.coaps.credential_mode => auto \| psk \| cert`（默认 `auto`）作逃生口。 | 满足 ADR-031 §52「同一份材料」；默认路径零新增配置；`credential_mode` 让「MQTT 开 TLS 但 coaps 留 PSK」成为可能。 |
| D2 | **证书→身份映射** | 取客户端证书 subject 的 **CN**，用 CN 查**同一张 `users` 表**（与 PSK identity 同键）→ `principal = CN`、`tenant = broker_security:tenant_id(CN)`。 | ACL/租户语义与 PSK 完全一致，零新增存储，守 ADR-031 §53。 |
| D3 | **校验力度** | 沿用 `broker_security_tls` 的 `verify` / `fail_if_no_peer_cert`；三种组合语义见 §5。 | 不另造开关；与 MQTT/WSS 的 TLS 语义一致。 |

## 3. 架构与改动点

| 模块 | 改动 |
|---|---|
| `coap_listener` | `start_dtls/1` 分叉为 `start_dtls_psk/1`（现状不变）与 `start_dtls_cert/1`（新）；新增 `cert_dtls_suites/0`：`ssl:cipher_suites(all, 'dtlsv1.2')` 过滤到 `key_exchange ∈ {ecdhe_ecdsa, ecdhe_rsa}` 且 `cipher ∈ {aes_128_gcm, aes_256_gcm, chacha20_poly1305}`（仅 AEAD、仅 DTLS 1.2，与 PSK 的 AEAD 偏好对齐） |
| `coap_dtls_acceptor` | `Opts` 增加 `credential_mode => psk \| cert`；PSK 路径逻辑不变；cert 路径在 `ssl:handshake/2` 成功后用 `ssl:peercert/1` 取 DER → `broker_security_tls:common_name/1` → CN，经 `{dtls_handshake_ok, _, _, _, CN}` 交给 listener（不再依赖 `user_lookup_fun` 的 `{psk_identity, _}` 消息；`flush_identities/0` 仅 PSK 路径使用） |
| `broker_security_tls` | 新增 `dtls_listener_opts/0`（`certfile`/`keyfile`/`cacertfile`/`verify`/`fail_if_no_peer_cert`，`versions => ['dtlsv1.2']`）与 `common_name/1`（DER → `binary() | undefined`，用 `public_key:pkix_decode_cert/2` 取 subject CN，OID `{2,5,4,3}`）；复用既有 `validate/0`、`reload/0`（热轮换）、`redacted_config/0` |
| `coap_listener:admit_session/4` | 身份要求改为**按模式感知**（§5）；cert 模式 CN 不在 `users`（`tenant_id/1` 无解）→ `{refuse, unknown_principal}`；`verify_none`/可选证书模式下无 CN 时允许 `principal = undefined` |

**为什么改动面这么小**：现有身份流中，PSK identity 字符串**直接当 principal**，tenant 走
`tenant_id/1`（`record_session/5` 内 `#{principal => Principal, tenant => tenant_id(Principal)}`）。
cert 模式只要把 **CN** 当 identity 传进同一条 `dtls_handshake_ok → admit_session →
record_session → ACL` 链，下游**无需改动**。

## 4. 数据流

```
ClientHello
  ──► ssl DTLS 握手（服务器证书出示；verify_peer 时用 cacertfile 校验客户端链）
  ──► acceptor: ssl:peercert(Socket) → DER → broker_security_tls:common_name/1 → CN
  ──► ListenerPid ! {dtls_handshake_ok, From, Sock, Peer, CN}
  ──► admit_session(CN): CN ∈ users? → tenant_id(CN) → record_session
  ──► 请求携带 principal = CN / tenant → 现有 ACL 生效
```

PSK 路径保持：`user_lookup_fun` → `psk_for_identity/1` → `{psk_identity, _}` → acceptor
`flush_identities/0` → `dtls_handshake_ok(..., Identity)`。

## 5. verify 语义

| `verify` | `fail_if_no_peer_cert` | 语义 | principal |
|---|---|---|---|
| `verify_none` | — | **仅服务器认证/加密**；不请求客户端证书，无身份 | `undefined`（ACL 无法拒绝，与明文 UDP 同口径，如实声明） |
| `verify_peer` | `true` | **强制 mTLS**；客户端证书必须存在且链校验通过 | CN；CN 不在 `users` → 拒绝 |
| `verify_peer` | `false` | **可选客户端证书**；有则 CN→principal，无则加密-only | CN 或 `undefined` |

`admit_session/4` 的 `no_identity` 硬拒只在 `psk`、以及 cert 模式
`verify_peer + fail_if_no_peer_cert = true` 时成立（此时 ssl 层已保证有证书，进不到
`undefined` 分支）；`verify_none` / `fail_if_no_peer_cert = false` **允许** `undefined`
身份，否则该模式下永远无法接入——这是「沿用 verify 旋钮」的必然语义。

## 6. 配置与向后兼容

```erlang
%% broker_security
{tls, #{enabled            => true,
        certfile           => "config/tls/server.crt",
        keyfile            => "config/tls/server.key",
        cacertfile         => "config/tls/ca.crt",   %% verify_peer 需要有
        verify             => verify_peer,
        fail_if_no_peer_cert => true,
        versions           => ['tlsv1.2']}},          %% DTLS 取其中 dtlsv1.2 子集
{coaps, #{realm           => <<"unifiedmq">>,
          credential_mode => auto}}                   %% auto | psk | cert

%% CoAP listener（不变）
{listeners, [#{port => 5684, transport => dtls, ...}]}
```

- 默认 `tls.enabled => false` → **行为完全不变**（PSK），零回归。
- 运维已在 MQTT/WSS 启用 TLS 证书时，`coaps` 自动进入 cert 模式（符合 ADR-031 §52
  「与 MQTT/WSS 同一份材料」）；若不想如此，显式 `credential_mode => psk`。
- `credential_mode => cert` 但 `tls.enabled => false` / 缺证书 → 启动即拒（fail-loud）。

## 7. 错误处理与边界

| 场景 | 行为 |
|---|---|
| 无证书且无 `users` | `{stop, {dtls_no_credentials}}`（现状扩展） |
| 配了证书但文件缺失 | 既有 `broker_security_tls:validate/0` 启动即拒 |
| cert 套件过滤后为空 | `{stop, {dtls_no_suites}}` |
| 强制 mTLS 但客户端无证书 | `ssl` 握手层直接拒（到不了 `admit_session`） |
| cert 模式 CN 不在 `users` | `{refuse, unknown_principal}`（不记录会话、不占 gauge） |
| `verify_none` 且无客户端证书 | 允许接入，`principal = undefined`（加密-only，ACL 不生效） |
| `ssl:peercert/1` 返回 `{error, no_peercert}`（verify_none） | 视为无 CN → `undefined` |

## 8. 测试与证据

**CT（扩 `coap_dtls_SUITE` 或新增 `coap_dtls_cert_SUITE`）**：

1. **mTLS 接受**：CA 签发、CN 在 `users` 的客户端证书 → 握手成功、`principal = CN`、
   `tenant` 正确。
2. **mTLS 拒绝·无证书**：`fail_if_no_peer_cert => true`、客户端不出证书 → 握手失败。
3. **mTLS 拒绝·未知 CN**：CN 不在 `users` → `refuse unknown_principal`。
4. **CN → tenant → ACL**：allow / deny 各一例，证明 ACL 在 cert 上与 PSK 一致。
5. **`verify_none` 加密-only**：无客户端证书、请求可处理、`principal = undefined`
   （文档化的 UDP 等价口径）。
6. **PSK 向后兼容**：`tls.enabled => false` 时现有 PSK 套件全绿（回归）。
7. **共存**：`credential_mode => psk` 时即便 `tls` 有证书仍走 PSK。
8. **热轮换**：`broker_security_tls:reload/0` 后新握手读到新证书。

**测试夹具**：运行时生成临时 CA + 服务器证书 + 客户端证书（`public_key` / `crypto`
构造，不落出厂配置，符合「禁止默认自签」）。CT 的 test profile 有 `warnings_as_errors`，
生成/解析到期时间等要显式处理。

**真实客户端证据**：`test/protocol-compatibility/s11d/` 用 libcoap（v4.3.5，`--cert` /
`--key` / `--ca`）或 OTP `ssl` 客户端跑真实证书 DTLS，像 S11-C 的 PSK 8/8 那样留痕。

**容量**：补一条证书握手速率的实测记录（对齐 S11-C 的 PSK 41/s 口径）。

**门禁**：`rebar3 ct` 全绿、dialyzer **0 新增** 告警、xref 不变（本改动应零新增
unused-export）。

## 9. 文档与 ADR（先补 ADR，再实现）

- `docs/adr/031-coap-frontend-boundary.md`：追加「落地：S11-D coaps 证书/mTLS」段，
  更新 §183「证书/mTLS 是已决非目标」为**已交付**；**OSCORE 仍保持冻结**（§183 其余不变）。
- `docs/roadmap.md`：新增 S11-D 行（与 S11-A/B/C 并列）。
- `docs/security.md` §12.6：更新「仍无证书/mTLS」为已交付，写清 verify 三态语义与
  `principal=undefined` 的 ACL 边界。
- `docs/operations.md` §1.8 / §549：更新操作口径与配置示例。
- `docs/protocol-compatibility.md`：能力矩阵 CoAP 行加「证书/mTLS」；新增 §4.24.x；
  `此前：` changelog 首段追加。
- `docs/todo.md` line 113：把「证书/mTLS」移出 P3「明确不做」（列已交付）；
  **OSCORE 仍留在 P3 或改为「下一个独立 spec」**。

## 10. 本 spec 的非目标

- **OSCORE（RFC 8613）**：紧随其后的独立 spec（COSE/HKDF/序列号/重放窗口，独立于 DTLS
  凭据模式，可叠加在 PSK 或 cert 之上）。
- CoAP over TCP/WebSocket（RFC 8323）、组播。
- DTLS 会话恢复 / session ticket（现状亦未做，本 spec 不改）。

## 11. 验收 Gate

1. 上述 §8 的 8 类 CT 全部通过，含真实证书客户端；PSK 零回归。
2. 两个源码级变异各自只打红新增证据：① 把 CN 映射改成常量 → 身份用例红；② 把
   `verify_none` 的无证书路径改成硬拒 → 加密-only 用例红。
3. dialyzer 0 新增（唯一 pre-existing `pulsar_conn.erl:238` 不在 CoAP）；
   xref 不变。
4. `docs/adr/031`、roadmap、security、operations、protocol-compatibility、todo 同步。
5. 全量 `rebar3 ct` 绿；`rebar3 release` 装配成功。

# OIDC / JWKS 客户端认证（Broker 作为 JWT 依赖方）— 设计（2026-12-09）

> 状态：**已交付**（2026-12-09；spec 起草并经用户签认，ADR 签认见
> `docs/adr/049-oidc-jwks-client-authentication.md`「已采纳」，落地证据见该 ADR
> 与下文 §7；计划与实现落点在 `apps/broker_security/` 的
> `broker_security_jwt.erl` / `broker_security_jwks.erl`）。
> 触发：`docs/todo.md`「当前真缺口」#1（外部身份提供方 / OIDC）与
> `docs/mqtt-feature-comparison.md` §4.2 的待办（在 `broker_security` 增加
> JWKS discovery + JWT 验证形态，纳入统一身份表）；`docs/security.md`
> §12.1 第 14 条把它记为「JWT/OIDC 需前置网关」。
> 前置：ADR-026 §D7 冻结了「不做 JWT 验签（不取 JWKS、不做 introspection）」，
> 但该条款写成了**全仓口径**；本 spec 落地时必须显式取代其 `{token, ...}`
> 路径部分，A2A/MCP/ACP 的 HTTP 入站保持不透明 token 不变（见 ADR-049
> 「与 ADR-026 的关系」）。

## 1. 问题与硬约束

现状：`broker_security:authenticate_conn/1` 只有两种凭据形状，都解析到同一张
`users` 表 ——

- `{user_pass, Name, Secret}`（NATS/AMQP/Kafka/MQTT/WS 等可带用户名口令的握手）；
- `{token, Secret}`（只带一个 bearer 值的协议：Pulsar `token` 认证、NATS
  `auth_token`、WS 应用 token）。

`{token, Secret}` 分支要求 `Secret` **逐字等于**表里配置的静态 `token`
（`user_by_token/1`）。这意味着今天无法接受**外部 IdP 签发的 JWT** —— 一个
用 OIDC 登录的客户端，拿着 IdP 给的 `id_token`/`access_token` 来连 Broker，会被
当成「不存在的静态 token」拒掉。`docs/todo.md` #1 把它记为 P0 真缺口。

**硬约束（决定全部形态）**：

1. **接入点是唯一 token 入口，静态 token 优先**（ADR-049 D2）。只改 bearer 分支，
   `{user_pass, ...}` 与既有 ACL/租户/吊销语义完全不动；静态表先精确匹配，既有
   部署逐字不变、零行为变化。
2. **Broker 是依赖方，不是授权服务器**（ADR-049 D1）。不签发 token、不提供
   `/.well-known/oauth-authorization-server`、不托管 JWKS、不做 introspection、
   不做客户端注册、不做 refresh token 流程。只做三件事：按配置拉**别人**的 JWKS、
   验签名与声明、把 `sub`/tenant 映射进既有身份表。
3. **纯函数 + 单个可选 gen_server**（ADR-049 D8）。验签是纯函数（可用 RFC 官方
   向量单测）；网络与缓存隔离在一个 `broker_security_jwks` 进程里，
   `jwt.enabled=false` 时**不启动**该进程（supervisor 子进程按配置动态决定）。
4. **租户是隔离边界，必须来自 claim**（ADR-049 D4）。缺失/空串/非字符串一律拒，
   **绝不静默回退** `default_tenant` —— 回退等于把所有人放进同一租户。
5. **默认关闭、零网络**（ADR-049 D5/D8）。`enabled=false`（默认）时零行为变化、
   零网络、零新进程；启用是显式运维决定。
6. **诚实标注非目标与边界**（ADR-049「后果」）。不是 OAuth AS、不做 HS*/PS*、
   不支持 ES384/512 与加密 JWE、不支持 `b64=false`；A2A/MCP/ACP 的 HTTP 入站仍不
   验 JWT；不是认证（只验签与声明，不做 `scope`→ACL 映射）；不是合规或官方互通
   性证明。

## 2. 决策

### D1 — 接入点：`authenticate_conn({token, Token})` 静态优先，JWT 只在 miss 时考虑

判定顺序（ADR-049 D2）：

1. `user_by_token/1` 静态表**精确匹配**（`{ok, Name}` → 直接 `admit/2`）；
2. miss 且 `broker_security_jwt:looks_like_jwt/1` 形态成立 → 走 JWT 验签；
3. 其余一律 `{error, bad_username_or_password}`。

**关键取舍：验签失败不回退静态表。** 一个形态像 JWT 的值若验签失败，不能去查
「这张表里刚好有没有同名字符串」—— 那会把「签名无效」误当成「另一套凭据」，
制造混淆与探测面。形态探测（两段 `.`、三段非空 base64url、header 可 JSON 解码
且含 `alg`）在任何 config/网络访问**之前**跑，因此一个只发过不透明 token 的
协议永远不会把 JWT 逻辑带进热路径。

`{user_pass, ...}` 分支不动；JWT 只服务 bearer 协议。

### D2 — 验签：严格算法 allowlist，忽略 header 里的密钥来源

- 允许 `RS256` / `ES256` / `EdDSA`（Ed25519）；`none`/`HS*` 不可表示（不在
  `?SUPPORTED_ALGS`），per-issuer 可**收窄**不可**放宽**。
- **忽略** `jku`/`x5u`/`x5c`/`jwk` 等 header 密钥来源字段 —— 密钥只能来自配置的
  JWKS URI，杜绝「token 自带公钥」。测试钉住：header 里嵌攻击者的 `jwk` 不被采信。
- 拒 `crit` 非空、拒 `b64=false`（RFC 7797），不实现未识别扩展。
- `kid` 优先：无 `kid` 时**仅当**按 `alg`/`kty`/`use`/`key_ops` 过滤后恰好剩一把
  候选 key 才接受，否则拒（多候选不猜）。

**为什么不用现成 JWT 库**：本仓刻意零第三方运行期依赖（`ra` 是 checkout 依赖，
除此之外不引包）。JWS 验签只需三段 base64url 解码 + 三种 `public_key`/`crypto`
调用，OTP 29 `public_key` 全部支持（§7 实测了 ES256 的 raw `R‖S`→DER 与
Ed25519 的 `crypto:verify(eddsa, ...)` 调用形态）；引一个完整 JOSE 序列化器是
为一个能用 RFC 向量钉死的小表面付维护与信任面成本。

### D3 — 声明：`sub` 是 principal，tenant 必须来自 claim（ADR-049 D4）

- `iss` 逐字等于配置 issuer；`aud`（字符串或数组）必须包含配置 audience；
  **两者都必填** —— 同一 IdP 下发给别的客户端的 token 不能拿来登录本 Broker。
- `exp` 必需且数值；`nbf` 可选；`clock_skew_s` 默认 **60 s**，只用于放宽
  `exp`/`nbf` 边界，不放过缺字段（缺 `exp` = `jwt_invalid`，不是「已过期」）。
- `sub` 必需、非空、字符串 → principal（进 ACL、吊销表、审计）。
- tenant 来自**可配 claim**（默认 `tenant_id`）；缺失/空/非字符串 → `jwt_tenant_missing`。
- 不做 `scope`/`roles`→ACL 映射；ACL 仍按 `principal`（= `sub`）匹配。

### D4 — JWKS：显式配置 URI，缓存 + 轮换 + 单飞，默认关闭（ADR-049 D5）

配置形状（`broker_security` 环境）：

```erlang
{jwt, #{enabled => false,               %% 默认关闭：零行为、零网络、零进程
        issuers => [#{issuer       => <<"https://idp.example">>,
                      jwks_uri     => <<"https://idp.example/.well-known/jwks.json">>,
                      audience     => <<"unifiedmq">>,
                      tenant_claim => <<"tenant_id">>,   %% 可选，此为默认
                      algorithms   => [<<"RS256">>, <<"ES256">>, <<"EdDSA">>]}},
 jwks, #{ttl_s => 300, refresh_min_interval_s => 30,
          stale_grace_s => 0, timeout_ms => 3000,
          max_bytes => 262144, allow_http => false}}}
```

- **默认只允许 `https`**；`allow_http=true` 仅为本地测试/内网显式降级（§7 的本地
  HTTP stub 测试用它），生产拒绝明文 URI。
- 拉取走 OTP `httpc`（新增且仅新增 OTP 应用 `inets`，无第三方包）：`autoredirect=false`、
  `verify_peer` + 系统 CA + 主机名校验、`connect_timeout`/`timeout`、`max_bytes`
  上限、响应须 `200` 且 `application/json` 形状的 `{"keys":[...]}`。
- **缓存 + 轮换**：按 issuer 缓存已过滤的可用 key 列表与拉取时间；`ttl_s` 到期后
  下一次使用触发刷新；未知 `kid` 触发**按需刷新**，但两次尝试间隔 ≥
  `refresh_min_interval_s`（防打爆 IdP）；同一 issuer 的并发刷新**单飞**
  （`handle_call` 串行化，一个进程拉、其余等结果）。
- **fail closed**：刷新**成功**才替换 key 集合；旧 key 在 `ttl_s + stale_grace_s`
  内仍可用于验签（默认 grace 0 = 严格）；刷新失败且超 grace → 验签失败，保留旧集合
  仅为下次重试兜底，不作长期信任。
- **单节点内存态**：不进 ra、不落盘；每节点各自拉取（与 `broker_revocation`
  的节点本地口径一致），重启后首请求重新拉。

### D5 — 失败、审计、可观测（ADR-049 D6/D7）

- 对客户端只有 `bad_username_or_password`（不泄露过期/kid 未知/IdP 不可达）。
- 复用既有 `broker_audit`，不新增事件类型：`auth.failure` + `reason ∈
  {jwt_invalid, jwt_expired, jwt_unknown_kid, jwks_unavailable, jwt_tenant_missing}`，
  `detail` 只放 `issuer`/`kid`/`alg`/`method => jwt`，**绝不放 token 原文或 claim 全集**；
  成功记 `auth.success` + `method => jwt`。
- 不新增 `broker_metrics` 键（ADR-016 冻结键集）；观测走审计链与既有 auth 计数。
- 验签通过仍走 `admit/2`，因此 `broker_revocation` 对 JWT 主体开箱生效（吊销 `sub`
  即拒）；`tenant` 只来自 claim，客户端无法命名自己的租户。

### D6 — 模块落点

| 模块 | 职责 | 性质 |
|---|---|---|
| `broker_security_jwt.erl` | 纯函数：形态判定、三段解析、header/claims 校验、签名验证（RFC 向量单测） | 纯 |
| `broker_security_jwks.erl` | 一个 gen_server：按需拉取、缓存、单飞、轮换、fail-closed | 进程 |

`broker_security.erl` 加 `authenticate_jwt/1`、`verify_jwt/2`、`admit_jwt/3`、
`jwt_enabled/0`、`jwt_config/0`；`authenticate_conn({token,...})` 在静态 miss 后
fall through 到 `authenticate_jwt/1`。`broker_security_sup` 仅在 `jwt_enabled()`
为真时挂 `broker_security_jwks`。`broker_security.app.src` 的 `applications`
加 `inets`。

## 3. 被否的备选

- **HS256 共享密钥**：要求 Broker 与 IdP 共享对称密钥，无法吊销单节点、无法横向
  扩展验证、且把「谁能签 token」的权力下放到任何持密钥方。与「依赖方」模型相悖。
- **introspection（RFC 7662）**：把每个 bearer 值的验证都变成一个到 IdP 的网络
  往返，可用性与延迟都差，且要求 Broker 持 introspection 客户端凭据。本设计只做
  **本地** 验签（拉 JWKS 后本地验签），无每请求网络。
- **前置网关做 JWT、Broker 只收网关签的内部 token**：可行，但要求每个部署都额外
  立一个网关；ADR-026 §D7 原本就这么写。本 ADR 让 Broker 自己能在需要时验 JWT，
  不强制网关；需要网关的部署仍可这样用。
- **托管 JWKS / 提供 discovery**：会把 Broker 变成 OAuth AS 的一部分，与 D1 的
  「依赖方」定位冲突，明确不做。

## 4. 边界与非目标（fail-loud）

- 只验**签名与声明**，不认证、不做 `scope`→ACL、不做 group/role claim。
- A2A / MCP / ACP 的 HTTP 入站（`Authorization: Bearer <opaque token>`）**不验
  JWT**（ADR-026 §D7 其余部分继续有效）。
- 不支持 `HS*`/`PS*`/`ES384`/`ES512`/加密 JWE/`b64=false`/未识别 `crit`。
- 不做 refresh token、不做客户端注册、不托管 JWKS。
- 单节点内存缓存，跨节点不共享；IdP 不可达超过 grace 即 fail closed。
- 这不是 OAuth/OIDC 合规或官方互通性证明；只在本仓的测试与向量范围内声明正确性。

## 5. 配置与运维

- 默认 `enabled=false`；要启用须显式配 `jwt.issuers`（至少一个含 `issuer`/
  `jwks_uri`/`audience`）并**自行确保 `jwks_uri` 可达**（默认仅 `https`）。
- `jwt.enabled=true` 时 supervisor 会启动 `broker_security_jwks`；关闭时无此进程。
- 轮换是自动的（`ttl_s` 到期 / 未知 `kid` 触发按需刷新，最小间隔
  `refresh_min_interval_s`）；运维无需手动干预，但需要 IdP 的 JWKS 端点稳定。
- `clock_skew_s` 默认 60 s：客户端时钟与 Broker 时钟的常规偏差应落在此内；缺字段
  不受 skew 影响（仍拒）。

## 6. 测试策略（§7 逐条落地）

- **签名层**用 RFC 7515 A.2（RS256）/ A.3（ES256）/ RFC 8037 A.4（EdDSA）
  官方向量钉住，另加篡改 payload/签名、`alg=none`、`alg=HS256`、`b64=false`、
  `crit` 非空、header 嵌 `jwk`/`jku` 一律拒。
- **声明层**端到端用 RFC A.2 RSA 私钥本地签 token，覆盖 `exp` 过期/边界+skew、
  `nbf`、`iss` 不符、`aud` 缺失/不匹配、`sub` 缺失、tenant 缺失/空/非字符串。
- **JWKS 层**用一个进程内 HTTP/1.1 stub server 验证拉取、缓存命中、未知 `kid`
  触发刷新、`refresh_min_interval_s` 生效、`allow_http=false` 拒绝明文、非 200/
  坏 JSON/坏 content-type/超大响应失败、grace 内用旧 key、超 grace fail closed。
- **入口层**端到端过 `broker_security:authenticate_conn({token, JWT})`：静态 token
  仍可用、JWT 形态静态值仍走静态表（顺序）、吊销 `sub` 后 JWT 被拒、未启用时 JWT
  一律拒且不触网（请求计数为 0）。

## 7. 落地证据与实测

- OTP 29.1.2（crypto 报 OpenSSL 3.2.4）实测调用形态：
  - RS256：`public_key:verify(Input, sha256, Sig, #'RSAPublicKey'{})` → `true`；
  - ES256：JWS raw `R‖S`（各 32 字节）经
    `public_key:der_encode('ECDSA-Sig-Value', {'ECDSA-Sig-Value', R, S})` 转 DER 后
    `public_key:verify(Input, sha256, Der, EcKey)` → `true`；
  - EdDSA：`crypto:verify(eddsa, none, Input, Sig, [Pub32, ed25519])` → `true`。
  - **坑**：ES256 的 raw 段是 `<<R:256/big, S:256/big>>`（256 **位** = 32 字节），
    写成 `R:32` 会把 32 位当 32 字节而解码错位。
- 官方向量：RFC 7515 A.2/A.3、RFC 8037 A.4 三例签名层全部通过；篡改/禁用算法/
  `b64`/`crit`/嵌 `jwk`/`jku` 全部拒。
- 声明层：`exp`/`nbf`/`iss`/`aud`/`sub`/tenant 的接受与拒绝按 §6 覆盖。
- JWKS 层：进程内 HTTP stub 覆盖缓存命中（请求数计数）、轮换按需刷新一次、
  最小间隔、明文拒绝、各类失败、grace 边界。
- 入口层：`broker_security_jwt_SUITE`（39）+ `broker_security_jwks_SUITE`（18）+
  `broker_security_identity_SUITE`（含「JWT 形态静态值仍走静态表」顺序用例，12）
  全绿；完整 gate（`rebar3 ct` 2796 基线 + 本增量、`dialyzer`、`xref`、`release`）
  见提交与 `progress.md` #11。
- **变异验证**（ADR-049 证据计划）：allowlist 去 `ES256` → ES256 用例红；tenant
  缺失回退默认租户 → `tenant_missing_*` 红；跳过 `aud` → `aud_mismatch_*` 红。
  三处变异均已实测确认后还原。
- **诚实边界**：`broker_security_jwks_SUITE` 的 JWKS 传输面是**进程内 HTTP/1.1
  stub**，不是对某个真实 IdP 的端到端验证；官方 OIDC 一致性/互通性套件未在此跑。
  本 ADR 的正确性声明限于本仓测试与 RFC 向量，不构成合规或官方互通性证明。

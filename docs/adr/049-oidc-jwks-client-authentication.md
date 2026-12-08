# ADR-049：OIDC/JWKS 客户端认证——Broker 作为 JWT 依赖方（不签发、不托管 JWKS）

- **状态**：已采纳（产品决策签认，2026-12-09）
- **日期**：2026-12-09
- **关联**：ADR-026（**§D7 部分被本 ADR 取代**，见 D1）、ADR-001（协议与内核分离）、ADR-007（显式可靠性）、ADR-016（可观测最小集）、ADR-037（凭据接统一身份表的先例：OSCORE 上下文来自 `users`）
- **关联文档**：[`docs/todo.md`](../todo.md)「当前真缺口」#1、[`docs/security.md`](../security.md) §12.1 第 14 条、[`docs/architecture.md`](../architecture.md) §9（A2A/MCP 能力矩阵）、[`docs/mqtt-feature-comparison.md`](../mqtt-feature-comparison.md) §4.2

## 背景（Context）

本仓库的统一身份表只有两种凭据形状（`broker_security:authenticate_conn/1`）：

- `{user_pass, Name, Secret}`——NATS/AMQP/Kafka/MQTT/WS 等可携带用户名口令的握手；
- `{token, Secret}`——只携带一个 bearer 值的协议（Pulsar `token` 认证、NATS `auth_token`、WS 的应用层 token）。

两种形状都解析到同一张 `users` 表，因此「一个身份一份订阅/ACL/租户」在六个协议上成立。缺的是**外部身份提供方**：今天 bearer 值必须逐字等于表里的静态 `token`，无法接受 OIDC 签发的 JWT。

`docs/todo.md` #1 把它记为 P0 真缺口；`docs/mqtt-feature-comparison.md` §4.2 的待办写明目标是「在 `broker_security` 增加 JWKS discovery + JWT 验证形态，纳入统一身份表」。

同时，**ADR-026 §D7 冻结了相反的决定**：

> - Broker 不是 OAuth AS：不签发 token、不提供 `/.well-known/oauth-authorization-server`、不托管 JWKS。
> - **不做 JWT 验签**（不取 JWKS、不做 introspection）。JWT 形状的 token 若不等于表中 token，一律 `401`；能力矩阵写明「JWT/OIDC 需前置网关」。
> - 若未来要做，必须新开 ADR（涉及 JWKS 拉取、缓存、轮换、时钟偏移）。

D7 的适用范围是 **S9 的三个 HTTP 前端（A2A / MCP / ACP）**：它约束的是 Agent 接入面的入站凭据与「Broker 不要变成授权服务器」的动机。本 ADR 处理的是另一个面——**六个既有消息协议的 bearer 凭据**。二者不重叠，但「不做 JWT 验签」这句话写成了全仓口径，因此必须显式取代，并保留 D7 的其余部分。

## 决策（Decision）

### D1. Broker 是**依赖方**（relying party），不是授权服务器

- **保留** ADR-026 §D7 的全部内容：Broker 不签发 token、不提供 OAuth AS 元数据、**不托管 JWKS**、不做 introspection、不做客户端注册。
- **取代** 其中「不做 JWT 验签（不取 JWKS）」一条，**仅限** D2 的统一 token 入口。Broker 只做三件事：按配置拉取**别人**的 JWKS、验证 JWT 签名与声明、把 `sub`/tenant 映射进既有身份表。
- **A2A / MCP / ACP 的 HTTP 入站不变**：仍只接受 `Authorization: Bearer <不透明 token>`（ADR-026 §D7 对这三个面的约束继续有效）；`docs/architecture.md` §9 那一行保持原文，但补一句「该行为仅指 A2A/MCP HTTP 面；消息协议的 bearer 见 ADR-049」。

### D2. 接入点：唯一 `authenticate_conn({token, Token})`，静态 token 优先

- 只改 bearer 分支，`{user_pass, ...}` 与所有既有 ACL/租户/吊销语义不动。
- 判定顺序：
  1. 静态表精确匹配（`user_by_token/1`）——**先**匹配，保证既有部署逐字不动、既有静态 token 永远可用；
  2. 未命中且 JWT 形态成立 → 走 D3~D5 验签；
  3. 其余一律 `{error, bad_username_or_password}`。
- 「JWT 形态」= 恰好两段 `.`、三段非空 base64url、header 可 JSON 解码且含 `alg`。形态成立但验签失败**不回退**静态表（避免把「验签失败」误当成「这张表里刚好有同名字符串」）。
- 所有失败对客户端是**同一个** `bad_username_or_password`；区分只进审计。
- 不新增协议名，不改 `require_auth` 语义：某协议今天若不是 `credential_capable/0` 或不在 `require_auth`，接入 JWT 也不会替它改变准入姿态。

### D3. 验签：严格算法 allowlist，只用配置里的 JWKS

- 默认允许 `RS256`、`ES256`、`EdDSA`（Ed25519），每 issuer 可再收窄，**不可放宽到** `none` / `HS*`；不在 allowlist 的 `alg` 直接拒。
- **忽略** JWS header 里的任何密钥来源字段（`jku`、`x5u`、`x5c`、`jwk`）——密钥只能来自配置的 JWKS URI，杜绝「token 自带公钥」。
- 拒绝 `crit` 非空、拒绝 `b64=false`（RFC 7797），不实现未识别扩展。
- 已知公钥按 `kid` 选择；token 无 `kid` 时**仅当**按 `alg`/`kty`/`use`/`key_ops` 过滤后恰好剩一把候选 key 才接受，否则拒。
- `use` 若存在必须是 `sig`；`key_ops` 若存在必须含 `verify`；`kty`/`alg` 必须与 `alg` 一致（RSA/EC/OKP）。
- 签名格式细节（JWS 的 ES256 是 raw `R||S`，不是 DER）由实现内部处理，并用 RFC 7515 / RFC 8037 的官方测试向量钉住。

### D4. 声明：`sub` 是 principal，tenant 必须来自 claim

- `iss` 必须逐字等于配置的 issuer；`aud`（字符串或数组）必须包含配置的 audience。**两者都必填**——同一个 IdP 下发给别的客户端的 token 不能拿来登录本 Broker。
- `exp` 必需且为数值；`nbf` 可选；时钟偏移 `clock_skew_s` 默认 **60 s**，只用于放宽 `exp`/`nbf` 的边界，不放过缺字段。
- `sub` 必需、非空、字符串，作为 principal（进 ACL、吊销表、审计）。
- **tenant 必须来自 claim**：claim 名可配（默认 `tenant_id`），值必须是非空字符串；**缺失、空串、非字符串一律拒**，不静默回落到 `default_tenant`——tenant 是隔离边界，回退等于把所有人放进同一个租户。
- 不做 `scope`/`roles` 到 ACL 的映射（ACL 仍按 principal 匹配）；不做 group/role claim。

### D5. JWKS：显式配置 URI，缓存 + 轮换 + 单飞，默认关闭

- 配置形状（`broker_security` 环境，**默认 `enabled => false`**，关闭时零行为变化、零网络）：
  ```erlang
  {jwt, #{enabled => false,
          issuers => [#{issuer       => <<"https://idp.example">>,
                        jwks_uri     => <<"https://idp.example/.well-known/jwks.json">>,
                        audience     => <<"unifiedmq">>,
                        tenant_claim => <<"tenant_id">>,   %% 可选，此为默认
                        algorithms   => [<<"RS256">>, <<"ES256">>, <<"EdDSA">>]}]},
   jwks, #{ttl_s => 300, refresh_min_interval_s => 30,
           stale_grace_s => 0, timeout_ms => 3000,
           max_bytes => 262144, allow_http => false}}
  ```
- **默认只允许 `https`**；`allow_http => true` 仅为本地测试/内网显式降级，且审计里如实标注。
- 拉取：OTP `httpc`（新增且仅新增 OTP 应用 `inets`，无第三方包），`autoredirect=false`、`verify_peer` + 系统 CA + 主机名校验、`connect_timeout`/`timeout`、`max_bytes` 上限（超限即拒）、响应必须是 `200` 且 `application/json` 形状的 `{"keys":[...]}`。
- 缓存：按 issuer 缓存已过滤的可用 key 列表与拉取时间；`ttl_s` 到期后下一次使用触发刷新；遇到未知 `kid` 触发**按需刷新**，但两次尝试间隔不小于 `refresh_min_interval_s`（防打爆 IdP）；同一 issuer 的并发刷新单飞（一个进程拉、其余等结果）。
- 轮换：刷新**成功**才替换 key 集合；旧 key 在 `ttl_s + stale_grace_s` 内仍可用于验签（默认 grace 0 = 严格）。刷新失败且已超出 grace → 验签失败（fail closed），保留旧集合仅为下次重试的兜底展示，不作为长期信任。
- 单节点内存态：JWT/JWKS 缓存不进 ra、不落盘；每个节点各自拉取（与 `broker_revocation` 的节点本地口径一致），重启后首请求重新拉取。

### D6. 失败、审计与可观测

- 对客户端只有 `bad_username_or_password`（不泄露「token 过期 / kid 未知 / IdP 不可达」）。
- 审计（既有 `broker_audit`，不新增事件类型）：`auth.failure` + `reason ∈ {jwt_invalid, jwt_expired, jwt_unknown_kid, jwks_unavailable, jwt_tenant_missing}`，`detail` 只放 `issuer`/`kid`/`alg`/`method => jwt`，**绝不放 token 原文或 claim 全集**；成功记 `auth.success` + `method => jwt`。
- 不新增 `broker_metrics` 键（ADR-016 冻结键集）；需要观测时用审计链与既有 auth 计数。

### D7. 与吊销、租户、ACL 的关系

- 验签通过后仍走 `admit/2`，因此 `broker_revocation` 对 JWT 主体**开箱生效**（吊销 `sub` 即拒绝）。
- tenant 只来自 claim（D4），客户端无法命名自己的租户；`authorize/2` 的租户隔离与 ACL 匹配不变。
- JWT 的 `sub` 就是 `users` 表意义上的 principal：该 principal 不需要在静态表里存在（否则失去「外部身份」的意义），但 ACL 规则要按 `sub` 书写；`redacted_config/0` 不新增敏感字段。

### D8. 实现落点与依赖面

- 新增两个模块，均属 `broker_security`：
  - `broker_security_jwt`——**纯函数**：形态判定、三段解析、header/claims 校验、签名验证（RFC 向量可单测）；
  - `broker_security_jwks`——**一个 gen_server**：按需拉取、缓存、单飞、轮换；`jwt.enabled=false` 时**不启动**（supervisor 子进程按配置动态决定）。
- `broker_security.app.src` 的 `applications` 增加 `inets`（OTP 自带，无第三方依赖）；`broker_security_sup` 仅在启用时挂 `broker_security_jwks`。
- 不新增端口、不新增 app、不改 `#broker_message{}`、不碰内核。

## 后果（Consequences）

- **正向**：外部 IdP 签发的 JWT 可在不改协议适配器的前提下用于全部 bearer 协议（Pulsar token、NATS auth_token、WS token……）；身份、租户、ACL、吊销、审计沿用同一条路径；默认关闭，升级不改变既有部署行为。
- **负向 / 已知限制**：
  - **不是** OAuth AS、不签发、不托管 JWKS、不做 introspection、不做客户端注册；无 refresh token 流程。
  - 只做**单节点内存缓存**：每节点独立拉取，跨节点不共享；IdP 不可达超过 grace 即 fail closed（可用性与安全的显式取舍）。
  - 只支持 `RS256`/`ES256`/`EdDSA`；不支持 `HS*`、`PS*`、`ES384/512`、加密 JWE、`b64=false`。
  - A2A/MCP/ACP 的 HTTP 入站**仍不验 JWT**（ADR-026 §D7 其余部分继续有效）。
  - 首请求可能因同步拉取 JWKS 变慢（受 `timeout_ms` 约束）；不提供启动预热。
  - `sub` 不必在静态表里，因此「哪些主体存在」由 IdP 而非本 Broker 决定；ACL 写错会 deny（fail closed），不会放行。

## 证据计划（实现时逐条落地）

- RFC 7515 A.2（RS256）、A.3（ES256）、RFC 8037 A.4（EdDSA）官方向量：签名层接受；篡改 payload/签名、`alg=none`、`alg=HS256`、`b64=false`、`crit` 非空一律拒。
- 声明层：`exp` 过期/边界+skew、`nbf`、`iss` 不符、`aud` 缺失/不匹配、`sub` 缺失、tenant claim 缺失/空串/非字符串一律拒；全部字段齐备时通过。
- JWKS：本地 HTTP 服务（仅测试）验证拉取、缓存命中不重复请求、`kid` 轮换触发一次刷新、刷新最小间隔生效、超时/超大响应/非 200/坏 JSON 失败、`allow_http=false` 拒绝明文 URI、刷新失败在 grace 内用旧 key、超 grace fail closed。
- 入口：`authenticate_conn({token, JWT})` 端到端得到 `{ok, #{principal, tenant_id}}`；静态 token 仍可用；失败原因对客户端不可区分；吊销 `sub` 后 JWT 被拒；未启用时 JWT 一律拒且不触网。
- 变异验证：allowlist 去掉 `ES256` → ES256 用例红；tenant 缺失回退默认租户 → 对应用例红；跳过 `aud` → 错 audience 用例红。

## 与 ADR-026 的关系（supersede / amend 声明）

- **supersedes（部分）**：ADR-026 §D7 第二条「不做 JWT 验签（不取 JWKS、不做 introspection）」，**仅对** `broker_security:authenticate_conn/1` 的 `{token, ...}` 路径生效。
- **保留**：D7 的「不是 OAuth AS / 不托管 JWKS / 不做客户端注册」与对 A2A/MCP/ACP HTTP 面的全部约束；ADR-026 其他条款不受影响。
- **文档同步**：`docs/architecture.md` §9 的能力矩阵行保留原文并加范围注记；`docs/security.md` §12.1 第 14 条与 `docs/todo.md` #1 在实现落地时改写为「消息协议 bearer 已支持 JWT，HTTP 面仍不验」。

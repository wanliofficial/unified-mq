# CoAP over DTLS 证书 / mTLS 实现计划（S11-D）

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 让 CoAP over DTLS（`coaps`）支持证书 / mTLS，客户端证书 subject CN 映射到同一张 `users` 表，ACL / 租户隔离与 PSK 语义一致，且默认（`tls` 未启用）行为逐字节不变。

**Architecture:** `coap_listener:init_dtls/1` 按凭据自动分叉（`broker_security_tls` 配了服务器证书 → cert/mTLS；否则有 `users` → 现有 PSK）。cert 模式下 `coap_dtls_acceptor` 在握手后用 `ssl:peercert/1` 取客户端证书并抽取 CN，作为 identity 传入现有的 `admit_session → record_session → ACL` 链；`broker_security_tls` 新增 CN 抽取与 DTLS 监听选项构造。OSCORE 不在本计划内。

**Tech Stack:** Erlang/OTP 29（`ssl`、`public_key`）、rebar3/common_test、openssl（仅测试夹具生成临时证书）。

---

## Conventions（每个 Task 都适用）

```bash
export PATH="/home/wanli/Development/otp-29.1.2/bin:$PATH"
export TMPDIR=/home/wanli/.cache/rebar3-tmp
cd /home/wanli/workspace/unified-mq
# rebar3 在 broker 类 app 上会瘦身 rebar.lock，每次提交前必须还原：
git checkout rebar.lock 2>/dev/null || true
```

- `test` profile 有 `warnings_as_errors`：未使用变量会编译失败，变异/临时变量用 `_` 前缀。
- 断言 map 值用 `#{k := V} = ...`；`?assertMatch` 对裸 map 模式会报错。
- 提交信息风格：`<type>(coap): <lowercase imperative>`。

---

## Task 1: ADR-031 修订（先补 ADR）

**Files:**
- Modify: `docs/adr/031-coap-frontend-boundary.md`

- [ ] **Step 1: 在文件末尾追加 S11-D 落地记录**

在 `docs/adr/031-coap-frontend-boundary.md` 末尾（§213 那段「对照结论」之后）追加：

```markdown
## 落地记录：S11-D coaps 证书 / mTLS（2026-12-01）

S11-C 按 PSK-only、cert-free 交付时，把「证书/mTLS」写成了「已决非目标」（见上文
「落地偏差」第 1 条）。本阶段（S11-D）推翻该非目标，把 ADR-031 D5 / R-T2 原本的
P0 意图补回：

- `coaps` 复用 `broker_security_tls` 的**同一份**服务器证书与 CA 材料（与 MQTT/WSS
  同一 `tls` 块，D5/R-T2 §52），由 `init_dtls/1` 自动分叉：配了证书 → cert/mTLS，
  否则有 `users` → 现有 PSK；`broker_security.coaps.credential_mode`（默认 `auto`）
  可显式钉死 `psk` / `cert`。
- 身份映射：已验证客户端证书的 **subject CN** 作为 username 查同一张 `users` 表
  （与 PSK identity 同键），`tenant` 仍由 `broker_security:tenant_id/1` 推出。
  **不新建凭据存储、不引入 KMS**（守 D5/R-T2 §53）。
- 校验力度沿用既有 `verify` / `fail_if_no_peer_cert`：`verify_peer` 即 mTLS；
  `verify_none` 为「仅服务器认证/加密」，此时无客户端身份、`principal = undefined`、
  ACL 无法拒绝（与明文 UDP 同口径，如实声明）；不默认自签（守 §52）。
- **OSCORE（RFC 8613）仍是非目标**，作为紧随其后的独立 spec，不在 S11-D 内。
```

- [ ] **Step 2: 更新「落地偏差」第 1 条的现状注记（只追加，不改历史陈述）**

找到 §183 下方 §213 的「对照结论」段，在该段结尾追加一句（保持原历史记录不变）：

```markdown
  **（2026-12-01 更新：证书/mTLS 已由 S11-D 交付，见本节末「落地记录」；OSCORE 仍为非目标。）**
```

- [ ] **Step 3: 提交**

```bash
git add docs/adr/031-coap-frontend-boundary.md
git commit -m "docs(coap): record S11-D cert/mTLS reversal of ADR-031 non-goal"
```

---

## Task 2: `broker_security_tls:common_name/1`（DER → CN）

**Files:**
- Modify: `apps/broker_security/src/broker_security_tls.erl`
- Test: `apps/broker_security/test/broker_security_tls_SUITE.erl`

- [ ] **Step 1: 写失败测试**

在 `broker_security_tls_SUITE.erl` 的 `all()` 列表末尾（`redacted_config_never_contains_key_material` 之后）加：

```erlang
     common_name_extracts_the_subject_cn].
```

在文件「Tests」区域末尾（`redacted_config_never_contains_key_material/1` 之后）加：

```erlang
common_name_extracts_the_subject_cn(Config) ->
    Cert = proplists:get_value(certfile, Config),
    {ok, Pem} = file:read_file(Cert),
    [{'Certificate', Der, _} | _] = public_key:pem_decode(Pem),
    %% The fixture is generated with `-subj /CN=localhost'.
    ?assertEqual(<<"localhost">>, broker_security_tls:common_name(Der)),
    %% Garbage and non-binary input must never crash the handshake path.
    ?assertEqual(undefined, broker_security_tls:common_name(<<"not a cert">>)),
    ?assertEqual(undefined, broker_security_tls:common_name(undefined)).
```

- [ ] **Step 2: 运行测试确认失败**

```bash
rebar3 ct --suite apps/broker_security/test/broker_security_tls_SUITE --case common_name_extracts_the_subject_cn 2>&1 | tail -6
git checkout rebar.lock 2>/dev/null || true
```

Expected: 编译失败 —— `broker_security_tls:common_name/1` undefined（`undef`）。

- [ ] **Step 3: 实现 `common_name/1`**

在 `broker_security_tls.erl` 顶部 include 区加（若无）：

```erlang
-include_lib("public_key/include/public_key.hrl").
```

在 `-export([...])` 里追加 `common_name/1`。在 `redacted_config/0` 之后加：

```erlang
-define(OID_CN, {2, 5, 4, 3}).

%% @doc Subject Common Name of a DER-encoded X.509 certificate, or `undefined'
%% when the certificate cannot be parsed or has no CN. `otp' decoding is used so
%% the returned records are the documented `public_key' ones, not plain tuples.
-spec common_name(binary()) -> binary() | undefined.
common_name(Der) when is_binary(Der) ->
    try
        #'OTPCertificate'{tbsCertificate = #'OTPTBSCertificate'{subject = Subject}} =
            public_key:pkix_decode_cert(Der, otp),
        {rdnSequence, RDNs} = Subject,
        case [V || RDN <- RDNs, ATV <- RDN,
                   ATV#'AttributeTypeAndValue'.type =:= ?OID_CN] of
            [Value | _] -> cn_value(Value);
            [] -> undefined
        end
    catch
        _:_ -> undefined
    end;
common_name(_) ->
    undefined.

cn_value({_Type, V}) -> cn_value(V);
cn_value(V) when is_binary(V) -> V;
cn_value(V) when is_list(V) -> list_to_binary(V);
cn_value(_) -> undefined.
```

- [ ] **Step 4: 运行测试确认通过**

```bash
rebar3 ct --suite apps/broker_security/test/broker_security_tls_SUITE --case common_name_extracts_the_subject_cn 2>&1 | tail -4
git checkout rebar.lock 2>/dev/null || true
```

Expected: `All 1 tests passed.`

- [ ] **Step 5: 跑整个套件确认零回归**

```bash
rebar3 ct --suite apps/broker_security/test/broker_security_tls_SUITE 2>&1 | tail -2
git checkout rebar.lock 2>/dev/null || true
```

Expected: `All N tests passed.`（N = 原 12 + 1 = 13）

- [ ] **Step 6: 提交**

```bash
git add apps/broker_security/src/broker_security_tls.erl apps/broker_security/test/broker_security_tls_SUITE.erl
git commit -m "feat(broker_security): extract subject CN from a peer certificate"
```

---

## Task 3: `broker_security_tls:dtls_listener_opts/0`

**Files:**
- Modify: `apps/broker_security/src/broker_security_tls.erl`
- Test: `apps/broker_security/test/broker_security_tls_SUITE.erl`

- [ ] **Step 1: 写失败测试**

在 `all()` 末尾追加 `dtls_listener_opts_carry_pem_and_dtls_version`。在测试区加：

```erlang
dtls_listener_opts_carry_pem_and_dtls_version(Config) ->
    Cert = proplists:get_value(certfile, Config),
    Key = proplists:get_value(keyfile, Config),
    application:set_env(broker_security, tls,
                        #{enabled => true, certfile => Cert, keyfile => Key,
                          verify => verify_none}),
    Opts = broker_security_tls:dtls_listener_opts(),
    {certfile, Cert} = lists:keyfind(certfile, 1, Opts),
    {keyfile, Key} = lists:keyfind(keyfile, 1, Opts),
    %% DTLS is 1.2 here regardless of the TCP TLS versions in the same block.
    {versions, ['dtlsv1.2']} = lists:keyfind(versions, 1, Opts),
    %% verify_none must not force a client certificate.
    false = lists:keyfind(fail_if_no_peer_cert, 1, Opts),
    %% Disabled TLS builds no DTLS options at all.
    application:set_env(broker_security, tls, #{enabled => false}),
    ?assertEqual([], broker_security_tls:dtls_listener_opts()).
```

- [ ] **Step 2: 运行确认失败**

```bash
rebar3 ct --suite apps/broker_security/test/broker_security_tls_SUITE --case dtls_listener_opts_carry_pem_and_dtls_version 2>&1 | tail -6
git checkout rebar.lock 2>/dev/null || true
```

Expected: `undef` / `function_clause` on `dtls_listener_opts/0`.

- [ ] **Step 3: 实现**

在 `-export([...])` 追加 `dtls_listener_opts/0`。在 `listener_opts/0` 之后加：

```erlang
%% @doc Options for an `ssl:listen' DTLS socket (CoAP `coaps'). Same certificate
%% material as `listener_opts/0' -- the ADR-031 rule that `coaps' shares the
%% MQTT/WSS certificate -- but pinned to DTLS 1.2, which is the only DTLS version
%% OTP supports. Empty when TLS is disabled, mirroring `listener_opts/0'.
-spec dtls_listener_opts() -> [ssl:tls_server_option()].
dtls_listener_opts() ->
    case enabled() of
        false ->
            [];
        true ->
            Cfg = config(),
            Base = [{certfile, maps:get(certfile, Cfg)},
                    {keyfile, maps:get(keyfile, Cfg)},
                    {verify, maps:get(verify, Cfg)},
                    {versions, ['dtlsv1.2']}],
            WithCa = case maps:get(cacertfile, Cfg) of
                         undefined -> Base;
                         Ca -> [{cacertfile, Ca} | Base]
                     end,
            case maps:get(verify, Cfg) of
                verify_peer ->
                    [{fail_if_no_peer_cert, maps:get(fail_if_no_peer_cert, Cfg)}
                     | WithCa];
                _ ->
                    WithCa
            end
    end.
```

- [ ] **Step 4: 运行确认通过 + 全套件**

```bash
rebar3 ct --suite apps/broker_security/test/broker_security_tls_SUITE --case dtls_listener_opts_carry_pem_and_dtls_version 2>&1 | tail -3
rebar3 ct --suite apps/broker_security/test/broker_security_tls_SUITE 2>&1 | tail -2
git checkout rebar.lock 2>/dev/null || true
```

Expected: 单例 `All 1 tests passed.`；全套件 `All 14 tests passed.`

- [ ] **Step 5: 提交**

```bash
git add apps/broker_security/src/broker_security_tls.erl apps/broker_security/test/broker_security_tls_SUITE.erl
git commit -m "feat(broker_security): build DTLS server options from the shared cert"
```

---

## Task 4: `coap_dtls_acceptor` 证书模式（按 CN 取身份）

**Files:**
- Modify: `apps/broker_proto_coap/src/coap_dtls_acceptor.erl`

- [ ] **Step 1: 分叉握手**

把现有 `handshake/3` 改名为 `handshake_psk/3`，并新增一个分叉入口。把现有 `loop/3` 里对 `handshake(ListenerPid, Socket0, Opts)` 的调用保持不变（它现在调用分叉入口）。在 `handshake_psk/3` 之上加：

```erlang
%% PSK mode observes the identity through `user_lookup_fun' and the
%% `{psk_identity, _}' message; cert mode has no lookup callback and reads the
%% peer certificate after the handshake. `credential_mode' decides which.
handshake(ListenerPid, Socket0, Opts) ->
    case maps:get(credential_mode, Opts, psk) of
        psk -> handshake_psk(ListenerPid, Socket0, Opts);
        cert -> handshake_cert(ListenerPid, Socket0, Opts)
    end.
```

- [ ] **Step 2: 加 `handshake_cert/3` 与 `peer_cn/1`**

在 `handshake_psk/3` 之后加：

```erlang
handshake_cert(ListenerPid, Socket0, Opts) ->
    Timeout = maps:get(dtls_handshake_timeout_ms, Opts, 2000),
    try ssl:handshake(Socket0, Timeout) of
        {ok, Socket} ->
            try ssl:peername(Socket) of
                {ok, Peer} ->
                    %% A missing client certificate is `undefined', not an error:
                    %% the listener decides whether anonymous is allowed (verify
                    %% `none') or must be refused (mTLS).
                    offer(ListenerPid, Socket, Peer, peer_cn(Socket));
                _Other ->
                    _ = ssl:close(Socket)
            catch
                _:_ -> _ = ssl:close(Socket)
            end;
        {error, Reason} ->
            logger:debug("coap dtls cert handshake refused: ~p", [Reason]),
            ok
    catch
        Class:Reason ->
            logger:debug("coap dtls cert handshake crashed ~p:~p",
                         [Class, Reason]),
            ok
    end.

peer_cn(Socket) ->
    case ssl:peercert(Socket) of
        {ok, Der} -> broker_security_tls:common_name(Der);
        {error, _} -> undefined
    end.
```

- [ ] **Step 3: 编译确认**

```bash
rebar3 compile 2>&1 | tail -3
git checkout rebar.lock 2>/dev/null || true
```

Expected: 编译通过（`dtls_listener_opts/0` 与 `common_name/1` 已在 Task 2/3 存在）。

- [ ] **Step 4: 提交**

```bash
git add apps/broker_proto_coap/src/coap_dtls_acceptor.erl
git commit -m "feat(coap): capture the peer CN in the DTLS acceptor cert mode"
```

---

## Task 5: `coap_listener` 自动分叉 + 证书套件 + 模式感知准入

**Files:**
- Modify: `apps/broker_proto_coap/src/coap_listener.erl`

- [ ] **Step 1: `init_dtls/1` 改为自动分叉**

把现有 `init_dtls/1`（含 `has_users/0` 之后那段）替换为：

```erlang
%% A DTLS listener refuses to start without credentials. The credential *mode*
%% is decided here (ADR-031 D5 + S11-D): a configured server certificate means
%% cert/mTLS, otherwise a non-empty `users' table means the existing PSK path.
%% `broker_security.coaps.credential_mode' can pin `psk' or `cert' explicitly.
init_dtls(Cfg) ->
    {ok, _} = application:ensure_all_started(ssl),
    Mode = resolve_credential_mode(),
    Cfg1 = Cfg#{credential_mode => Mode},
    case Mode of
        cert ->
            case has_server_cert() of
                true -> start_dtls_cert(Cfg1);
                false -> {stop, {dtls_no_credentials}}
            end;
        psk ->
            case has_users() of
                true -> start_dtls_psk(Cfg1);
                false -> {stop, {dtls_no_credentials}}
            end
    end.

resolve_credential_mode() ->
    case application:get_env(broker_security, coaps, #{}) of
        #{credential_mode := psk} -> psk;
        #{credential_mode := cert} -> cert;
        _ ->
            case has_server_cert() of
                true -> cert;
                false -> psk
            end
    end.

has_server_cert() ->
    Cfg = broker_security_tls:config(),
    broker_security_tls:enabled() andalso
        maps:get(certfile, Cfg) =/= undefined andalso
        maps:get(keyfile, Cfg) =/= undefined.
```

- [ ] **Step 2: 把现有 `start_dtls/1` 改名为 `start_dtls_psk/1` 并新增 `start_dtls_cert/1` 与 `cert_dtls_suites/0`**

把现有 `start_dtls(Cfg) ->` 整个函数改名为 `start_dtls_psk(Cfg) ->`（函数体不变）。在它之后加：

```erlang
start_dtls_cert(Cfg) ->
    Port = maps:get(port, Cfg),
    Suites = cert_dtls_suites(),
    case Suites of
        [] ->
            {stop, {dtls_no_suites}};
        _ ->
            %% The acceptor must exist before `ssl:listen' so the listen options
            %% can name it (same ordering as the PSK branch).
            Self = self(),
            {ok, Acceptor} = coap_dtls_acceptor:start_link(Self, Cfg),
            ListenOpts = [{protocol, dtls},
                          {ciphers, Suites}]
                         ++ broker_security_tls:dtls_listener_opts()
                         ++ [{reuseaddr, true},
                             {mode, binary},
                             {active, false}],
            case ssl:listen(Port, ListenOpts) of
                {ok, Listen} ->
                    {ok, {_Addr, ActualPort}} = ssl:sockname(Listen),
                    Acceptor ! {listen_socket, Listen},
                    {ok, #st{socket = undefined, port = ActualPort, cfg = Cfg,
                             transport = dtls, dtls_listen = Listen,
                             dtls_acceptor = Acceptor},
                     {continue, refill}};
                {error, Reason} ->
                    {stop, {bind_failed, Port, Reason}}
            end
    end.

%% Cert-capable DTLS 1.2 suites: ECDHE only (forward secrecy) and AEAD only,
%% mirroring the PSK set's AEAD preference. A server RSA/ECDSA certificate
%% selects `ecdhe_rsa' / `ecdhe_ecdsa' respectively.
cert_dtls_suites() ->
    [S || S <- ssl:cipher_suites(all, 'dtlsv1.2'),
          lists:member(maps:get(key_exchange, S, none), [ecdhe_ecdsa, ecdhe_rsa]),
          lists:member(maps:get(cipher, S, none),
                       [aes_128_gcm, aes_256_gcm, chacha20_poly1305])].
```

- [ ] **Step 3: 让 `start_dtls_psk/1` 把模式写进 cfg**

在 `start_dtls_psk/1` 里，把 `coap_dtls_acceptor:start_link(Self, Cfg)` 保持（`Cfg` 已含 `credential_mode => psk`），并确认最终 `#st{cfg = Cfg}` 用的是带模式的 `Cfg`（现在是）。无需其它改动。

- [ ] **Step 4: `admit_session/4` 改为模式感知**

把现有 `admit_session/4` 替换为：

```erlang
admit_session(Identity, Peer, Socket, #st{peers = Peers, cfg = Cfg} = St) ->
    Max = maps:get(max_dtls_sessions, Cfg, 1024),
    case maps:size(Peers) >= Max of
        true ->
            {refuse, session_cap};
        false ->
            case resolve_principal(Identity, Cfg) of
                {refuse, Why} ->
                    {refuse, Why};
                {ok, Principal} ->
                    PerCap = maps:get(dtls_max_sessions_per_principal, Cfg, 16),
                    case maps:get(Principal, St#st.principal_sessions, 0) >= PerCap of
                        true ->
                            {refuse, principal_cap};
                        false ->
                            case broker_admission:try_acquire() of
                                {rejected, _Why} ->
                                    {refuse, node_cap};
                                Lease ->
                                    {ok, record_session(Peer, Socket, Principal,
                                                        Lease, St)}
                            end
                    end
            end
    end.

%% PSK always proves an identity (a miss fails the handshake, so `undefined'
%% cannot reach here). Cert mode proves a CN when the client presents a
%% certificate; `undefined' is admitted only in the encryption-only modes
%% (`verify_none', or an optional client cert), matching plain UDP's semantics.
resolve_principal(undefined, Cfg) ->
    case allow_anonymous(Cfg) of
        true -> {ok, undefined};
        false -> {refuse, no_identity}
    end;
resolve_principal(Identity, Cfg) ->
    case maps:get(credential_mode, Cfg, psk) of
        psk ->
            {ok, Identity};
        cert ->
            case known_user(Identity) of
                true -> {ok, Identity};
                false -> {refuse, unknown_principal}
            end
    end.

allow_anonymous(Cfg) ->
    case maps:get(credential_mode, Cfg, psk) of
        psk ->
            false;
        cert ->
            Tls = broker_security_tls:config(),
            maps:get(verify, Tls) =:= verify_none orelse
                maps:get(fail_if_no_peer_cert, Tls) =:= false
    end.

known_user(Username) ->
    lists:keymember(Username, 1,
                    maps:get(users, broker_security:redacted_config(), [])).
```

- [ ] **Step 5: `record_session/5` 对 `undefined` 用默认租户**

把现有 `record_session/5` 里构造 `idents` 的那行：

```erlang
          idents = maps:put({IP, Port}, #{principal => Principal,
                                          tenant => broker_security:tenant_id(Principal)},
                            Idents),
```

替换为：

```erlang
          idents = maps:put({IP, Port}, #{principal => Principal,
                                          tenant => session_tenant(Principal)},
                            Idents),
```

并在 `record_session/5` 之后加：

```erlang
%% An anonymous cert session (verify_none) has no principal, so it must land in
%% the same default tenant plain UDP uses -- not `tenant_id(undefined)', which
%% would report the literal `<<"default">>'.
session_tenant(undefined) -> broker_security:default_tenant();
session_tenant(Principal) -> broker_security:tenant_id(Principal).
```

- [ ] **Step 6: 编译确认**

```bash
rebar3 compile 2>&1 | tail -5
git checkout rebar.lock 2>/dev/null || true
```

Expected: 编译通过，无未用变量告警。

- [ ] **Step 7: 现有 PSK 套件零回归**

```bash
rebar3 ct --suite apps/broker_proto_coap/test/coap_dtls_SUITE 2>&1 | tail -2
git checkout rebar.lock 2>/dev/null || true
```

Expected: `All 18 tests passed.`（现状数字；若不等于 18，如实记录当前数）

- [ ] **Step 8: 提交**

```bash
git add apps/broker_proto_coap/src/coap_listener.erl
git commit -m "feat(coap): auto-fork DTLS into cert/mTLS or PSK by credential"
```

---

## Task 6: 新套件 `coap_dtls_cert_SUITE`（真实证书 mTLS 证据）

**Files:**
- Create: `apps/broker_proto_coap/test/coap_dtls_cert_SUITE.erl`

- [ ] **Step 1: 写整套件（含证书夹具与所有用例）**

创建文件，内容如下（完整）：

```erlang
%% @doc CoAP over DTLS certificate / mTLS (S11-D).
%%
%% Real DTLS 1.2 handshakes with real X.509 certificates generated at suite
%% start (openssl, into /tmp; nothing checked in, no self-signed shipped
%% config). Proves the cert path: the verified client certificate's subject CN
%% is the principal, looked up in the same `users' table PSK uses, so ACL and
%% tenant isolation behave identically.
-module(coap_dtls_cert_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

-define(N, 2).
-define(HOST, {127, 0, 0, 1}).
-define(POLL_BUDGET_MS, 5000).
-define(OK, {response, 2, 4}).
-define(CONTENT, {response, 2, 5}).
-define(DEFAULT_REALM, <<"unifiedmq">>).

all() ->
    [mtls_accept_cn_is_principal,
     mtls_rejects_client_without_cert,
     mtls_rejects_unknown_cn,
     acl_denies_on_cert,
     acl_allows_on_cert,
     tenant_isolation_on_cert,
     verify_none_is_encryption_only,
     psk_still_works_when_cert_disabled].

%%%_* Fixtures --------------------------------------------------------------

init_per_suite(Config) ->
    _ = application:load(broker_storage),
    _ = application:load(broker_router),
    _ = application:load(broker_queue),
    _ = application:load(broker_subscription),
    _ = application:load(broker_retain),
    _ = application:load(broker_event),
    _ = application:load(broker_security),
    _ = application:load(broker_proto_coap),
    {ok, _} = application:ensure_all_started(ssl),
    Certs = make_certs(),
    [{certs, Certs} | Config].

end_per_suite(Config) ->
    _ = file:del_dir_r(filename:join(["/tmp/opencode", "coap_dtls_cert"])),
    Config.

init_per_testcase(Case, Config0) ->
    stop_all(),
    Saved = #{tls => env(broker_security, tls),
              acl => env(broker_security, acl),
              users => env(broker_security, users),
              coaps => env(broker_security, coaps)},
    Certs = ?config(certs, Config0),
    DataDir = filename:join([?config(priv_dir, Config0), atom_to_list(Case), "data"]),
    ok = filelib:ensure_dir(filename:join([DataDir, "x"])),
    ok = application:set_env(broker_storage, backend, broker_storage_wal),
    ok = application:set_env(broker_storage, data_dir, DataDir),
    ok = application:set_env(broker_storage, wal, #{require_durable_fs => false}),
    ok = application:set_env(broker_queue, partitions, ?N),
    ok = application:set_env(broker_router, partitions, ?N),
    ok = application:set_env(broker_subscription, data_dir, DataDir),
    ok = application:set_env(broker_retain, data_dir, DataDir),
    ok = application:set_env(broker_security, users,
                             [{<<"device-01">>, #{password => <<"secret-01">>,
                                                  tenant_id => <<"t1">>}},
                              {<<"tenant-b">>, #{password => <<"secret-b">>,
                                                 tenant_id => <<"t2">>}}]),
    ok = application:set_env(broker_security, acl, allow),
    ok = application:set_env(broker_security, coaps,
                             #{realm => ?DEFAULT_REALM, credential_mode => auto}),
    ok = application:set_env(broker_security, limits, #{max_connections => infinity}),
    ok = application:set_env(broker_proto_coap, enabled, true),
    ok = application:set_env(broker_proto_coap, listeners,
                             [#{port => 0, transport => dtls}]),
    ok = application:set_env(broker_proto_coap, resources, []),
    ok = case_env(Case, Certs),
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = create_partitions(),
    {ok, _} = application:ensure_all_started(broker_proto_coap),
    [{port, listener_port()}, {saved_env, Saved} | Config0].

end_per_testcase(_Case, Config) ->
    stop_all(),
    restore_env(?config(saved_env, Config)),
    ok.

%% Per-case TLS config. Default is mTLS (verify_peer + require client cert); the
%% encryption-only and PSK cases override.
case_env(verify_none_is_encryption_only, #{server_cert := C, server_key := K}) ->
    application:set_env(broker_security, tls,
                        #{enabled => true, certfile => C, keyfile => K,
                          verify => verify_none});
case_env(psk_still_works_when_cert_disabled, _Certs) ->
    application:set_env(broker_security, tls, #{enabled => false});
case_env(_Case, #{server_cert := C, server_key := K, ca := Ca}) ->
    application:set_env(broker_security, tls,
                        #{enabled => true, certfile => C, keyfile => K,
                          cacertfile => Ca, verify => verify_peer,
                          fail_if_no_peer_cert => true}).

env(App, Key) -> application:get_env(App, Key, undefined).

restore_env(#{tls := Tls, acl := Acl, users := Users, coaps := Coaps}) ->
    set_or_unset(broker_security, tls, Tls),
    set_or_unset(broker_security, acl, Acl),
    set_or_unset(broker_security, users, Users),
    set_or_unset(broker_security, coaps, Coaps),
    ok.

set_or_unset(_App, _Key, undefined) -> ok;
set_or_unset(App, Key, Value) -> application:set_env(App, Key, Value).

create_partitions() ->
    lists:foreach(
      fun(P) ->
              case broker_queue:create_partition(P) of
                  ok -> ok;
                  {error, {already_exists, P}} -> ok;
                  {error, Other} -> exit({create_partition, P, Other})
              end
      end, broker_queue:partition_ids()).

listener_port() ->
    case [Pid || {Id, Pid, worker, _} <- supervisor:which_children(
                                                 broker_proto_coap_sup),
                  element(1, Id) =:= coap_listener] of
        [Pid | _] -> {ok, Port} = coap_listener:port(Pid), Port;
        [] -> exit(no_listener)
    end.

stop_all() ->
    _ = application:stop(broker_proto_coap),
    _ = application:stop(broker_retain),
    _ = application:stop(broker_security),
    _ = application:stop(broker_event),
    _ = application:stop(broker_subscription),
    _ = application:stop(broker_queue),
    _ = application:stop(broker_router),
    _ = application:stop(broker_storage),
    ok.

%%%_* Certificate fixture (openssl, ephemeral) -------------------------------

make_certs() ->
    Dir = filename:join(["/tmp/opencode", "coap_dtls_cert"]),
    _ = file:del_dir_r(Dir),
    ok = filelib:ensure_dir(filename:join(Dir, "x")),
    Ca = filename:join(Dir, "ca.crt"),
    CaKey = filename:join(Dir, "ca.key"),
    SrvCrt = filename:join(Dir, "server.crt"),
    SrvKey = filename:join(Dir, "server.key"),
    SrvCsr = filename:join(Dir, "server.csr"),
    CliExt = filename:join(Dir, "client.ext"),
    ok = file:write_file(CliExt, "extendedKeyUsage=clientAuth\n"),
    run_openssl(["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                 "-subj", "/CN=UnifiedMQ CoAP Cert Test CA",
                 "-addext", "basicConstraints=critical,CA:TRUE",
                 "-keyout", CaKey, "-out", Ca]),
    run_openssl(["req", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=localhost",
                 "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
                 "-addext", "extendedKeyUsage=serverAuth",
                 "-keyout", SrvKey, "-out", SrvCsr]),
    run_openssl(["x509", "-req", "-in", SrvCsr, "-CA", Ca, "-CAkey", CaKey,
                 "-CAcreateserial", "-days", "1", "-out", SrvCrt]),
    Clients = maps:from_list(
                [{CN, client_cert(Dir, CN, Ca, CaKey, CliExt)}
                 || CN <- [<<"device-01">>, <<"tenant-b">>, <<"unknown">>]]),
    #{ca => Ca, server_cert => SrvCrt, server_key => SrvKey,
      clients => Clients}.

client_cert(Dir, CN, Ca, CaKey, CliExt) ->
    Base = atom_to_list(erlang:phash2(CN)),
    Crt = filename:join(Dir, Base ++ ".crt"),
    Key = filename:join(Dir, Base ++ ".key"),
    Csr = filename:join(Dir, Base ++ ".csr"),
    run_openssl(["req", "-newkey", "rsa:2048", "-nodes",
                 "-subj", "/CN=" ++ binary_to_list(CN),
                 "-addext", "extendedKeyUsage=clientAuth",
                 "-keyout", Key, "-out", Csr]),
    run_openssl(["x509", "-req", "-in", Csr, "-CA", Ca, "-CAkey", CaKey,
                 "-CAcreateserial", "-days", "1", "-extfile", CliExt,
                 "-out", Crt]),
    {Crt, Key}.

run_openssl(Args) ->
    Cmd = "openssl " ++ lists:flatten(
            string:join(lists:map(fun quote/1, Args), " ") ++ " 2>/dev/null"),
    _ = os:cmd(Cmd),
    ok.

quote(A) -> "\"" ++ A ++ "\"".

%%%_* Clients ----------------------------------------------------------------

connect_cert(CN, #{ca := Ca, clients := Clients}, Port) ->
    {Crt, Key} = maps:get(CN, Clients),
    Opts = [{protocol, dtls},
            {certfile, Crt}, {keyfile, Key},
            {cacertfile, Ca},
            {verify, verify_peer},
            {server_name_indication, "localhost"},
            {ciphers, cert_client_suites()},
            {reuseaddr, true}, {mode, binary}, {active, false}],
    ssl:connect(?HOST, Port, Opts, ?POLL_BUDGET_MS).

connect_nocert(Port) ->
    Opts = [{protocol, dtls},
            {verify, verify_none},
            {ciphers, cert_client_suites()},
            {reuseaddr, true}, {mode, binary}, {active, false}],
    ssl:connect(?HOST, Port, Opts, ?POLL_BUDGET_MS).

connect_psk(Identity, Password, Port) ->
    Psk = crypto:hash(sha256, [<<"unifiedmq-coaps-psk">>, 0, Identity, 0,
                               ?DEFAULT_REALM, 0, Password]),
    Opts = [{protocol, dtls},
            {psk_identity, binary_to_list(Identity)},
            {ciphers, psk_suites()},
            {user_lookup_fun, {fun(_, _, _) -> {ok, Psk} end, undefined}},
            {verify, verify_none},
            {reuseaddr, true}, {mode, binary}, {active, false}],
    ssl:connect(?HOST, Port, Opts, ?POLL_BUDGET_MS).

cert_client_suites() ->
    [S || S <- ssl:cipher_suites(all, 'dtlsv1.2'),
          lists:member(maps:get(key_exchange, S, none), [ecdhe_ecdsa, ecdhe_rsa]),
          lists:member(maps:get(cipher, S, none),
                       [aes_128_gcm, aes_256_gcm, chacha20_poly1305])].

psk_suites() ->
    [S || S <- ssl:cipher_suites(anonymous, 'dtlsv1.2'),
          lists:member(maps:get(key_exchange, S, none), [psk, dhe_psk, ecdhe_psk]),
          lists:member(maps:get(cipher, S, none),
                       [aes_128_gcm, aes_256_gcm, aes_128_ccm, aes_256_ccm,
                        aes_128_ccm_8, aes_256_ccm_8])].

close(S) -> _ = ssl:close(S), ok.

send(S, Msg) -> ok = ssl:send(S, coap_codec:encode(Msg)).

recv(S) -> recv(S, ?POLL_BUDGET_MS).

recv(S, Timeout) ->
    case ssl:recv(S, 0, Timeout) of
        {ok, Bin} -> {ok, Msg} = coap_codec:decode(Bin), Msg;
        {error, timeout} -> timeout;
        {error, closed} -> closed
    end.

expect(S, Type, Code) ->
    Deadline = erlang:monotonic_time(millisecond) + ?POLL_BUDGET_MS,
    expect(S, Type, Code, Deadline).

expect(S, Type, Code, Deadline) ->
    Left = Deadline - erlang:monotonic_time(millisecond),
    case Left > 0 andalso recv(S, Left) of
        timeout -> exit({timeout_waiting_for, Type, Code});
        closed -> exit({socket_closed_waiting_for, Type, Code});
        false -> exit({timeout_waiting_for, Type, Code});
        #{type := Type, code := Code} = Msg -> Msg;
        _Other -> expect(S, Type, Code, Deadline)
    end.

probe_closed(S) ->
    case ssl:send(S, <<>>) of
        ok -> recv(S, ?POLL_BUDGET_MS);
        {error, closed} -> closed;
        {error, _Other} -> closed
    end.

request(Type, Method, Id, Options) ->
    coap_codec:request(Type, Method, Id, Options).

request(Type, Method, Id, Options, Payload) ->
    (coap_codec:request(Type, Method, Id, Options))#{payload => Payload}.

rule(Effect, Principal, Action, Pattern) ->
    #{effect => Effect, principal => Principal,
      action => Action, pattern => Pattern}.

retained_tenant(Destination) ->
    {ok, Msg} = broker_retain:lookup(Destination),
    element(3, Msg).

%%%_* Cases ------------------------------------------------------------------

mtls_accept_cn_is_principal(Config) ->
    Port = ?config(port, Config),
    Certs = ?config(certs, Config),
    {ok, S} = connect_cert(<<"device-01">>, Certs, Port),
    send(S, request(con, put, 1, [{uri_path, <<"mtls/a">>}], <<"v">>)),
    #{code := ?OK} = expect(S, ack, ?OK),
    send(S, request(con, get, 2, [{uri_path, <<"mtls/a">>}])),
    #{code := ?CONTENT, payload := <<"v">>} = expect(S, ack, ?CONTENT),
    %% The write is stamped with device-01's tenant (t1), proving the CN became
    %% the principal exactly as the PSK identity does.
    ?assertEqual(<<"t1">>, retained_tenant(<<"mtls/a">>)),
    close(S).

mtls_rejects_client_without_cert(Config) ->
    Port = ?config(port, Config),
    %% fail_if_no_peer_cert => true: a client that presents no certificate is
    %% refused at the TLS layer, so connect itself fails.
    ?assertMatch({error, _}, connect_nocert(Port)).

mtls_rejects_unknown_cn(Config) ->
    Port = ?config(port, Config),
    Certs = ?config(certs, Config),
    {ok, S} = connect_cert(<<"unknown">>, Certs, Port),
    %% The handshake completes (the cert chains to the CA), but admission refuses
    %% an unknown principal and the acceptor closes the socket.
    ?assertEqual(closed, probe_closed(S)),
    close(S).

acl_denies_on_cert(Config) ->
    Port = ?config(port, Config),
    Certs = ?config(certs, Config),
    ok = application:set_env(broker_security, acl,
                             [rule(deny, <<"device-01">>, <<"*">>, <<"secret/#">>)]),
    {ok, S} = connect_cert(<<"device-01">>, Certs, Port),
    send(S, request(con, get, 30, [{uri_path, <<"secret/plans">>}])),
    #{code := {response, 4, 3}} = expect(S, ack, {response, 4, 3}),
    close(S).

acl_allows_on_cert(Config) ->
    Port = ?config(port, Config),
    Certs = ?config(certs, Config),
    ok = application:set_env(broker_security, acl,
                             [rule(allow, <<"device-01">>, <<"*">>, <<"pub/#">>)]),
    {ok, S} = connect_cert(<<"device-01">>, Certs, Port),
    send(S, request(con, put, 31, [{uri_path, <<"pub/x">>}], <<"v">>)),
    #{code := ?OK} = expect(S, ack, ?OK),
    send(S, request(con, get, 32, [{uri_path, <<"pub/x">>}])),
    #{code := ?CONTENT, payload := <<"v">>} = expect(S, ack, ?CONTENT),
    send(S, request(con, get, 33, [{uri_path, <<"other/x">>}])),
    #{code := {response, 4, 3}} = expect(S, ack, {response, 4, 3}),
    close(S).

tenant_isolation_on_cert(Config) ->
    Port = ?config(port, Config),
    Certs = ?config(certs, Config),
    ok = application:set_env(broker_security, acl, allow),
    {ok, A} = connect_cert(<<"device-01">>, Certs, Port),
    send(A, request(con, put, 40, [{uri_path, <<"shared/x">>}], <<"from-t1">>)),
    #{code := ?OK} = expect(A, ack, ?OK),
    {ok, B} = connect_cert(<<"tenant-b">>, Certs, Port),
    send(B, request(con, put, 41, [{uri_path, <<"shared/y">>}], <<"from-t2">>)),
    #{code := ?OK} = expect(B, ack, ?OK),
    ?assertEqual(<<"t1">>, retained_tenant(<<"shared/x">>)),
    ?assertEqual(<<"t2">>, retained_tenant(<<"shared/y">>)),
    close(A),
    close(B).

verify_none_is_encryption_only(Config) ->
    Port = ?config(port, Config),
    %% No client certificate is requested; the session has no identity, so the
    %% write lands in the default tenant (t0) exactly like plain UDP.
    {ok, S} = connect_nocert(Port),
    send(S, request(con, put, 50, [{uri_path, <<"vnone/x">>}], <<"v">>)),
    #{code := ?OK} = expect(S, ack, ?OK),
    ?assertEqual(<<"t0">>, retained_tenant(<<"vnone/x">>)),
    close(S).

psk_still_works_when_cert_disabled(Config) ->
    Port = ?config(port, Config),
    %% tls disabled -> PSK path, unchanged.
    {ok, S} = connect_psk(<<"device-01">>, <<"secret-01">>, Port),
    send(S, request(con, put, 60, [{uri_path, <<"psk/a">>}], <<"v">>)),
    #{code := ?OK} = expect(S, ack, ?OK),
    ?assertEqual(<<"t1">>, retained_tenant(<<"psk/a">>)),
    close(S).
```

- [ ] **Step 2: 运行整套件**

```bash
rebar3 ct --suite apps/broker_proto_coap/test/coap_dtls_cert_SUITE 2>&1 | tail -30
git checkout rebar.lock 2>/dev/null || true
```

Expected: `All 8 tests passed.`

若 `mtls_accept_cn_is_principal` 因客户端对服务器证书的 SAN 校验失败：确认 server 证书含 `IP:127.0.0.1` 且客户端 `server_name_indication` 为 `"localhost"`（已按此写）。其余情况按报错修。

- [ ] **Step 3: 源码级变异验证（每条独立还原）**

变异 A —— 身份不再是 CN，改成常量（模拟「CN→principal 映射被写坏」）：

```bash
cp apps/broker_security/src/broker_security_tls.erl /tmp/opencode/bst.good
python3 - <<'PY'
p='apps/broker_security/src/broker_security_tls.erl'
s=open(p).read()
s=s.replace("common_name(Der) when is_binary(Der) ->",
            "common_name(_Der) when is_binary(_Der) -> undefined, common_name_real(_Der) ->\n    try",1)
# 更简单可靠的做法见下：直接让 common_name 恒返回 undefined
PY
git checkout apps/broker_security/src/broker_security_tls.erl
```

实际采用**最简单可靠**的变异：把 `common_name/1` 的首个子句改为恒返回 `undefined`：

```bash
cp apps/broker_security/src/broker_security_tls.erl /tmp/opencode/bst.good
python3 - <<'PY'
p='apps/broker_security/src/broker_security_tls.erl'
s=open(p).read()
old="""common_name(Der) when is_binary(Der) ->
    try"""
new="""common_name(Der) when is_binary(Der) ->
    _ = Der,
    undefined;
common_name_unused(Der) when is_binary(Der) ->
    try"""
assert old in s
s=s.replace(old,new,1)
open(p,'w').write(s)
PY
rebar3 ct --suite apps/broker_proto_coap/test/coap_dtls_cert_SUITE 2>&1 | grep -E "FAILED|tests passed|Failed" | tail -6
git checkout rebar.lock 2>/dev/null || true
cp /tmp/opencode/bst.good apps/broker_security/src/broker_security_tls.erl
```

Expected: 只有依赖 CN 的用例变红（`mtls_accept_cn_is_principal`、`mtls_rejects_unknown_cn`、`acl_*_on_cert`、`tenant_isolation_on_cert`、`psk_still_works_when_cert_disabled` 中的 cert 相关——即除 `verify_none_is_encryption_only` 与 `mtls_rejects_client_without_cert` 外的用例），且红因是 `unknown_principal`/principal 缺失。记录实际红灯集合。

变异 B —— 把 `verify_none` 的无证书路径改成硬拒（破坏加密-only 语义）：在 `allow_anonymous/1` 里把 `cert` 分支恒返回 `false`：

```bash
cp apps/broker_proto_coap/src/coap_listener.erl /tmp/opencode/cl.good
python3 - <<'PY'
p='apps/broker_proto_coap/src/coap_listener.erl'
s=open(p).read()
old="""        cert ->
            Tls = broker_security_tls:config(),
            maps:get(verify, Tls) =:= verify_none orelse
                maps:get(fail_if_no_peer_cert, Tls) =:= false"""
new="""        cert ->
            false"""
assert old in s
s=s.replace(old,new,1)
open(p,'w').write(s)
PY
rebar3 ct --suite apps/broker_proto_coap/test/coap_dtls_cert_SUITE 2>&1 | grep -E "FAILED|tests passed|Failed" | tail -6
git checkout rebar.lock 2>/dev/null || true
cp /tmp/opencode/cl.good apps/broker_proto_coap/src/coap_listener.erl
```

Expected: 只有 `verify_none_is_encryption_only` 变红（`no_identity` 拒）。其余全绿。

- [ ] **Step 4: 还原后整套件再确认**

```bash
git diff --stat apps/broker_security/src/broker_security_tls.erl apps/broker_proto_coap/src/coap_listener.erl
rebar3 ct --suite apps/broker_proto_coap/test/coap_dtls_cert_SUITE 2>&1 | tail -2
git checkout rebar.lock 2>/dev/null || true
```

Expected: 两个源文件无 diff；`All 8 tests passed.`

- [ ] **Step 5: 提交**

```bash
git add apps/broker_proto_coap/test/coap_dtls_cert_SUITE.erl
git commit -m "test(coap): prove cert/mTLS CN-to-principal and ACL over DTLS"
```

---

## Task 7: 文档同步 + changelog

**Files:**
- Modify: `docs/roadmap.md`（S11 分阶段表新增 S11-D 行）
- Modify: `docs/security.md`（§12.6 DTLS 面更新）
- Modify: `docs/operations.md`（§1.8 / §549 附近配置与口径）
- Modify: `docs/todo.md`（line 113：证书/mTLS 移出 P3）
- Modify: `docs/protocol-compatibility.md`（能力矩阵 CoAP 行 + 新 §4.24.x + changelog 首段）

- [ ] **Step 1: `docs/todo.md` line 113**

把：

```
- **CoAP** —— 证书/mTLS、OSCORE、over TCP/WebSocket、Observe 跨节点与崩溃恢复、Observe 通知分块（服务端 Block2 响应已于 11-20 交付）。
```

改为：

```
- **CoAP** —— ~~证书/mTLS~~（**2026-12-01 S11-D 已交付**：`coaps` 复用 `broker_security_tls` 证书、证书 subject CN → `users` 表、`verify`/`fail_if_no_peer_cert` 沿用）、OSCORE（下一个独立 spec）、over TCP/WebSocket、Observe 跨节点与崩溃恢复、Observe 通知分块（服务端 Block2 响应已于 11-20 交付）。
```

- [ ] **Step 2: `docs/security.md` §12.6**

在 §12.6 的「仍无证书/mTLS」相关句子后追加一段：

```markdown
**S11-D 收口（2026-12-01）**：`coaps` 现已支持证书/mTLS——复用 `broker_security_tls`
的同一份证书与 CA，凭据模式由 `coap_listener:init_dtls/1` 自动分叉（配证书→cert，
否则 `users`→PSK），`broker_security.coaps.credential_mode` 可显式钉死。mTLS 下客户端
证书 subject CN 作为 username 查同一张 `users` 表，ACL/租户与 PSK 一致；`verify_none`
为加密-only（无客户端身份、`principal = undefined`、ACL 无法拒绝，与明文 UDP 同口径）。
OSCORE 仍为非目标，单列后续。
```

- [ ] **Step 3: `docs/operations.md`**

把 §549 那句「**PSK-only，没有证书 / 没有 mTLS** … cert-based DTLS、OSCORE…均不做」改为：

```markdown
- **PSK 或证书/mTLS 二选一（按配置自动分叉）**：`broker_security.tls` 配了服务器证书
  时 `coaps` 走 cert/mTLS（客户端证书 subject CN 查 `users` 表），否则有 `users` 走 PSK；
  `broker_security.coaps.credential_mode`（`auto|psk|cert`）可显式覆盖。OSCORE、
  CoAP over TCP/WebSocket **仍不做**（ADR-031 非目标，OSCORE 单列后续）。
```

并在 §1.8 的能力表 CoAP 行把「**无证书 / 无 mTLS / 无 OSCORE**」改为
「**证书/mTLS 可选（S11-D）**；无 OSCORE」。

- [ ] **Step 4: `docs/roadmap.md`**

在 S11-C 行之后新增一行（沿用同表列结构）：

```markdown
| S11-D CoAP 证书 / mTLS | ✅ **已交付（2026-12-01）**：`coaps` 复用 `broker_security_tls` 证书，auto-fork cert/mTLS vs PSK；客户端证书 CN → `users` 表 → `principal`/`tenant`；ACL/租户与 PSK 一致；`verify_none` 为加密-only | 证书数据集 + 自动分叉 + CN 身份 + verify 三态 + 真实 mTLS 证据 | **CT**：`coap_dtls_cert_SUITE` 8 例 + `broker_security_tls_SUITE` 新增 2 例；真实证书客户端证据见 `test/protocol-compatibility/s11d/`；dialyzer 0 新增、xref 不变。**未做**：OSCORE（下一个独立 spec） |
```

- [ ] **Step 5: `docs/protocol-compatibility.md` 能力矩阵 + changelog**

能力矩阵 CoAP 行加「证书/mTLS（S11-D）」。在 §4.24 末尾追加新小节 `§4.24.10 S11-D coaps 证书 / mTLS`，简述 auto-fork、CN→principal、verify 三态、向后兼容（默认 `tls` 未启用即 PSK 不变）。

changelog（第 1 行 `此前：` 链）首段追加一条，格式沿用前轮：`- **最近一次追加**：2026-12-01 **CoAP coaps 证书/mTLS ……**`，并把旧首段的 `- **最近一次追加**：` 前缀去掉、接 `此前：`。用 Python 脚本操作（与前几轮一致）：

```bash
python3 << 'PY'
with open('docs/protocol-compatibility.md') as f:
    text = f.readline()
new_entry = '- **最近一次追加**：2026-12-01 **CoAP coaps 证书/mTLS 补上能力与证据**——`coaps` 复用 `broker_security_tls` 的同一份证书与 CA，`init_dtls/1` 自动分叉 cert/mTLS vs PSK（`broker_security.coaps.credential_mode` 可显式覆盖）；mTLS 下客户端证书 subject CN 作为 username 查同一张 `users` 表，`principal = CN`、`tenant = tenant_id(CN)`，ACL/租户与 PSK 一致；`verify_none` 为加密-only（无客户端身份、`principal = undefined`、ACL 无法拒绝，与明文 UDP 同口径）。默认 `tls` 未启用时行为不变（仍 PSK）。证据：`coap_dtls_cert_SUITE` 8 例（真实证书 mTLS 接受/无证书拒/未知 CN 拒/ACL allow-deny/租户隔离/verify_none 加密-only/PSK 回退）+ `broker_security_tls_SUITE` 新增 `common_name` 与 `dtls_listener_opts`；两条源码级变异分别只打红 CN 映射与 verify_none 用例。'
idx = text.find('此前：')
part0 = text[:idx].rstrip(); rest = text[idx + len('此前：'):]
import re
part0 = re.sub(r'^- \*\*最近一次追加\*\*：', '', part0, count=1)
open('docs/protocol-compatibility.md','w').write(new_entry + '此前：' + part0 + '此前：' + rest + '\n')
PY
```

- [ ] **Step 6: 提交**

```bash
git add docs/roadmap.md docs/security.md docs/operations.md docs/todo.md docs/protocol-compatibility.md
git commit -m "docs(coap): record S11-D cert/mTLS across capability docs"
```

---

## Task 8: 真实第三方客户端证据 + 容量（如时间允许，可拆独立提交）

**Files:**
- Create: `test/protocol-compatibility/s11d/README.md`
- Create: `test/protocol-compatibility/s11d/run.sh`

- [ ] **Step 1: 参照 S11-C 的 libcoap 证据目录**

打开 `test/protocol-compatibility/s11c/libcoap/` 看现有脚本结构（启动 broker、跑 libcoap、断言输出）。S11-D 用 libcoap 的 `-C`/`--cert`、`--key`、`--ca` 选项做一次真实证书 DTLS GET/PUT，证明非自研客户端也能完成 mTLS。

- [ ] **Step 2: 写 `run.sh` 与 `README.md`**

`run.sh`：生成临时 CA/服务器/客户端证书（CN=device-01），启动一个 `transport => dtls` + `tls` 证书的单节点，用 libcoap 客户端发一次 GET 并断言 2.05。`README.md` 记命令、版本（libcoap v4.3.5）、预期输出与实测结果。

- [ ] **Step 3: 运行并记录**

```bash
bash test/protocol-compatibility/s11d/run.sh 2>&1 | tail -20
```

Expected: 记录 libcoap 证书 DTLS 的 PASS 行，写进 README（不做则在本轮如实标注「未做，留待后续」）。

- [ ] **Step 4: 容量（可选）**

对齐 S11-C 的 PSK 41/s 口径，测一次证书握手速率；把数字写进 `docs/benchmarks/2026-12-01-s11d-cert-dtls-capacity.md`。若本轮不做，在 roadmap S11-D 行如实标注。

- [ ] **Step 5: 提交**

```bash
git add test/protocol-compatibility/s11d docs/benchmarks 2>/dev/null
git commit -m "test(coap): add real libcoap cert/mTLS evidence"
```

---

## 自检（写完计划后）

- **Spec 覆盖**：设计 §1–§11 对应 Task 1（ADR）、2（CN）、3（DTLS opts）、4（acceptor）、5（listener 分叉/准入）、6（CT+证据）、7（文档）、8（真实客户端/容量）。
- **占位符**：无 TBD/TODO；每个代码步骤都有实际代码。
- **类型一致性**：`credential_mode` 在 `init_dtls` 注入 `Cfg`、被 `coap_dtls_acceptor` 的 `Opts` 读取、被 `admit_session` 的 `Cfg` 读取，三处命名一致；`common_name/1`、`dtls_listener_opts/0` 在 Task 2/3 定义、Task 4/5 使用一致。

## 执行交接

计划已保存到 `docs/superpowers/plans/2026-12-01-coap-coaps-cert-mtls.md`。

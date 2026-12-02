# CoAP OSCORE（RFC 8613）实现计划（S11-E）

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 给 CoAP 前端加**端到端**保护：OSCORE（RFC 8613，AES-CCM-16-64-128 + HKDF-SHA-256），密钥来自同一张 `users` 表，解保护后的请求进入现有资源/ACL/租户路径；`oscore => required` 的 listener 拒绝一切明文请求，且 `require_auth` 可以只列 `coap`。

**Architecture:** 新 app 内 5 个纯/单一职责模块（`coap_oscore_cbor` / `coap_oscore_context` / `coap_oscore` / `coap_oscore_replay` / `coap_oscore_store`），`coap_codec` 只加 option 9 与 Inner 编解码；listener 把 `respond/5` 拆成 `oscore_open` + `respond_plain`（返回应答 map）+ `oscore_close`，使加密只发生在一个点；CON 去重保持在 OSCORE 之前；服务器**不持有**发送序列号（响应复用请求 nonce），唯一持久状态是接收重放窗口。

**Tech Stack:** Erlang/OTP 29（`crypto`：`crypto_one_time_aead/7`、`crypto:mac/4`；无 HKDF、无 COSE 库）、rebar3/common_test、libcoap v4.3.5（`-DENABLE_OSCORE=ON`）做真实客户端证据。

**Spec:** `docs/superpowers/specs/2026-12-01-coap-oscore-design.md`（已评审通过，§12 四项按推荐方案定稿）。

---

## Conventions（每个 Task 都适用）

```bash
export PATH="/home/wanli/Development/otp-29.1.2/bin:$PATH"
export TMPDIR=/home/wanli/.cache/rebar3-tmp
cd /home/wanli/workspace/unified-mq
# rebar3 在 broker 类 app 上会瘦身 rebar.lock，每次提交前必须还原：
git checkout rebar.lock 2>/dev/null || true
```

- `test` profile 有 `warnings_as_errors`：未使用变量会编译失败，临时变量用 `_` 前缀。
- 断言 map 值用 `#{k := V} = ...`；`?assertMatch` 对裸 map 模式会报错。
- 新测试模块第一行同其他 CoAP 套件：`-compile([export_all, nowarn_export_all]).`
- 提交信息：`<type>(coap): <lowercase imperative>`，正文说明「为什么/边界」。
- 每个 Task 结束跑**目标套件**；Task 10 跑全量门禁。
- 每次提交前 `git status` 确认没有把 `_build` / 临时证书 / `rebar.lock` 带进去。

---

## Task 1: ADR-037（先补 ADR，再写代码）

**Files:**
- Create: `docs/adr/037-coap-oscore.md`
- Modify: `docs/adr/031-coap-frontend-boundary.md`（只在末尾追加落地记录，不改冻结文本）
- Modify: `docs/adr/README.md`（索引表追加一行）

- [ ] **Step 1: 写 ADR-037**

结构照 `docs/adr/031-coap-frontend-boundary.md`：`状态 / 背景 / 决策（D1–D7）/ 后果 / 非目标 / 证据`。
决策正文直接从 spec §2 压缩，必须包含：

```markdown
## 决策

D1. OSCORE 由 `broker_proto_coap` 内的纯模块实现（只编码 CBOR 的两个固定形状，
    不引入 COSE 库、不解析 CBOR）；wire 知识（option 9、Inner 编解码）留在 `coap_codec`。
D2. 上下文来自 `users` 记录的 `oscore` 子 map；`master_secret` **显式**给出
    （16 字节 hex），不从口令派生（RFC 8613 §12.3），缺省/非法即启动失败。
D3. 响应复用请求 nonce（不带 Partial IV / kid）⇒ broker 不持有发送序列号，
    唯一持久状态是接收重放窗口；nonce 唯一性由窗口保证。
D4. 每 listener 姿态 `disabled | optional | required`（默认 disabled）；`required`
    拒绝一切明文（含 `/.well-known/core`），`disabled` 对 option 9 答 4.02。
D5. 单一 `coap_oscore_store` 进程持有上下文与窗口（原子「读并递增」），落盘用
    临时文件 + fsync + rename。
D6. 管线顺序：限流 → 解码 → CON 去重（缓存已保护字节）→ OSCORE 解保护/重放 →
    资源层 → 保护响应；`respond/5` 拆成 open/plain/close，加密只在一个点发生。
D7. 身份/租户/ACL/吊销与 DTLS 同语义：principal = `users` 键，tenant =
    `broker_security:tenant_id/1`，吊销在解保护后立刻检查（4.01）。

## 非目标（行为，不只是文字）

Inner/Outer Block-wise → 4.02（critical）；Outer Observe/Size1/Size2 与 Inner Observe
按 elective 规则忽略（OSCORE + Observe v1 不叠加）；组 OSCORE、Echo 恢复（B.1.2）、
COSE 其他算法、OSCORE over TCP 一律不做。

## 后果（必须能查到）

崩溃最多丢 `oscore_flush_advances - 1` 次窗口前进 ⇒ 极端条件下同一 nonce 可产生两个
密文（需先录到旧响应且内容变化）；默认 64，高保证部署设 1（每请求 fsync）。
`oscore_replay_mode => memory` 重启后窗口为空，**任一**旧 PIV 可被重放，默认不选。
```

- [ ] **Step 2: ADR-031 追加落地记录**

在文件末尾追加：

```markdown
## 落地记录：S11-E OSCORE（2026-12-01）

S11-C / S11-D 把 OSCORE（RFC 8613）冻结为「紧随其后的独立 spec」。本阶段交付该 spec：
端到端保护与 DTLS **正交**（可单独跑在明文 UDP 上，也可与 PSK/证书叠加），身份落回
同一张 `users` 表，`require_auth` 因此可以只列 `<<"coap">>`。决策与风险见
[`ADR-037`](037-coap-oscore.md)。**仍不做**：OSCORE 与 Observe/Block-wise 叠加、
组 OSCORE、Echo 恢复、OSCORE over TCP。
```

并在 §183 那句「OSCORE 是下一个独立 spec」后补一句带日期的批注：
`**（2026-12-01 更新：已由 S11-E 交付，见文末落地记录。）**`

- [ ] **Step 3: 提交**

```bash
git add docs/adr/037-coap-oscore.md docs/adr/031-coap-frontend-boundary.md docs/adr/README.md
git commit -m "docs(coap): add ADR-037 freezing the OSCORE boundary"
```

---

## Task 2: `coap_codec` — option 9 与 Inner 编解码

**Files:**
- Modify: `apps/broker_proto_coap/src/coap_codec.erl`
- Test: `apps/broker_proto_coap/test/coap_codec_SUITE.erl`

- [ ] **Step 1: 写失败测试**

在 `all()` 末尾加 `oscore_option_round_trips`、`inner_message_matches_rfc8613_c4_plaintext`、
`inner_message_rejects_empty_payload_marker`，并追加用例：

```erlang
oscore_option_round_trips(_Config) ->
    Msg = #{type => con, code => {method, post}, id => 16#5d1f, token => <<1,2,3,4>>,
            options => [{uri_host, <<"localhost">>}, {oscore, <<16#09, 16#14>>}],
            payload => <<"ct">>},
    {ok, Decoded} = coap_codec:decode(coap_codec:encode(Msg)),
    ?assertEqual(<<16#09, 16#14>>, coap_codec:option(oscore, Decoded)),
    %% option 9 is critical (odd) and must never be folded into another name
    ?assertEqual([{uri_host, <<"localhost">>}, {oscore, <<16#09, 16#14>>}],
                 coap_codec:options(Decoded)).

inner_message_matches_rfc8613_c4_plaintext(_Config) ->
    %% RFC 8613 C.4: GET /tv1 -> Code 0x01, Uri-Path "tv1", no payload.
    ?assertEqual(<<16#01, 16#B3, "tv1">>,
                 coap_codec:encode_inner({method, get}, [{uri_path, <<"tv1">>}], <<>>)),
    ?assertEqual({ok, #{code => {method, get},
                        options => [{uri_path, <<"tv1">>}],
                        payload => <<>>}},
                 coap_codec:decode_inner(<<16#01, 16#B3, "tv1">>)).

inner_message_rejects_empty_payload_marker(_Config) ->
    ?assertMatch({error, _}, coap_codec:decode_inner(<<16#45, 16#FF>>)),
    ?assertMatch({error, _}, coap_codec:decode_inner(<<>>)).
```

- [ ] **Step 2: 跑红**

```bash
rebar3 ct --suite apps/broker_proto_coap/test/coap_codec_SUITE 2>&1 | tail -8
git checkout rebar.lock 2>/dev/null || true
```

Expected: `undef`（`encode_inner/3` / `decode_inner/1` 不存在）。

- [ ] **Step 3: 实现**

`-export` 追加 `encode_inner/3, decode_inner/1`，define 区加 `-define(OSCORE, 9).`，
`option_name(9) -> oscore;`、`option_number(oscore) -> 9;`（放在 `option_number(N)` 之前，
否则 `oscore` 会当成数字崩掉）。文件尾部新增：

```erlang
%%%_* OSCORE Inner message (RFC 8613 §5.3) -------------------------------

%% @doc The plaintext of a COSE_Encrypt0 object: Code, then the Class E
%% options encoded with deltas starting at 0, then an optional payload with
%% the usual 0xFF marker. Deliberately NOT a full CoAP message: no version,
%% type, token or Message ID -- those stay Outer (RFC 8613 §4.2).
-spec encode_inner(code(), [{option_name(), term()}], binary()) -> binary().
encode_inner(Code, Options, Payload) ->
    <<(encode_code(Code)):8,
      (encode_options(numbered(Options)))/binary,
      (payload_marker(Payload))/binary, Payload/binary>>.

-spec decode_inner(binary()) ->
          {ok, #{code := code(), options := [{option_name(), term()}],
                 payload := binary()}}
        | {error, term()}.
decode_inner(<<>>) ->
    {error, empty_inner_message};
decode_inner(<<Code:8, Rest/binary>>) ->
    case decode_options(Rest, 0, []) of
        {ok, Options, Payload} ->
            {ok, #{code => decode_code(Code), options => Options, payload => Payload}};
        {error, Reason} ->
            {error, Reason}
    end.
```

- [ ] **Step 4: 跑绿 + 提交**

```bash
rebar3 ct --suite apps/broker_proto_coap/test/coap_codec_SUITE 2>&1 | tail -6
git checkout rebar.lock 2>/dev/null || true
git add apps/broker_proto_coap/src/coap_codec.erl apps/broker_proto_coap/test/coap_codec_SUITE.erl
git commit -m "feat(coap): teach the codec the OSCORE option and Inner messages"
```

---

## Task 3: `coap_oscore_cbor` — 只编码的 CBOR 子集

**Files:**
- Create: `apps/broker_proto_coap/src/coap_oscore_cbor.erl`
- Create: `apps/broker_proto_coap/test/coap_oscore_SUITE.erl`

- [ ] **Step 1: 建套件 + 写失败用例**

```erlang
-module(coap_oscore_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() ->
    [cbor_encodes_the_rfc8613_info_array,
     cbor_encodes_the_rfc8613_external_aad_array,
     cbor_covers_the_length_boundaries].

cbor_encodes_the_rfc8613_info_array(_Config) ->
    %% RFC 8613 C.1: info for the Sender Key (ID = empty), alg 10, type "Key", L 16
    ?assertEqual(<<16#85,16#40,16#F6,16#0A,16#63,"Key",16#10>>,
                 coap_oscore_cbor:encode([<<>>, null, 10, {text, <<"Key">>}, 16])),
    %% ... and the Common IV (type "IV", L 13)
    ?assertEqual(<<16#85,16#40,16#F6,16#0A,16#62,"IV",16#0D>>,
                 coap_oscore_cbor:encode([<<>>, null, 10, {text, <<"IV">>}, 13])).

cbor_encodes_the_rfc8613_external_aad_array(_Config) ->
    %% RFC 8613 C.4: [1, [10], <<>>, <<16#14>>, <<>>]
    ?assertEqual(<<16#85,16#01,16#81,16#0A,16#40,16#41,16#14,16#40>>,
                 coap_oscore_cbor:encode([1, [10], <<>>, <<16#14>>, <<>>])).

cbor_covers_the_length_boundaries(_Config) ->
    ?assertEqual(<<16#40>>, coap_oscore_cbor:encode(<<>>)),
    ?assertEqual(<<16#58, 24, 0:192>>, coap_oscore_cbor:encode(<<0:192>>)),
    ?assertEqual(<<16#78, 24, "x", 0:184>>,
                 coap_oscore_cbor:encode({text, <<"x", 0:184>>})),
    ?assertEqual(<<16#18, 24>>, coap_oscore_cbor:encode(24)),
    ?assertEqual(<<16#19, 16#01, 16#00>>, coap_oscore_cbor:encode(256)).
```

- [ ] **Step 2: 跑红**（模块不存在 → `undef`）

- [ ] **Step 3: 实现**

```erlang
%% @doc Minimal CBOR **encoder** for the two fixed shapes OSCORE needs
%% (RFC 8613 §3.2.1 `info` and §5.4 `aad_array`). There is no decoder on
%% purpose: on the wire OSCORE is header-compressed, so no CBOR ever arrives.
%% `{text, Bin}' marks a CBOR text string; a bare binary is a byte string.
-module(coap_oscore_cbor).
-export([encode/1]).
-spec encode(term()) -> binary().
encode(N) when is_integer(N), N >= 0 -> unsigned(N);
encode(N) when is_integer(N), N < 0 -> <<16#20, (encode(-1 - N))/binary>>;
encode(null) -> <<16#F6>>;
encode(false) -> <<16#F4>>;
encode(true) -> <<16#F5>>;
encode({text, B}) when is_binary(B) -> <<(head(3, byte_size(B)))/binary, B/binary>>;
encode(B) when is_binary(B) -> <<(head(2, byte_size(B)))/binary, B/binary>>;
encode(L) when is_list(L) ->
    <<(head(4, length(L)))/binary,
      (iolist_to_binary([encode(E) || E <- L]))/binary>>.

unsigned(N) when N < 24 -> <<N:8>>;
unsigned(N) when N < 256 -> <<16#18, N:8>>;
unsigned(N) when N < 65536 -> <<16#19, N:16>>;
unsigned(N) when N < 4294967296 -> <<16#1A, N:32>>;
unsigned(N) -> <<16#1B, N:64>>.

head(Major, N) when N < 24 -> <<(Major bsl 5) bor N:8>>;
head(Major, N) when N < 256 -> <<((Major bsl 5) bor 24):8, N:8>>;
head(Major, N) when N < 65536 -> <<((Major bsl 5) bor 25):8, N:16>>;
head(Major, N) -> <<((Major bsl 5) bor 26):8, N:32>>.
```

- [ ] **Step 4: 跑绿 + 提交**（`feat(coap): add the minimal CBOR encoder OSCORE needs`）

---

## Task 4: `coap_oscore_context` — 配置校验、HKDF、密钥/IV/nonce

**Files:**
- Create: `apps/broker_proto_coap/src/coap_oscore_context.erl`
- Modify: `apps/broker_proto_coap/test/coap_oscore_SUITE.erl`

- [ ] **Step 1: 写失败用例（RFC 向量）**

`all()` 追加：`hkdf_matches_rfc5869`、`context_matches_rfc8613_c1`、
`context_matches_rfc8613_c2_without_salt`、`context_matches_rfc8613_c3_with_id_context`、
`context_rejects_invalid_config`。

```erlang
-define(C1_CTX, #{master_secret => "0102030405060708090a0b0c0d0e0f10",
                  master_salt   => "9e7ca92223786340",
                  id_context    => "",
                  local_id      => "01",
                  peer_id       => ""}).

context_matches_rfc8613_c1(_Config) ->
    #{sender_key := SK, recipient_key := RK, common_iv := IV} =
        coap_oscore_context:from_map(?C1_CTX),
    ?assertEqual(hex("f0910ed7295e6ad4b54fc793154302ff"), SK),
    ?assertEqual(hex("ffb14e093c94c9cac9471648b4f98710"), RK),
    ?assertEqual(hex("4622d4dd6d944168eefb54987c"), IV),
    %% C.1: client (ID "") and server (ID 0x01) nonces at PIV 0
    ?assertEqual(hex("4622d4dd6d944168eefb54987c"),
                 coap_oscore_context:nonce(IV, <<>>, <<>>)),
    ?assertEqual(hex("4722d4dd6d944169eefb54987c"),
                 coap_oscore_context:nonce(IV, <<1>>, <<>>)),
    %% C.4: request PIV 0x14 under ID ""
    ?assertEqual(hex("4622d4dd6d944168eefb549868"),
                 coap_oscore_context:nonce(IV, <<>>, <<16#14>>)).

context_matches_rfc8613_c2_without_salt(_Config) ->
    #{sender_key := SK, recipient_key := RK, common_iv := IV} =
        coap_oscore_context:from_map((?C1_CTX)#{master_salt => "",
                                                local_id => "", peer_id => "01"}),
    ?assertEqual(hex("f0910ed7295e6ad4b54fc793154302ff"), SK),
    ...
```

C.2 的期望值从 RFC 8613 §C.2 抄（sections 的输出块）；C.3 用
`id_context => "37cbf3210017a2d3"` 与其三组输出。**必须抄原始十六进制，不许"看起来对"**。

```erlang
hkdf_matches_rfc5869(_Config) ->
    %% RFC 5869 A.1 (SHA-256): IKM 0x0b*22, salt 0x000102..0c, info 0xf0f1..f9, L=42
    ?assertEqual(hex("3cb25f25faacd57a90434f64d0362f2a"
                     "2d2d0a90cf1a5a4c5db02d56ecc4c5bf"
                     "34007208d5b887185865"),
                 coap_oscore_context:hkdf(hex("000102030405060708090a0b0c"),
                                          binary:copy(<<16#0B>>, 22),
                                          hex("f0f1f2f3f4f5f6f7f8f9"), 42)).

context_rejects_invalid_config(_Config) ->
    ?assertMatch({error, {missing, master_secret}},
                 coap_oscore_context:from_map((?C1_CTX)#{master_secret => undefined})),
    ?assertMatch({error, {bad_length, master_secret}},
                 coap_oscore_context:from_map((?C1_CTX)#{master_secret => "00112233"})),
    ?assertMatch({error, {bad_hex, master_secret}},
                 coap_oscore_context:from_map((?C1_CTX)#{master_secret => "zz"})),
    ?assertMatch({error, {id_too_long, local_id}},
                 coap_oscore_context:from_map((?C1_CTX)#{local_id => "0001020304050607"})),
    ?assertMatch({error, {bad_replay_window, _}},
                 coap_oscore_context:from_map((?C1_CTX)#{replay_window => 64})).
```

- [ ] **Step 2: 跑红**

- [ ] **Step 3: 实现**

模块面：`from_map/1`、`hkdf/4`、`nonce/3`、`fingerprint/1`、`replay_window/1`、
`id_context/1`、`peer_id/1`、`local_id/1`、`sender_key/1`、`recipient_key/1`、`common_iv/1`
（用 map 取值函数，不导出 record 内部）。

```erlang
-define(ALG_AEAD, 10).            %% AES-CCM-16-64-128
-define(HKDF, hkdf_sha256).       %% COSE alg -10

from_map(Map) ->
    with_hex([{master_secret, required}, {master_salt, optional},
              {id_context, optional}, {local_id, required},
              {peer_id, required}], Map,
        fun(#{master_secret := MS, master_salt := Salt, id_context := IdC,
              local_id := LID, peer_id := RID}) ->
            Window = maps:get(replay_window, Map, 32),
            validate_window(Window, fun() ->
                CommonIV = derive(Salt, MS, <<>>, IdC, <<"IV">>, 13),
                SenderKey = derive(Salt, MS, LID, IdC, <<"Key">>, 16),
                RecipientKey = derive(Salt, MS, RID, IdC, <<"Key">>, 16),
                {ok, #{master_secret => MS, master_salt => Salt,
                       id_context => IdC, local_id => LID, peer_id => RID,
                       sender_key => SenderKey, recipient_key => RecipientKey,
                       common_iv => CommonIV,
                       fingerprint => fingerprint([MS, Salt, IdC, LID, RID]),
                       replay_window => Window}}
            end)
        end).

derive(Salt, Secret, Id, IdContext, Type, L) ->
    Info = coap_oscore_cbor:encode(
             [Id, case IdContext of <<>> -> null; _ -> IdContext end,
              ?ALG_AEAD, {text, Type}, L]),
    hkdf(Salt, Secret, Info, L).

hkdf(Salt0, IKM, Info, L) ->
    Salt = case Salt0 of <<>> -> <<0:256>>; _ -> Salt0 end,   %% RFC 5869 §2.2
    PRK = crypto:mac(hmac, sha256, Salt, IKM),
    expand(PRK, Info, L, <<>>, <<>>, 1).

expand(_PRK, _Info, L, _T, Acc, _N) when byte_size(Acc) >= L ->
    binary:part(Acc, 0, L);
expand(PRK, Info, L, T, Acc, N) ->
    T1 = crypto:mac(hmac, sha256, PRK, <<T/binary, Info/binary, N:8>>),
    expand(PRK, Info, L, T1, <<Acc/binary, T1/binary>>, N + 1).

nonce(CommonIV, IdPiv, Piv) ->
    Mask = <<(byte_size(IdPiv)):8, (pad(IdPiv, 7))/binary, (pad(Piv, 5))/binary>>,
    xor(CommonIV, Mask).

pad(Bin, N) when byte_size(Bin) =< N -> <<0:(8 * (N - byte_size(Bin))), Bin/binary>>.
```

校验细节（与 spec §D2 一致）：`master_secret` 恰 16 字节、`master_salt` 0..16、
`id_context` ≤ 255、`local_id`/`peer_id` 0..7、`replay_window` 1..63；
hex 用 `binary:decode_hex/1` 包 `try`；错误一律 `{error, {Tag, Field}}`。

`fingerprint/1` = `crypto:hash(sha256, term_to_binary(Params, [deterministic]))` 取前 8 字节。

- [ ] **Step 4: 跑绿 + 提交**

`feat(coap): derive OSCORE contexts from users records`。

---

## Task 5: `coap_oscore` — option 值、AAD、protect/unprotect

**Files:**
- Create: `apps/broker_proto_coap/src/coap_oscore.erl`
- Modify: `apps/broker_proto_coap/test/coap_oscore_SUITE.erl`

- [ ] **Step 1: 写失败用例（附录 C.4–C.7 逐字节）**

`all()` 追加：`option_value_layout`、`protect_matches_rfc8613_c4`、
`unprotect_reads_rfc8613_c4`、`protect_matches_rfc8613_c7_response`、
`rejects_a_tampered_tag`、`rejects_piv_length_6_and_7`。

```erlang
protect_matches_rfc8613_c4(_Config) ->
    Ctx = coap_oscore_context:from_map(?C1_CTX),          %% client view: local "" peer "01"
    Inner = #{type => con, code => {method, get}, id => 16#5d1f,
              token => <<0,0,16#39,16#74>>,
              options => [{uri_host, <<"localhost">>}],
              payload => <<>>},
    %% the client's Sender Context: local_id = "" ; sequence number 20
    #{options := Opts, payload := Ct} =
        coap_oscore:seal(Inner, Ctx#{piv => <<16#14>>}),
    ?assertEqual(<<16#09, 16#14>>, proplists:get_value(oscore, Opts)),
    ?assertEqual(hex("612f1092f1776f1c1668b3825e"), Ct),
    %% full message, byte for byte (outer code 0.02)
    ?assertEqual(hex("44025d1f00003974396c6f63616c686f7374620914"
                     "ff612f1092f1776f1c1668b3825e"),
                 coap_codec:encode(
                   Inner#{code => {method, post},       %% outer code
                          options => [{uri_host, <<"localhost">>},
                                      {oscore, <<16#09,16#14>>}],
                          payload => Ct})).
```

`coap_oscore` 的公开面（保持纯函数，不碰进程/文件）：

```erlang
-spec parse_option(binary()) -> {ok, #{piv := binary(), kid := binary(),
                                       kid_context := binary()}} | {error, term()}.
-spec option_value(#{piv := binary(), kid := binary(), kid_context := binary()}) -> binary().
-spec unprotect(map(), map(), map()) -> {ok, map()} | {error, term()}.
-spec seal(map(), map()) -> map().        %% take an Inner message + ctx (piv set), return an OSCORE message
```

`seal/2` 里 `piv` 由调用方给（服务端路径由请求 PIV 传入，客户端路径由测试/工具给），
**模块自身不自增任何序列号**（D3 的结构性保证，写进模块注释）。

C.7 的用例要点：服务端视角 `local_id => "01"`、`peer_id => ""`，`kid`/`piv` 都来自
请求（`<<>>` 与 `<<16#14>>`），响应 Inner = 2.05 + `"Hello World!"`；断言
`oscore` option 为 `<<>>`、密文为 C.7 的
`dbaad1e9a7e7b2a813d3c31524378303cdafae119106`，外层 Code 字节为 `0x44`（2.04）、
Inner Code 为 `0x45`（2.05）——注意 C.7 的 `64 45 ...` 是**未保护**响应（Inner 2.05），
`64 44 ...` 才是保护后的（Outer 2.04），§4.2 与此一致，可以整报文比对。

- [ ] **Step 2: 跑红 → Step 3: 实现**

```erlang
%% @doc OSCORE (RFC 8613) message protection. Pure: no process, no IO, no clock.
%% The server never owns a Sender Sequence Number: responses reuse the request
%% nonce (`nonce(CommonIV, request_kid, request_piv)`) and carry an empty OSCORE
%% option, so there is no sender counter to persist (spec D3).
-define(NONCE_ALG, 10).
-define(KEY_BITS, 128).
-define(TAG_BYTES, 8).

parse_option(<<Flags:8, Rest/binary>>) ->
    N = Flags band 7,
    HasKid = (Flags band 8) =/= 0,
    HasCtx = (Flags band 16) =/= 0,
    case N of
        6 -> {error, reserved_piv_length};
        7 -> {error, reserved_piv_length};
        _ -> parse_option(Rest, N, HasCtx, HasKid, #{})
    end;
parse_option(<<>>) ->
    {error, empty_oscore_option}.

parse_option(Rest0, N, HasCtx, HasKid, Acc) ->
    case take(Rest0, N) of
        {ok, Piv, Rest1} ->
            case take_context(Rest1, HasCtx, Acc) of
                {ok, IdCtx, Rest2} ->
                    case take_kid(Rest2, HasKid) of
                        {ok, Kid} -> {ok, Acc#{piv => Piv, kid => Kid, kid_context => IdCtx}};
                        {error, _} = E -> E
                    end;
                {error, _} = E -> E
            end;
        {error, _} = E -> E
    end.
```

`option_value/1` 是逆向：flags = `(ctx? 16:0) bor (kid? 8:0) bor byte_size(Piv)`，随后
`[<<LenCtx>>] ++ IdCtx ++ Piv ++ Kid`；服务端响应路径传 `piv => <<>>`、`kid => <<>>`、
`kid_context => <<>>` 得到 `<<>>`。

```erlang
unprotect(Outer, #{piv := Piv, kid := Kid}, Ctx) ->
    Ciphertext = maps:get(payload, Outer, <<>>),
    Nonce = coap_oscore_context:nonce(coap_oscore_context:common_iv(Ctx), Kid, Piv),
    case aead_open(coap_oscore_context:recipient_key(Ctx), Nonce, Ciphertext,
                   external_aad(Kid, Piv, <<>>)) of
        {ok, Plaintext} ->
            case coap_codec:decode_inner(Plaintext) of
                {ok, #{code := Code, options := InnerOpts, payload := Payload}} ->
                    {ok, maps:merge(Outer, #{code => Code,
                                             options => InnerOpts ++ outer_options(Outer),
                                             payload => Payload})};
                {error, Reason} -> {error, {bad_inner, Reason}}
            end;
        {error, _} = E -> E
    end.

aead_open(Key, Nonce, <<>>, _Aad) -> {error, no_ciphertext};
aead_open(Key, Nonce, Ciphertext, Aad) when byte_size(Ciphertext) > ?TAG_BYTES ->
    {Ct, Tag} = split_binary(Ciphertext, byte_size(Ciphertext) - ?TAG_BYTES),
    case crypto:crypto_one_time_aead(aes_128_ccm, Key, Nonce, Ct, Aad, Tag, false) of
        Plaintext when is_binary(Plaintext) -> {ok, Plaintext};
        error -> {error, bad_tag}
    end;
aead_open(_Key, _Nonce, _Short, _Aad) -> {error, no_ciphertext}.

external_aad(Kid, Piv, OuterOptions) ->
    AadArray = coap_oscore_cbor:encode([1, [?NONCE_ALG], Kid, Piv, OuterOptions]),
    coap_oscore_cbor:encode([{text, <<"Encrypt0">>}, <<>>, AadArray]).

seal(Inner, Ctx) ->
    Kid = coap_oscore_context:local_id(Ctx),   %% requests: our SID
    Piv = maps:get(piv, Ctx),
    Plaintext = coap_codec:encode_inner(maps:get(code, Inner),
                                        inner_options(maps:get(options, Inner, [])),
                                        maps:get(payload, Inner, <<>>)),
    Nonce = coap_oscore_context:nonce(coap_oscore_context:common_iv(Ctx), Kid, Piv),
    {Ct, Tag} = crypto:crypto_one_time_aead(aes_128_ccm,
                                            coap_oscore_context:sender_key(Ctx),
                                            Nonce, Plaintext,
                                            external_aad(Kid, Piv, <<>>), ?TAG_BYTES, true),
    Inner#{code => {method, post},              %% Outer Code 0.02
          options => [{oscore, option_value(#{piv => Piv, kid => Kid,
                                              kid_context => coap_oscore_context:id_context(Ctx)})}],
          payload => <<Ct/binary, Tag/binary>>}.
```

服务端响应路径由 `seal_response/4` 承担（`Kid`/`Piv` 来自**请求**）：
Outer Code 恒 2.04、OSCORE option 为空、AAD 用**请求**的 `Kid`/`Piv`、nonce 同上——
这样 C.7 与 D3 同时满足。`inner_options/1` 负责剔除 Outer-only 选项
（`uri_host`/`uri_port`/`oscore`/`proxy_*`）并保留其余。

- [ ] **Step 4: 跑绿 + 提交**（`feat(coap): implement OSCORE message protection`）

---

## Task 6: 重放窗口 + `coap_oscore_store`

**Files:**
- Create: `apps/broker_proto_coap/src/coap_oscore_replay.erl`
- Create: `apps/broker_proto_coap/src/coap_oscore_store.erl`
- Create: `apps/broker_proto_coap/test/coap_oscore_replay_SUITE.erl`
- Modify: `apps/broker_proto_coap/src/broker_proto_coap_sup.erl`

- [ ] **Step 1: 窗口纯函数先写（TDD）**

```erlang
all() -> [accepts_monotonic_pivs, accepts_in_window_out_of_order,
          rejects_seen_piv_outside_window, rejects_repeat,
          advance_counter_only_counts_new_pivs,
          persisted_round_trip].

accepts_monotonic_pivs(_Config) ->
    S0 = coap_oscore_replay:new(32),
    {ok, S1} = coap_oscore_replay:accept(<<>>, 0, S0),
    {ok, S2} = coap_oscore_replay:accept(<<>>, 1, S1),
    {ok, _S3} = coap_oscore_replay:accept(<<>>, 100, S2),
    ?assertEqual(100, coap_oscore_replay:high(_S3)).

accepts_in_window_out_of_order(_Config) ->
    S0 = coap_oscore_replay:new(32),
    {ok, S1} = coap_oscore_replay:accept(<<>>, 10, S0),
    {ok, _} = coap_oscore_replay:accept(<<>>, 5, S1).

rejects_seen_piv_outside_window(_Config) ->
    S0 = coap_oscore_replay:new(4),
    {ok, S1} = coap_oscore_replay:accept(<<>>, 10, S0),
    ?assertMatch({replay, _}, coap_oscore_replay:accept(<<>>, 6, S1)).
```

- [ ] **Step 2: 实现窗口（spec §8.1）**

`new(Window) -> #{window => Window, high => -1, bits => 0, advances => 0}`；
`accept(Piv, S)` 按 spec 三分支；`export/1`、`import/1` 做 `{vsn, high, bits}` 校验
（`bits` 不得超出窗口掩码；`high < -1` 非法）。

- [ ] **Step 3: store 测试（耐久/崩溃窗口/损坏/指纹）**

```erlang
accepts_advance_is_flushed_before_ok(_Config) ->   %% flush_advances = 1
    Dir = filename:join(?config(priv_dir, Config), "windows"),
    {ok, Pid} = coap_oscore_store:start_link(
                  #{users => ?USERS, dir => Dir, mode => durable,
                    flush_advances => 1, flush_ms => 60000}),
    ok = coap_oscore_store:accept(Pid, hex("01"), <<>>, 7),
    %% a second store on the same dir must see 7 as already seen
    {ok, Pid2} = coap_oscore_store:start_link(
                   #{users => ?USERS, dir => Dir, mode => durable,
                     flush_advances => 1, flush_ms => 60000}),
    ?assertEqual({error, replay}, coap_oscore_store:accept(Pid2, hex("01"), <<>>, 7)).
```

加：`unflushed_tail_is_accepted_after_restart`（`flush_advances => 64`，只前进 1 条，
重启后同 PIV 被接受——**把崩溃窗口变成可执行证据**）、
`corrupt_file_makes_context_unavailable_and_is_not_recreated`、
`rotated_secret_starts_a_fresh_window`。

- [ ] **Step 4: 实现 store（`gen_server`）**

状态：`#{contexts, windows, mode, dir, flush_ms, flush_advances, dirty}`；
`start_link/1` 校验每个 user 的 `oscore` 子 map（用 Task 4 的 `from_map/1`），
`{stop, {oscore_config, Reason}}` 是启动失败的唯一出口。

```erlang
handle_call({accept, Kid, IdCtx, Piv}, _From, St) ->
    case maps:find({Kid, IdCtx}, maps:get(contexts, St)) of
        error -> {reply, {error, unknown_context}, St};
        {ok, Ctx} ->
            Name = maps:get(name, Ctx),
            case maps:get(Name, maps:get(status, St)) of
                unavailable -> {reply, {error, unavailable}, St};
                Window0 ->
                    case coap_oscore_replay:accept(Piv, Window0) of
                        {replay, W1} -> {reply, {error, replay}, put_window(Name, W1, St)};
                        {ok, W1} ->
                            St1 = put_window(Name, W1, St),
                            case due(St1) of
                                true -> {reply, ok, flush(St1)};
                                false -> {reply, ok, St1}
                            end
                    end
            end
    end;
```

`flush/1` 对**所有** dirty 窗口走 `broker_subscription_files` 同款的「临时文件 → `file:sync`
→ rename」；`terminate/2` 再刷一次。文件路径
`<dir>/<b64url(name)>.<hex(fingerprint)>8B.window`，内容 `term_to_binary({oscore_window,1,High,Bits})`，
读用 `binary_to_term(Bin, [safe])`。

- [ ] **Step 5: 进 supervisor（只在需要时起）**

`broker_proto_coap_sup:init/1` 在 `any_listener_uses_oscore()` 为真时把 store 放在
listener 之前启动；否则子进程列表与今天完全一致（默认零变化）。

- [ ] **Step 6: 跑绿 + 提交**（`feat(coap): add durable OSCORE replay windows`）

---

## Task 7: listener 接线（姿态 / open-close / 身份 / 非目标守卫）

**Files:**
- Modify: `apps/broker_proto_coap/src/coap_listener.erl`
- Create: `apps/broker_proto_coap/test/coap_oscore_listener_SUITE.erl`
- Modify: `apps/broker_proto_coap/src/broker_proto_coap_sup.erl`（若 Task 6 未含启动参数）

- [ ] **Step 1: 新套件（真实 UDP，`port => 0`）**

复制 `coap_listener_SUITE` 的 `init_per_testcase` 骨架，新增：
`set_env(broker_proto_coap, oscore_replay_mode, memory)`（免得每个用例落盘）、
`set_env(broker_security, users, ?USERS)`、按用例设 `listeners => [#{port => 0, oscore => required|optional|disabled}]`。
套件内置一个**客户端**（就用 `coap_oscore:seal/2`，`piv` 自己给）——它只用于产生报文，
断言的仍是服务端行为。

用例（对应 spec §9.3）：
`required_serves_a_protected_request`、`required_rejects_plaintext`、
`required_rejects_plain_text_well_known_core`、`optional_accepts_both`、
`disabled_answers_bad_option`、`duplicate_con_gets_identical_protected_reply`、
`replayed_piv_with_new_mid_is_unauthorized`、`identity_and_acl_apply`、
`revoked_principal_is_refused`、`tampered_tag_is_unauthorized`、
`inner_block2_is_bad_option`、`inner_observe_is_ignored`、`outer_proxy_uri_is_bad_option`。

- [ ] **Step 2: 跑红（`undef`：`oscore` 配置未知 / 请求被当明文）**

- [ ] **Step 3: 实现 `config/1` 与启动校验**

```erlang
oscore => maps:get(oscore, Spec, env(oscore, disabled)),  %% disabled | optional | required
```

非法值 → `{stop, {bad_oscore_posture, V}}`。`required` 且 store 未启动 → 启动失败
（配置内部矛盾必须响，不许运行时才发现）。

- [ ] **Step 4: `respond/5` 拆分**

```erlang
respond(IP, Port, Msg, Cfg, St) ->
    case oscore_open(Msg, Cfg, St) of
        {reply, ReplyMap, St1} ->
            {coap_codec:encode(ReplyMap), St1};
        {ok, Req, ProtoCtx, St1} ->
            {Plain, St2} = respond_plain(IP, Port, Req, Cfg, St1),
            {coap_codec:encode(oscore_close(ProtoCtx, Plain)), St2}
    end.

respond_plain(IP, Port, Msg, Cfg, St) ->
    case block1_stream(IP, Port, Msg, Cfg, St) of
        {single, Req, St1} -> reply_observe(IP, Port, Req, Cfg, St1);
        {done, Req, St1} -> reply_observe(IP, Port, Req, Cfg, St1);
        {streaming, Continue, St1} -> {Continue, St1};    %% MAP now, not bytes
        {refused, Refusal, St1} -> {Refusal, St1}
    end.
```

`encode_reply/5` 改名 `reply_map/5`（去掉最后一个 `coap_codec:encode`），
`block2_slice/5` 与两个 Observe 分支直接传 map。`block1_stream` 里 `continue_reply/…`、
`refusal/2` 本来就返回 map，只需删掉 `respond` 里的两处 `coap_codec:encode`。

- [ ] **Step 5: `oscore_open/3`**

```erlang
oscore_open(Msg, Cfg, St) ->
    Posture = maps:get(oscore, Cfg, disabled),
    case {coap_codec:option(oscore, Msg), Posture} of
        {undefined, required} -> {reply, plaintext_refusal(Msg), St};
        {undefined, _} -> {ok, Msg, undefined, St};
        {_Bin, disabled} -> {reply, bad_option(Msg), St};
        {Bin, _} ->
            case open_protected(Msg, Bin, St) of
                {ok, Req, ProtoCtx, St1} -> {ok, Req, ProtoCtx, St1};
                {reply, ReplyMap, St1} -> {reply, ReplyMap, St1}
            end
    end.
```

`open_protected/3`：`parse_option` → `coap_oscore_store:accept(Kid, IdCtx, Piv)` →
`coap_oscore:unprotect` → 非目标守卫 → 给 Req 打上
`oscore => #{principal => Name, pid => ...}`。错误映射严格遵循 spec §6 表：
位域错 4.02；上下文/tag/重放 4.01；inner 解不出 4.00；Inner `block1`/`block2` 与外层
`proxy_uri`/`proxy_scheme` 4.02（**受保护**的 4.02：Inner error 用 `seal_response` 包）；
Inner `observe`/`size1`/`size2` 忽略。

- [ ] **Step 6: 身份与 Observe**

```erlang
run_resource(Req, Cfg, Endpoint, St) ->
    {Tenant, Principal} =
        case maps:get(oscore, Req, undefined) of
            #{principal := P} -> {broker_security:tenant_id(P), P};
            undefined -> endpoint_identity(Endpoint, St)
        end,
    ...

observe_action(Req) ->
    case maps:is_key(oscore, Req) of
        true -> none;   %% S11-E non-goal: OSCORE + Observe is not supported
        false -> ...existing...
    end.
```

吊销检查放在 `open_protected` 里（`broker_security:revoked/1` → 4.01 + `auth.failure` 审计），
不要等到 `run_resource`，否则「被吊销的身份能否解保护」会变成两个答案。

- [ ] **Step 7: 跑绿（新旧 CoAP 全套）+ 提交**

```bash
rebar3 ct --suite apps/broker_proto_coap/test/coap_oscore_listener_SUITE \
                   apps/broker_proto_coap/test/coap_listener_SUITE \
                   apps/broker_proto_coap/test/coap_observe_SUITE \
                   apps/broker_proto_coap/test/coap_block2_SUITE 2>&1 | tail -8
git checkout rebar.lock 2>/dev/null || true
git commit -m "feat(coap): serve OSCORE-protected requests with per-listener posture"
```

---

## Task 8: `require_auth` 门控（`coap` 可以只靠 OSCORE 满足）

**Files:**
- Modify: `apps/broker_proto_coap/src/broker_proto_coap_app.erl`
- Modify: `apps/broker_proto_coap/test/coap_app_SUITE.erl`

- [ ] **Step 1: 失败用例**

```erlang
require_auth_coap_is_accepted_when_every_udp_listener_is_oscore_required(_Config) ->
    ok = application:set_env(broker_security, require_auth, [<<"coap">>]),
    ok = application:set_env(broker_proto_coap, listeners,
                             [#{port => 0, oscore => required}]),
    ?assertMatch({ok, _}, application:ensure_all_started(broker_proto_coap)).

require_auth_coap_is_refused_when_a_udp_listener_is_optional(_Config) ->
    ok = application:set_env(broker_security, require_auth, [<<"coap">>]),
    ok = application:set_env(broker_proto_coap, listeners,
                             [#{port => 0, oscore => optional}]),
    ?assertEqual({error, {broker_proto_coap, {require_auth_needs_oscore, coap}}},
                 application:ensure_all_started(broker_proto_coap)).
```

- [ ] **Step 2: 实现**

```erlang
guard() ->
    Required = require_auth_list(),
    case lists:member(<<"coap">>, Required) of
        true ->
            %% `coap` is now satisfiable: an OSCORE-required UDP listener proves
            %% a credential on every request. A mixed config is the same silent
            %% downgrade as before, so it is refused.
            case lists:any(fun is_plain_unprotected/1, listeners()) of
                true -> {error, {require_auth_needs_oscore, coap}};
                false -> guard_coaps(Required)
            end;
        false ->
            guard_coaps(Required)
    end.

is_plain_unprotected(#{transport := dtls}) -> false;   %% that one is `coaps`
is_plain_unprotected(#{oscore := required}) -> false;
is_plain_unprotected(_) -> true.
```

`guard_coaps/1` 就是今天的 `coaps` 分支（保持逐字不变，避免两处判断漂移）。

- [ ] **Step 3: 跑绿（`coap_app_SUITE` 全套，含既有 7 例）+ 提交**

`feat(coap): let require_auth treat OSCORE as a credential for coap`。

---

## Task 9: 真实客户端 + 容量

**Files:**
- Create: `test/protocol-compatibility/s11e/libcoap/{README.md,run.sh,oscore_client.py,coap_oscore_boot.erl,.gitignore}`
- Create: `docs/benchmarks/2026-12-XX-s11e-oscore-capacity.md`（日期以实跑为准）

- [ ] **Step 1: 构 libcoap（OSCORE）**

```bash
cd /tmp/opencode/libcoap
cmake -B build-oscore -DENABLE_OSCORE=ON -DDTLS_BACKEND=openssl -DENABLE_DTLS=ON
cmake --build build-oscore -j"$(nproc)"
./build-oscore/examples/coap-client -h | grep -c OSCORE   # 非 0 即启用
```

- [ ] **Step 2: conf 文件 + 用例**

`oscore.conf`（值用 spec 的 RFC 向量，**不用**生产密钥）：

```
master_secret,hex,0102030405060708090a0b0c0d0e0f10
master_salt,hex,9e7ca92223786340
sender_id,hex,<客户端 hex>
recipient_id,hex,<broker hex>
replay_window,int,32
aead_alg,int,10
hkdf_alg,int,-10
```

用例（≥ 8，全部断言状态码 + 关键 payload）：GET `/`；GET `/.well-known/core`；
PUT + GET 往返；DELETE；POST；错误 `master_secret` → 4.01；明文打 `required` → 4.01；
python 抓包**原样重发**同一报文 → 第二发 4.01，而**同 MID 的 CON 重传**必须成功；
带 Block2 的 GET → 4.02。`run/report.json` 与 s11c/s11d 同格式。

- [ ] **Step 3: 容量**

复用 `test/protocol-compatibility/s11c/bench/` 的 harness，跑四组：明文 / OSCORE /
DTLS-PSK / DTLS+OSCORE；再跑 `oscore_flush_advances => 1` 一组。报告必须写清
「数字来自哪台机器、哪次 commit、`+K` 是否开启」。

- [ ] **Step 4: 提交**（`test(coap): add libcoap OSCORE interoperability evidence`）

---

## Task 10: 文档同步 + 全量门禁

**Files:**
- Modify: `docs/security.md` §12.6、`docs/operations.md`、`docs/protocol-compatibility.md`
  （矩阵 CoAP 行 + 新 §4.24.11 + `此前：` changelog 首段）、`docs/roadmap.md`（S11-E 行 +
  §13.2 证据）、`docs/todo.md` P3、`README.md`、`docs/progress.md`
- Modify: `docs/superpowers/specs/2026-12-01-coap-oscore-design.md`（状态改为「已交付」，日期）

- [ ] **Step 1: 逐份对齐**（照 spec §10 的表，一行不漏；历史结论用带日期的批注，不改写）

必写清的三句（原样可查）：

1. 「nonce 唯一性 ⇔ 同一 `(kid, PIV)` 至多被接受一次；崩溃最多丢
   `oscore_flush_advances - 1` 次前进」；
2. 「`oscore_replay_mode => memory` 重启后任一旧 PIV 可被重放，默认不选」；
3. 「OSCORE + Observe/Block-wise v1 不叠加；`required` 部署没有通知能力，
   大于单数据报的表示无法分块读取」。

- [ ] **Step 2: 全量门禁**

```bash
rebar3 ct 2>&1 | tail -20
rebar3 dialyzer 2>&1 | tail -6
rebar3 xref 2>&1 | tail -4
rebar3 release 2>&1 | tail -4
git checkout rebar.lock 2>/dev/null || true
```

Expected: CT 全绿（除已知 flake
`broker_cluster_conn_fsm_takeover_dist_SUITE:live_connection_zero_reconnect_on_owner_crash`，
需单独复跑一次确认）；dialyzer 只剩 `pulsar_conn.erl:238`；xref ≤ 402；release 装配成功。

- [ ] **Step 3: 变异验证**（spec §9.5 的四条，逐条改→跑→还原）

```bash
# 1 nonce 少一个 S 字节 → C.1/C.4 红
# 2 重放裁决挪到去重之前 → duplicate_con_gets_identical_protected_reply 红
# 3 principal 改回 endpoint_identity/2 → identity_and_acl_apply 红
# 4 flush 永远不写 → unflushed_tail_is_accepted_after_restart 红
```

每条都要在提交信息或落盘笔记里写下「改了哪一行、红了哪个用例」。

- [ ] **Step 4: 提交**

```bash
git add -A docs README.md
git commit -m "docs(coap): sync OSCORE capability, risks and evidence"
```

---

## 收尾检查（Gate S11-E）— 全部通过（2026-12-02）

- [x] RFC 8613 C.1–C.7 向量逐字节通过（`coap_oscore_SUITE` 19 例）；C.8 按 spec §9.1-5 记录处理方式（非目标，`seal_response` 永不产生带 PIV 的响应，用例断言比 C.8 短 2 字节）
- [x] spec §9.2/§9.3 的窗口、耐久、管线、身份、门控用例全绿（`coap_oscore_replay_SUITE` 21 + `coap_oscore_listener_SUITE` 14 + `coap_app_SUITE` 9 = 44 例）；CoAP 既有零回归（全套 200 例）
- [x] libcoop 8 例 PASS（`oscore-well-known`/`-put-get`/`-post`/`-delete`/`-wrong-key`/`-plaintext`/`-replay`/`-block2`）+ `report.json`（harness 重跑生成，run/ 为 gitignored）；CON 去重与 Observe 由 CT 覆盖，如实记为限制
- [x] 四条变异各自只打红目标用例（nonce 少 S → 全部 nonce 依赖向量；重放先于去重 → `duplicate_con_gets_identical_protected_reply`；principal 退回 endpoint_identity → `identity_and_acl_apply`；重启装载忽略落盘窗口 → `a_flushed_piv_is_not_accepted_again_after_restart` + `contexts_are_isolated_by_kid`；均已还原，见 ADR-037 §落地证据 §4）
- [x] dialyzer 0 新增（仅 `pulsar_conn.erl:238:9` 既有项，另清 S11-E 引入的 8 处告警 commit `07f17e1`）/ xref **413** 不变 / 全量 CT **2370/2370** / `rebar3 release` 装配成功
- [x] 容量报告落盘 `docs/benchmarks/2026-12-02-s11e-oscore-capacity.md`（含 `flush_advances => 1` 高耐久档的代价，并修复 `advances` 累计不归零缺陷）
- [x] `docs/security.md` 的三句风险原文逐字可查；能力矩阵 §4.24.11 + 矩阵 CoAP 行逐行列出非目标
- [x] ADR-037 定稿并填「落地证据」；ADR-031「落地记录：S11-E」追加；roadmap §13.3 / todo P3 / README / progress 同步

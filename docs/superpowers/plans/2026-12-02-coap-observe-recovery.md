# CoAP Observe 跨节点与崩溃恢复 实现计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 让 CoAP Observe 关系在 listener 重启 / 节点崩溃后自动恢复（单节点），并在多节点 + 外部 LB 下跨节点故障转移，客户端在 `Max-Age` 内无感续收通知。

**Architecture:** 一个持久化的观察注册表（`coap_observe_registry` 纯核心 + `coap_observe_store` 耐久存储，Phase 1 复用 `coap_oscore_store` 的 temp/fsync/rename 模式），`coap_listener` 作为「持有客户端 socket 的 active notifier」在启动时从注册表恢复观察并重新 attach 到持久化的订阅；CoAP 订阅从 `persist=false` 改 `persist=true`。Phase 2 把注册表复制到 ra 并依赖 ADR-034 的 `qos0_fanout` 做跨节点通知。

**Tech Stack:** Erlang/OTP 29、ra 3.2.0（Phase 2）、`broker_subscription`（持久化 + 复制）、Common Test、libcoap v4.3.5（真实证据）。

**依据 spec：** `docs/superpowers/specs/2026-12-02-coap-observe-recovery-design.md`（D1–D7、§8.5 风险）。

**分阶段：** Phase 1（Task 1–7）= 单节点崩溃 / 重启恢复，**可独立交付与测试**；Phase 2（Task 8–11）= 跨节点故障转移。每阶段结束各自跑全量门禁并提交。

> **⚠ 执行期 API 更正（Task 1 落地后）：** `coap_observe_registry:register/3` 已改为
> **`register/4(Key, Meta, Seq, NowMs)`** —— 必须传入调用方时钟（`erlang:monotonic_time(millisecond)`，
> 本 VM 为**负数**，故不能用 `0` 哨兵，否则关系永不过期，见 `coap_observe:register/5`）。
> `checkpoint/4` 已有回退子句：`Seq < checkpointed_seq` 时原样返回、不回卷、不崩通知器。
> 本文件下方所有 `register(..., 0)` 快照示例，执行时一律补一个 `NowMs` 实参。

---

## 文件结构

- **新建** `apps/broker_proto_coap/src/coap_observe_registry.erl` —— 纯函数核心：观察记录、apply_op、lookup、merge、seq 单调推进。无进程、无 IO，完全可单测。
- **新建** `apps/broker_proto_coap/src/coap_observe_store.erl` —— gen_server + 节点本地耐久存储（temp/fsync/rename），照 `coap_oscore_store` 同款；boot 从文件 reload。
- **修改** `apps/broker_proto_coap/src/coap_listener.erl` —— register/deregister 写 store；boot 从 store reload observes 并逐条重新 attach；seq 推进摊销检查点；订阅 `persist=true`；新增 env。
- **新建** `apps/broker_proto_coap/test/coap_observe_registry_SUITE.erl` —— 纯核心单测。
- **新建** `apps/broker_proto_coap/test/coap_observe_store_SUITE.erl` —— 存储 round-trip / reload / 损坏。
- **修改** `apps/broker_proto_coap/test/coap_listener_SUITE.erl` —— 崩溃 / 重启恢复 + 变异。
- **Phase 2** 修改 `apps/broker_cluster/src/*` —— 注册表 ra 复制（Task 8）；新建 `coap_observe_SUITE` 的跨节点用例（Task 10）。

---

# Phase 1 — 单节点崩溃 / 重启恢复

## Task 1: `coap_observe_registry` 纯核心（记录 + apply_op + lookup）

**Files:**
- Create: `apps/broker_proto_coap/src/coap_observe_registry.erl`
- Test: `apps/broker_proto_coap/test/coap_observe_registry_SUITE.erl`

- [ ] **Step 1: 写失败测试（记录与 apply_op）**

创建 `apps/broker_proto_coap/test/coap_observe_registry_SUITE.erl`：

```erlang
-module(coap_observe_registry_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").

all() -> [register_then_lookup, deregister_removes, key_kinds_are_distinct,
          checkpoint_advances_seq, duplicate_register_is_idempotent_update].

init_per_suite(Config) -> Config.
end_per_suite(_Config) -> ok.
init_per_testcase(_TC, Config) -> Config.
end_per_testcase(_TC, _Config) -> ok.

register_then_lookup(_Config) ->
    Rec = coap_observe_registry:register(
            {endpoint, {{127,0,0,1}, 5000, <<"tok">>}},
            #{dest => <<"a/b">>, tenant => <<"t1">>, max_age => 30},
            0),
    ?assertEqual(0, maps:get(checkpointed_seq, Rec)),
    Map = coap_observe_registry:apply(#{}, {register, {endpoint, {{127,0,0,1}, 5000, <<"tok">>}}, Rec}),
    ?assertMatch({ok, _}, coap_observe_registry:lookup(
                             Map, {endpoint, {{127,0,0,1}, 5000, <<"tok">>}})).

deregister_removes(_Config) ->
    Key = {endpoint, {{127,0,0,1}, 5000, <<"tok">>}},
    Rec = coap_observe_registry:register(Key, #{dest => <<"a/b">>, tenant => <<"t1">>, max_age => 30}, 0, 1111),
    Map1 = coap_observe_registry:apply(#{}, {register, Key, Rec}),
    Map2 = coap_observe_registry:apply(Map1, {deregister, Key}),
    ?assertEqual(error, coap_observe_registry:lookup(Map2, Key)).

key_kinds_are_distinct(_Config) ->
    %% 同标识串在 principal 与 endpoint 两个命名空间互不碰撞。
    Rec = coap_observe_registry:register({principal, <<"alice">>},
            #{dest => <<"a/b">>, tenant => <<"t1">>, max_age => 30}, 0),
    Map = coap_observe_registry:apply(#{}, {register, {principal, <<"alice">>}, Rec}),
    ?assertEqual(error, coap_observe_registry:lookup(Map, {endpoint, {{127,0,0,1},1,<<"alice">>}})).

checkpoint_advances_seq(_Config) ->
    Key = {endpoint, {{127,0,0,1}, 5000, <<"tok">>}},
    Rec0 = coap_observe_registry:register(Key, #{dest => <<"a/b">>, tenant => <<"t1">>, max_age => 30}, 0, 1111),
    Rec1 = coap_observe_registry:checkpoint(Key, 7, Rec0, 1111),
    ?assertEqual(7, maps:get(checkpointed_seq, Rec1)),
    ?assertEqual(1111, maps:get(last_notified, Rec1)).

duplicate_register_is_idempotent_update(_Config) ->
    Key = {endpoint, {{127,0,0,1}, 5000, <<"tok">>}},
    R1 = coap_observe_registry:register(Key, #{dest => <<"a/b">>, tenant => <<"t1">>, max_age => 30}, 0, 1111),
    R2 = coap_observe_registry:register(Key, #{dest => <<"a/b">>, tenant => <<"t1">>, max_age => 60}, 5),
    M1 = coap_observe_registry:apply(#{}, {register, Key, R1}),
    M2 = coap_observe_registry:apply(M1, {register, Key, R2}),
    %% 同键覆盖，不是两条。
    ?assertEqual(1, maps:size(M2)),
    ?assertMatch({ok, #{max_age := 60}}, coap_observe_registry:lookup(M2, Key)).
```

- [ ] **Step 2: 跑红**

Run: `rebar3 ct --suite=apps/broker_proto_coap/test/coap_observe_registry_SUITE`
Expected: FAIL（`coap_observe_registry` 模块不存在 → `undef`）。

- [ ] **Step 3: 写纯核心实现**

创建 `apps/broker_proto_coap/src/coap_observe_registry.erl`：

```erlang
%% @doc Durable CoAP Observe registry — PURE core (no process, no IO).
%%
%% The observation map is `#{Key => Record}' where
%%   Key    = {key_kind :: principal | endpoint, Id :: binary()}
%%            principal -> Id is the broker_security principal (DTLS/OSCORE),
%%            endpoint  -> Id is {IP, Port, Token} (plain UDP).
%%   Record = #{dest, tenant, max_age, checkpointed_seq, last_notified}.
%%
/// The store (coap_observe_store) owns durability + ra (Phase 2); this module
%% only folds ops over the map and answers lookups, so the whole policy is
%% unit-testable without a datagram or a cluster.
-module(coap_observe_registry).

-export([register/4, checkpoint/4, apply/2, lookup/2, all/1]).

-type key_kind() :: principal | endpoint.
-type key() :: {key_kind(), term()}.
-type record() :: #{dest := binary(), tenant := binary(),
                    max_age := non_neg_integer(),
                    checkpointed_seq := non_neg_integer(),
                    last_notified := integer()}.
-export_type([key/0, record/0]).

%% Build a fresh record. `Seq' is the starting Observe sequence (0 at register,
%% RFC 7641 §3.3); `NowMs' the caller's clock reading.
-spec register(key(), map(), non_neg_integer()) -> record().
register({_Kind, _Id} = Key, Meta, Seq) when is_map(Meta) ->
    #{dest => maps:get(dest, Meta),
      tenant => maps:get(tenant, Meta),
      max_age => maps:get(max_age, Meta),
      checkpointed_seq => Seq,
      last_notified => 0}.

%% Advance the durable seq watermark + stamp the notify time. Called amortised
%% by the active notifier (every N advances / T ms).
-spec checkpoint(key(), non_neg_integer(), record(), integer()) -> record().
checkpoint(_Key, Seq, Record, NowMs) when Seq >= maps:get(checkpointed_seq, Record) ->
    Record#{checkpointed_seq => Seq, last_notified => NowMs}.

%% Fold one op over the map. register = upsert (idempotent on Key),
%% deregister = remove.
-spec apply(map(), {register, key(), record()} | {deregister, key()}) -> map().
apply(Map, {register, Key, Record}) -> Map#{Key => Record};
apply(Map, {deregister, Key}) -> maps:remove(Key, Map).

-spec lookup(map(), key()) -> {ok, record()} | error.
lookup(Map, Key) -> maps:find(Key, Map).

-spec all(map()) -> [{key(), record()}].
all(Map) -> maps:to_list(Map).
```

注意上面注释里有一个误敲的 `///`，Step 4 编译前先改成 `%`（见下）。实际写入时用：

```erlang
%% The store (coap_observe_store) owns durability + ra (Phase 2); this module
```

- [ ] **Step 4: 修注释笔误并跑绿**

把源码里 `/// The store` 改成 `%% The store`（三斜杠是无效注释，会编译失败）。

Run: `rebar3 ct --suite=apps/broker_proto_coap/test/coap_observe_registry_SUITE`
Expected: PASS（5 例）。

- [ ] **Step 5: 提交**

```bash
git checkout rebar.lock 2>/dev/null || true
git add apps/broker_proto_coap/src/coap_observe_registry.erl \
        apps/broker_proto_coap/test/coap_observe_registry_SUITE.erl
git commit -m "feat(coap): add the pure Observe registry core"
```

---

## Task 2: `coap_observe_store` — 节点本地耐久存储（reload-on-boot）

**Files:**
- Create: `apps/broker_proto_coap/src/coap_observe_store.erl`
- Test: `apps/broker_proto_coap/test/coap_observe_store_SUITE.erl`

照 `apps/broker_proto_coap/src/coap_oscore_store.erl` 的 temp/fsync/rename 模式（本仓既有先例，S11-E）。

- [ ] **Step 1: 写失败测试（round-trip + reload + 损坏）**

创建 `apps/broker_proto_coap/test/coap_observe_store_SUITE.erl`：

```erlang
-module(coap_observe_store_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").

all() -> [write_then_all, reload_recovers_records, corrupt_file_makes_store_empty,
          checkpoint_updates_seq].

init_per_suite(Config) -> Config.
end_per_suite(_Config) -> ok.
init_per_testcase(_TC, Config) ->
    [{data_dir, ?config(data_dir, Config)} | Config].
end_per_testcase(_TC, _Config) -> ok.

write_then_all(Config) ->
    Dir = ?config(data_dir, Config),
    {ok, Pid} = start(Dir, #{mode => durable}),
    Rec = coap_observe_registry:register({endpoint, {{127,0,0,1},5000,<<"t">>}},
            #{dest => <<"a/b">>, tenant => <<"t1">>, max_age => 30}, 0, 1111),
    ok = coap_observe_store:put(Pid, {endpoint, {{127,0,0,1},5000,<<"t">>}}, Rec),
    ?assertMatch({ok, _}, coap_observe_store:lookup(
                    Pid, {endpoint, {{127,0,0,1},5000,<<"t">>}})),
    stop(Pid).

reload_recovers_records(Config) ->
    Dir = ?config(data_dir, Config),
    Key = {endpoint, {{127,0,0,1},5000,<<"t">>}},
    Rec = coap_observe_registry:register(Key, #{dest => <<"a/b">>, tenant => <<"t1">>, max_age => 30}, 0, 1111),
    {ok, Pid} = start(Dir, #{mode => durable}),
    ok = coap_observe_store:put(Pid, Key, Rec),
    ok = coap_observe_store:flush(Pid),
    stop(Pid),
    %% 新进程从文件 reload，观察恢复。
    {ok, Pid2} = start(Dir, #{mode => durable}),
    ?assertMatch({ok, #{checkpointed_seq := 0}},
                 coap_observe_store:lookup(Pid2, Key)),
    stop(Pid2).

corrupt_file_makes_store_empty(Config) ->
    Dir = ?config(data_dir, Config),
    {ok, Pid} = start(Dir, #{mode => durable}),
    ok = coap_observe_store:flush(Pid),
    stop(Pid),
    FP = filename:join(Dir, "observes.ber"),
    ok = file:write_file(FP, <<255,255,0,1,garbage>>),
    {ok, Pid2} = start(Dir, #{mode => durable}),
    ?assertEqual(#{}, coap_observe_store:all(Pid2)),
    stop(Pid2).

checkpoint_updates_seq(Config) ->
    Dir = ?config(data_dir, Config),
    Key = {endpoint, {{127,0,0,1},5000,<<"t">>}},
    Rec = coap_observe_registry:register(Key, #{dest => <<"a/b">>, tenant => <<"t1">>, max_age => 30}, 0, 1111),
    {ok, Pid} = start(Dir, #{mode => durable}),
    ok = coap_observe_store:put(Pid, Key, Rec),
    Rec2 = coap_observe_registry:checkpoint(Key, 9, Rec, 2222),
    ok = coap_observe_store:put(Pid, Key, Rec2),
    ok = coap_observe_store:flush(Pid),
    stop(Pid),
    {ok, Pid2} = start(Dir, #{mode => durable}),
    ?assertMatch({ok, #{checkpointed_seq := 9}}, coap_observe_store:lookup(Pid2, Key)),
    stop(Pid2).

%% --- helpers ---
start(Dir, Over) ->
    coap_observe_store:start_link(maps:merge(
      #{dir => Dir, mode => memory}, Over)).
stop(Pid) ->
    unlink(Pid), Ref = monitor(process, Pid), exit(Pid, shutdown),
    receive {'DOWN', Ref, process, Pid, _} -> ok after 5000 -> ok end.
```

- [ ] **Step 2: 跑红**

Run: `rebar3 ct --suite=apps/broker_proto_coap/test/coap_observe_store_SUITE`
Expected: FAIL（`coap_observe_store` 不存在 → `undef`）。

- [ ] **Step 3: 写存储实现**

创建 `apps/broker_proto_coap/src/coap_observe_store.erl`（gen_server，单一写者，
temp/fsync/rename 原子落盘，boot 扫描 `*.ber` 用 `term_to_binary`/`binary_to_term`
恢复；`mode => memory` 时不落盘）。核心：

```erlang
-module(coap_observe_store).
-behaviour(gen_server).
-export([start_link/1, put/3, lookup/2, all/1, flush/0, flush/1, stop/0]).
-export([init/1, handle_call/3, handle_cast/2, terminate/2, code_change/3]).

-record(st, {dir, mode, file, map = #{} :: map()}).

start_link(Opts) -> gen_server:start_link({local, ?MODULE}, ?MODULE, Opts, []).
put(Pid, Key, Rec) -> gen_server:call(Pid, {put, Key, Rec}).
lookup(Pid, Key) -> gen_server:call(Pid, {lookup, Key}).
all(Pid) -> gen_server:call(Pid, all).
flush() -> gen_server:call(?MODULE, flush).
flush(Pid) -> gen_server:call(Pid, flush).
stop() -> gen_server:stop(?MODULE).

init(#{dir := Dir, mode := Mode}) ->
    File = filename:join(Dir, "observes.ber"),
    Map = case Mode of
              durable ->
                  _ = filelib:ensure_dir(File),
                  case file:read_file(File) of
                      {ok, Bin} -> try binary_to_term(Bin) catch _:_ -> #{} end;
                      _ -> #{}
                  end;
              memory -> #{}
          end,
    {ok, #st{dir = Dir, mode = Mode, file = File, map = Map}}.

handle_call({put, Key, Rec}, _From, #st{map = M} = St) ->
    {reply, ok, St#st{map = M#{Key => Rec}}};
handle_call({lookup, Key}, _From, #st{map = M} = St) ->
    {reply, maps:find(Key, M), St};
handle_call(all, _From, #st{map = M} = St) ->
    {reply, M, St};
handle_call(flush, _From, #st{mode = memory} = St) ->
    {reply, ok, St};
handle_call(flush, _From, #st{mode = durable, file = F, map = M} = St) ->
    ok = write_fsynced(F, term_to_binary(M)),
    {reply, ok, St}.

terminate(_R, #st{mode = durable, file = F, map = M}) ->
    catch write_fsynced(F, term_to_binary(M)), ok;
terminate(_R, St) -> St.
handle_cast(_Msg, St) -> {noreply, St}.
code_change(_O, St, _E) -> {ok, St}.

write_fsynced(F, Bin) ->
    Tmp = <<F/binary, ".tmp">>,
    {ok, H} = file:open(Tmp, [write, raw, binary]),
    ok = file:write(H, Bin),
    ok = file:sync(H),
    ok = file:close(H),
    file:rename(Tmp, F).
```

并在 `broker_proto_coap.app.src` 的 `modules` 由构建自动处理（rebar3 生成，无需手改）。

- [ ] **Step 4: 跑绿**

Run: `rebar3 ct --suite=apps/broker_proto_coap/test/coap_observe_store_SUITE`
Expected: PASS（4 例）。若 `corrupt_file_makes_store_empty` 的 `binary_to_term` 对
`<<255,255,0,1,...>>` 抛错被 catch → `#{}`，符合断言。

- [ ] **Step 5: 提交**

```bash
git checkout rebar.lock 2>/dev/null || true
git add apps/broker_proto_coap/src/coap_observe_store.erl \
        apps/broker_proto_coap/test/coap_observe_store_SUITE.erl
git commit -m "feat(coap): add node-local durable Observe store"
```

---

## Task 3: 把 store 接进 supervision + env

**Files:**
- Modify: `apps/broker_proto_coap/src/broker_proto_coap_app.erl`（或 coap 的 sup 模块，与 `coap_oscore_store` 同处）
- Modify: `apps/broker_proto_coap/src/coap_listener.erl` env 读取段（加 `observe_persistence` 等）

- [ ] **Step 1: 定位 coap 的 sup 与 oscore_store 挂载点**

Run: `grep -n "coap_oscore_store\|supervisor\|init(" apps/broker_proto_coap/src/broker_proto_coap_app.erl`
Expected: 找到现有 `coap_oscore_store` 的 child spec 位置，照抄一份给 `coap_observe_store`。

- [ ] **Step 2: 加 child spec（默认 memory，不改既有行为）**

在 `coap_oscore_store` 的 child spec 旁加：

```erlang
%% Observe registry store: node-local in Phase 1 (memory). Durable mode is
%% turned on per-listener via `observe_persistence'; the store child starts
%% memory-mode and is reconfigured by the listener env at boot.
#{id => coap_observe_store,
  start => {coap_observe_store, start_link, [#{dir => data_dir(),
                                               mode => observe_store_mode()}]},
  restart => permanent, type => worker},
```

`observe_store_mode()` 从 app env `coap_observe_store_mode` 读，缺省 `memory`
（Phase 1 默认；Phase 2 起 durable）。`data_dir()` 用与 oscore store 同一份
data_dir 辅助。

- [ ] **Step 3: 编译**

Run: `rebar3 compile`
Expected: 新模块、新 child spec 编译通过。

- [ ] **Step 4: 提交**

```bash
git checkout rebar.lock 2>/dev/null || true
git add apps/broker_proto_coap/src/broker_proto_coap_app.erl
git commit -m "feat(coap): supervise the Observe store (memory default)"
```

---

## Task 4: `coap_listener` boot 时从 store 恢复观察并重新 attach

**Files:**
- Modify: `apps/broker_proto_coap/src/coap_listener.erl`（init/1 的恢复段 + register_observe 写 store）

- [ ] **Step 1: 写失败测试（重启后观察恢复）**

在 `coap_listener_SUITE` 加：

```erlang
observe_survives_listener_restart(Config) ->
    %% 注册一个观察 → 优雅重启 listener → 观察仍在 store → 新 listener 已重新
    %% attach → 再 publish 一条，客户端（新 socket）无需重新 Observe=0 即收到通知。
    ...（详见 Step 3 的完整断言与既有 observe 用例同构：port => 0、真实 UDP）...
```

（完整测试体在 Step 3 给出，与既有 `observe_con_notifies_and_acks` 同构，多一步
`restart_listener/1` 与恢复断言。）

- [ ] **Step 2: 跑红**

Run: `rebar3 ct --suite=apps/broker_proto_coap/test/coap_listener_SUITE --case=observe_survives_listener_restart`
Expected: FAIL（listener 重启后观察为空，客户端收不到通知 → 超时）。

- [ ] **Step 3: 实现 boot 恢复 + register 写 store**

在 `coap_listener:init/1` 建好 `#st{}` 后、`observes = #{}` 初始化处，改为从 store
reload（`observe_persistence` 开启时）：

```erlang
observes = case observe_persistence(Cfg) of
                true -> reload_observes();
                false -> #{}
            end,
```

`reload_observes/0`：`coap_observe_store:all(?MODULE)` 读回记录，逐条重建内存
`observes` map（key `{IP,Port,Token}` → `coap_observe:register(...)` 关系），并对每条
`broker_subscription:attach(?COAP_CLIENT, self(), true)`（订阅已在 persist=true 下
落盘，attach 幂等）。注意：恢复的关系 `req_id`/`req_type` 无法跨重启复原，置默认。

`register_observe/6` 成功后追加写 store：

```erlang
ok = case observe_persistence(Cfg) of
         true ->
             Key = observe_key(IP, Port, coap_codec:token(Req), Cfg),
             Rec = coap_observe_registry:register(
                     Key, #{dest => Dest, tenant => Tenant, max_age => MaxAge}, 0, now_ms()),
             coap_observe_store:put(coap_observe_store, Key, Rec);
         false -> ok
         end,
```

`observe_key/4`：`principal` 通道（有 `principal`）返回 `{principal, Principal}`；
否则 `{endpoint, {IP, Port, Token}}`（D1）。

并在订阅处把 `attach(?COAP_CLIENT, self(), false)` 改
`attach(?COAP_CLIENT, self(), observe_persistence(Cfg))`（D4，persist=true）。

- [ ] **Step 4: 跑绿**

Run: `rebar3 ct --suite=apps/broker_proto_coap/test/coap_listener_SUITE --case=observe_survives_listener_restart`
Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git checkout rebar.lock 2>/dev/null || true
git add apps/broker_proto_coap/src/coap_listener.erl \
        apps/broker_proto_coap/test/coap_listener_SUITE.erl
git commit -m "feat(coap): restore Observe relations on listener restart"
```

---

## Task 5: seq 摊销检查点（as-built）

**Files:**
- Modify: `apps/broker_proto_coap/src/coap_listener.erl`
- Modify: `apps/broker_proto_coap/src/broker_proto_coap.app.src`（两个阈值默认值）
- Modify: `apps/broker_proto_coap/test/coap_listener_SUITE.erl`

**设计（as-built，替代原稿的 `maybe_checkpoint/4`）**
- `#st` 新增 `observe_ckpt = #{} :: map()`，键为关系键 `{IP,Port,Token}`，值为
  `{AdvancesSinceCheckpoint, LastCheckpointMs}`。该计数**不进关系 map**，因此不会被
  `reload_observes` 序列化进 store。
- `config/1` 新增 `observe_seq_checkpoint_advances`（默认 64）、
  `observe_seq_checkpoint_ms`（默认 1000）；`app.src` 同名 env 默认值。
- `notify_one/5` 末尾把原来的**无条件** `store_put(...)` 换成 `observe_checkpoint(ObsKey, St1)`。
- `observe_checkpoint/2`：无 store 时原样返回；否则计数 +1，达 `advances` 阈值
  **或** 距上次检查点 ≥ `ms` 阈值才 `store_put(observe_key(...), Rel, Store)` 并把窗口
  复位为 `{0, Now}`，否则只累加计数（`Now - T0` 为单调时钟正增量）。
  `advances=1` 时每通知必写，阈值 0 退化为 write-through。
- `forget_ckpt/2`：在 `deregister_observe/4`（两分支）、`sweep_observes/1` 过期分支、
  `give_up_relationship/2` 关系分支拆除关系时清掉该键窗口。
- 检查点**只**写已推进的 `seq`（即 `store_put` 当前 `rel_to_record`），不调
  `coap_observe_registry:checkpoint/4`。检查点之间 durable `checkpointed_seq` 故意滞后于
  实时 seq；重启从检查点续，客户端丢弃 `seq <= 上一条所见`（at-most-once，永不损坏）。

**Steps**
- [x] **Step 1: 测试** — 新增 `observe_checkpoint_is_amortised`（`advances=3`、`ms` 钉大）：
  两条通知后 store 的 `checkpointed_seq` 仍为 0（首次 register 检查点），第三条推进到 3。
  同时把 Task 4 的 `observe_survives_listener_restart` 用例钉 `advances=1` 以保证 seq 续发断言
  确定性，并改用独立 `observe_data` 目录。
- [x] **Step 2: 环境 save/restore** — `Saved`/`restore_env/1` 增加
  `observe_seq_checkpoint_advances`、`observe_seq_checkpoint_ms`，防跨套泄漏。
- [x] **Step 3: 实现** — 见上「设计」。
- [x] **Step 4: 跑绿** — 全 CoAP 套零回归（见 Task 6 Step 4）。
- [x] **Step 5: 提交** — `feat(coap): amortised Observe sequence checkpointing`。

---

## Task 6: 源码级三条变异（Phase 1 门禁）

- [x] **Step 1: 变异 A —— 检查点从不推进（已证红）**

把 `observe_checkpoint/2` 改为永远 `St` 原样返回（不写 store）。
Run: `rebar3 ct --suite=apps/broker_proto_coap/test/coap_listener_SUITE --case=observe_checkpoint_is_amortised,observe_survives_listener_restart`
**实测**：`observe_checkpoint_is_amortised` 红（`expected 3, got 0`，line 1040，即 durable checkpoint 恒 0）；
`observe_survives_listener_restart` 亦红。两例都在该变异下失败，证明用例真的在验证摊销写入。
记录后 `git checkout HEAD -- apps/broker_proto_coap/src/coap_listener.erl`。

- [x] **Step 2: 变异 B —— boot 不读 store（已证红）**

在 `init_udp/1` 中调用 `reload_observes/1` 后**丢弃其结果**（用全新 `#st{}`，观察为空）。
Run: `rebar3 ct --suite=apps/broker_proto_coap/test/coap_listener_SUITE --case=observe_survives_listener_restart`
**实测**：红，`{timeout_waiting_for,con,{response,2,5}}`（重启后关系未恢复，客户端收不到后续通知）。
还原源码（**注意**：直接改 `reload_one/6` 分支会因 `Seq`/`Now` 未使用触发 warnings-as-errors 编译失败；
在 init 调用点丢弃结果才是干净变异）。

- [x] **Step 3: 变异 C —— persist 改回 false（结论：不是本用例的有效判别器）**

把 `Persist` 强制为 false 后跑 `observe_survives_listener_restart`：**仍绿**。
原因（读码确证）：`reload_one/6` 会从 store 记录**重新 `broker_subscription:subscribe`**，
所以即便 `persist=false` 让监听器 `DOWN` 时 `do_detach → teardown_session` 删掉旧订阅，
重启后也会新建订阅并 attach，通知照样送达。`persist=true` 的真实价值不在“单观察者能否续发”，
而在 **(a)** 一个监听器死亡时**不得**拆除共享 `<<"coap">>` 会话（否则会误删其它监听器/观察者的
订阅）——`do_detach` 的 `persist=true` 分支跳过 `teardown_session`；**(b)** 保留同一 SubRef/cursor
身份，且是 Phase 2 跨节点复制的先决条件。本用例无法证伪 (a)/(b)。
**跟进项**：新增一个“双监听器隔离”用例（一个监听器停止不得影响另一个的观察）来真正钉住
persist 语义；本 Phase 1 门禁先如实记录该变异无效，不伪造红灯。还原源码。

- [x] **Step 4: 跑全量门禁（Phase 1 结束）**

```bash
rebar3 ct 2>&1 | tail -3
rebar3 dialyzer 2>&1 | tail -3
rebar3 xref 2>&1 | tail -3
rebar3 release 2>&1 | tail -3
git checkout rebar.lock 2>/dev/null || true
```
**实测（2026-12-03，OTP 29.1.2）**：CT **2385/2385** 全绿（基线 2370 + 新增 15：
registry 7、store 6、listener recovery+amortisation 2）；dialyzer 仅既有
`pulsar_conn.erl:238`（1，未新增）；xref 仅 unused-export（类目不变）；
release `unified_mq-0.1.0` 成功组装。

- [x] **Step 5: 提交（如有测试/文档微调）**

```bash
git add -A docs
git commit -m "docs(coap): Phase 1 (single-node Observe recovery) gate evidence"
```

---

# Phase 2 — 跨节点故障转移

> 前置验证（§8.5 #1）：确认目标部署 `broker_cluster` 的 cross-node delivery（S12-D，
> ADR-034）已开启 —— 这是 `qos0_fanout` 生效的前提。CoAP Observe 订阅是 QoS0，
> 故 publish 会经 `qos0_fanout` → `rpc:cast` → 各节点 `dispatch_qos0` → 各节点本地
> `dispatch_local` 通知本节点 attach 的 listener。**无需新增跨节点通知路由。**

## Task 7: 确认 qos0_fanout 路径（spike，不改代码）

> **spike 结论（已核对源码，2026-12-03）**：`broker_subscription:dispatch/2` =
> `dispatch_local/2` + `maybe_fanout_qos0/1`；fan-out 钩子由 `broker_cluster:install_hooks/0`
> 仅在 `cross_node_delivery=true` 时装 `persistent_term`（关闭时是精确 no-op，即今日单节点路径）。
> `broker_cluster:qos0_fanout/1` 对每个其它成员 `rpc:cast(Node, broker_subscription,
> dispatch_qos0, [Msg])`；`cluster_members/0` 在控制进程未运行时回落 `[node()]`（裸测试节点不外发）。
> 远端 `dispatch_qos0/1` 用 `broker_router:route/2` 重解析本地订阅后**直接** `dispatch_local/2`
> （绝不走 `dispatch/2`，故无回声/递归）。**结论**：CoAP Observe 订阅是 QoS0 ⇒ 复用此路径，
> Phase 2 **不需新增跨节点通知路由**；唯一前置是订阅附件在目标节点存在（session replication，
> `persist=true` 已启用）+ `cross_node_delivery` 开启。

- [ ] **Step 1: 读路径核对**

Run: `grep -n "qos0_fanout\|dispatch_qos0" apps/broker_cluster/src/broker_cluster.erl apps/broker_subscription/src/broker_subscription.erl`
Expected: 确认 `qos0_fanout/1` 装了 `rpc:cast` 到成员、远端走 `dispatch_qos0/1` →
`dispatch_local/2`。记录到本任务结尾的 spike 结论。

- [ ] **Step 2: spike 结论写进 plan 的 spike-notes（本步无代码提交）**

结论模板：`qos0_fanout=<已装/未装，取决于 cross-node delivery 开关>；QoS0 publish
经 dispatch_qos0 到各节点本地 attach；CoAP Observe 订阅 QoS0 ⇒ 复用此路径，Phase 2
不需新路由。`

## Task 8: 注册表 ra 复制（跨节点可见）

**Files:**
- Modify: `apps/broker_cluster/src/broker_cluster_meta.erl`（或新机器模块，照既有 ra 机器套路）

- [ ] **Step 1: 写失败测试（dist：A put，B 读到）**

在 `broker_cluster_cross_node_dist_SUITE`（或新 `coap_observe_dist_SUITE`）加：
节点 A `coap_observe_store:put` 一条 → 断言节点 B `coap_observe_store:lookup` 读到
（经 ra 复制）。

- [ ] **Step 2: 跑红**

Run: `rebar3 ct --suite=<新 dist 套件>`
Expected: FAIL（B 读不到，Phase 1 是节点本地）。

- [ ] **Step 3: 加 ra 机器（mirror `broker_cluster_meta` 的 ra 配置/启动/快照）**

把 `coap_observe_store` 的 durable 后端从「本地文件」换成「ra 机器 apply Op」，
或在其上叠一层 ra mirror。照 `broker_cluster_meta` 的 `ensure_group`/`init`/snapshot
套路。**注意 ADR-008/010**：读走本地镜像、不在 ra 热路径。

- [ ] **Step 4: 跑绿**

Run: `rebar3 ct --suite=<新 dist 套件>`
Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git commit -m "feat(coap): replicate the Observe registry via ra"
```

### Task 8 as-built（`d521f66` + 集成 `9e74de2`）

ra 路线**已跑通并落地**（不是 cache-mirror）：`coap_observe_ra`（facade）+ `coap_observe_ra_machine`
（`ra_machine`，`apply/3` 把每次提交镜像进本地 ETS `coap_observe_ra_mirror`）+ 2 节点
`coap_observe_dist_SUITE`。照 `broker_cluster_meta` 套路：`ensure_ra_system/0`、
`local_first([{?SERVER,N}||N<-members])`、`ra:start_or_restart_cluster`；写走
`ra:process_command({?SERVER,node()},Op,Timeout)`，读走本地 ETS 镜像（**不在 ra 热路径**，ADR-008/010）。
启动时用 `ra:local_query/2` 把已提交状态水合进镜像。

集成（本会话新增，`9e74de2`）：
- `coap_listener` 的 `store_put/store_delete` 在 facade 运行时**同时**镜像进复制注册表
  （`observe_ra_put/observe_ra_delete`），否则 no-op —— Phase 1 单节点字节级不变。
- `reload_observes` 启动时**并集**本地 durable store 与 ra 镜像（`observe_ra_all`，本地键冲突时本地胜），
  使重启后的监听器能重 attach 对端注册的观察。ra 出错绝不拖垮 boot（`try/_ -> #{}`）。
- `broker_proto_coap_sup` 仅当 `broker_cluster, members` 长度 > 1（`clustered/0`）才起 facade 子进程，
  `restart => transient`（组起不来不拖垮 `one_for_all` 前端）。单节点保持原子节点列表不变（`coap_app_SUITE` 仍是一位）。

**踩到并修掉的真 bug**：`reload_observes` 里我最初写 `case Merged of #{} -> St; _ -> fold`。
Erlang 里**空 map 模式 `#{}` 匹配任意 map**（它只要求「是 map、无必需键」），所以对非空注册表该分支永远命中，
fold 成了死代码 —— 单节点重启恢复被静默禁用，`observe_survives_listener_restart` 立刻变红
（`timeout_waiting_for,con,{response,2,5}`）。改成直接 `lists:foldl`（空 map fold 出 `{#{},St}` → `St` 不变），
语义正确且无该陷阱。**教训：判定 map 空勿用 `case M of #{} ->`，用 `map_size(M) =:= 0`。**

变异证据：facade 退化为 Phase-1 本地 stub → `cross_node_mirror_converges` 红（B 看不到 A 的写）。

## Task 9: 跨节点故障转移用例（真实 dist + LB 模拟）

**Files:**
- Test: `apps/broker_proto_coap/test/coap_observe_SUITE.erl`（新增跨节点组）

- [ ] **Step 1: 写测试（A 死 → B 续发同一 {IP,Port}）**

两节点 dist：客户端在 A 注册观察 → 模拟 LB 把客户端重钉到 B（B 收到该端点报文）→
断言 B 从镜像认出观察并续发通知到同一 `{IP,Port}`（seq 单调、边界几条可被按序丢弃）。
DTLS/OSCORE 组：principal 键，端点变化后仍续。

- [ ] **Step 2: 跑绿**

Run: `rebar3 ct --suite=apps/broker_proto_coap/test/coap_observe_SUITE`
Expected: PASS。

- [ ] **Step 3: 提交**

```bash
git commit -m "test(coap): cross-node Observe failover evidence"
```

## Task 10: 双栈键 + 文档同步 + 全量门禁

- [x] **Step 1: 文档同步**（照 spec §10 表）

`docs/adr/038`（新 ADR，解冻 + D1–D7 + at-most-once 合约 + LB 假设）；
`docs/adr/031` 指链；`docs/protocol-compatibility.md` §4.24 Observe 行 + 去掉「无跨
节点 / 崩溃恢复」限制 + `此前：` changelog；`docs/security.md` §12.6；
`docs/roadmap.md` S11 子阶段表加 S11-F；`docs/todo.md` P3 标已交付；
`progress.md` / `README.md`。

- [x] **Step 2: 全量门禁**

```bash
rebar3 ct && rebar3 dialyzer && rebar3 xref && rebar3 release
git checkout rebar.lock 2>/dev/null || true
```
Expected: 全绿、0 新增 dialyzer、xref 不变、release 成功。

- [x] **Step 3: 提交**

```bash
git add -A docs && git add apps/
git commit -m "feat(coap): cross-node Observe recovery (S11-F) + docs"
```

### Task 10 as-built（2026-12-02）

- **文档**：新建 `docs/adr/038-coap-observe-recovery.md`（解冻 P3、D1–D8、at-most-once
  合约、LB 假设、principal/`pending` 边界、`#{}`-pattern bug 教训、落地证据）；ADR-031
  追加「落地记录：S11-F」+ D2 非目标处指链；`docs/protocol-compatibility.md` 新增
  §4.24.12 并把 §4.24.4「Observe 没有跨节点 / 崩溃恢复」改为已交付指针；
  `docs/security.md` 新增 §12.6.2；`docs/roadmap.md` S11 表加 S11-F 行 + §13.4 签认 +
  状态口径更新；`docs/todo.md` P3 标 S11-F 已交付；`progress.md` / `README.md` 追加 S11-F。
- **D1 双栈键**：`observe_key/4` 已在 Phase 1 落地；principal 键关系的「只持久化、不自动
  重 attach」作为诚实边界写进 ADR-038（非缺陷）。
- **全量门禁实跑**：`rebar3 ct` **2389/2389** 全绿（S11-E 基线 2370 + Phase 1/2）；
  `rebar3 dialyzer` **1 条 pre-existing**（仅 `pulsar_conn.erl:238`；扫出并修掉
  `coap_listener:observe_ra_all/0` 的一处不可达子句——`coap_observe_ra:all/0` 规格是
  `map()`，`_ -> #{}` 死代码）；`rebar3 xref` **431** 条全 unused-export（S11-E 413 +
  新模块 18，无 undefined/unreachable）；`rebar3 release` 装配成功（`unified_mq-0.1.0`）。
- **提交**：见本分支 Task 10 提交（docs + `coap_listener` 不可达子句修复）。

---

## Self-Review（写完计划的自检结论）

- **Spec 覆盖**：D1 双栈键 → Task 1/4（`observe_key/4`）；D2 ra 镜像 → Phase 2 Task 8；
  D3 active notifier → Task 4/5；D4 persist=true → Task 4；D5 pending 不持久 → 计划
  显式不含（恢复后 pending 丢弃，§3 合约）；D6 摊销检查点 → Task 5；D7 LB 假设 → 文档
  Task 10。§8.5 #1 → Task 7 spike 已核实无需新路由；§8.5 #2 共享 `<<"coap">>` 多节点
  attach → Task 9 测试覆盖；§8.5 #3 ra 成本 → Phase 2 才引入、已隔离。
- **Placeholder 扫描**：Phase 1 全部给了真实代码 / 断言 / 命令；Phase 2 的 Task 8 ra
  机器因依赖 Phase 1 落地后的具体接口，指明「mirror `broker_cluster_meta`」并给出
  spike 前置，非空泛占位。
- **类型一致**：`coap_observe_registry:register/4`、`checkpoint/4`、`apply/2`、
  `lookup/2`、`all/1`；`coap_observe_store:start_link/1`、`put/3`、`lookup/2`、
  `all/1`、`flush/0,1`、`stop/0` 在 Task 1/2 定义、Task 4/5 引用，签名一致。

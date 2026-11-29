%% @doc Single writer for the subscription tables, boot steps 2+3 of design §6,
%% and the batched flush tiers of §5.3.
%%
%% The shape mirrors what J4 froze for `broker_queue_store' and 【F3】 froze for
%% the Router index: tables owned by this one process -- every other
%% process reads them lock-free (that is `cursor/2', `subscriptions/1',
%% `dispatch/2', `role/2' in the facade), and only state *changes* are gen_server
%% calls here. A consumer's cursor read must not serialize behind a flush tick
%% that is fsyncing somebody else's file.
%%
%% MQ-17 (session replication) splits those tables' write access instead of
%% leaving them uniformly `protected': `?ENTITIES', `?MEMBERS', `?CURSORS' and
%% `?INFLIGHT' are `public' because `apply_replica/1' -- the receive side of
%% replication -- runs in the rpc caller's process on a follower node, never in
%% this gen_server, so a `protected' table would make every replica write a
%% `badarg'. The same tradeoff `broker_storage_memory_store' and
%% `broker_cluster_cache' already accepted, for the same reason. What keeps it
%% honest is that replica ops are per-key overwrites that only ever land on a
%% node that is *not* the session's owner (invariant I1); a duplicate delivery
%% is therefore idempotent, not a lost update.
%%
%% `?ATTACHMENTS' stays `protected': it maps a ClientId to a *local* connection
%% pid plus its monitor ref, which is exactly the thing that cannot cross a node
%% boundary, and no session Op writes it. Widening it would only let a foreign
%% process install a pid the eviction guard then trusts (K10).
%%
%% ADR-019 changed three things about this process:
%%
%%  * **A subscription is a SubRef, not a client.** `?ENTITIES' is keyed by
%%    `{Kind, Key, Filter}'; a Shared/Failover group is *one* entity with an
%%    ordered `consumers' list, and `?MEMBERS' is the second index
%%    (`{ClientId, SubRef}') that answers "what does this connection consume".
%%    Two indexes, one truth: the entity owns the list, `?MEMBERS' only points.
%%  * **A shared offset is allocated here, serially** (`claim/4'). That is the
%%    whole decision of §19.1: the cursor is shared, so "who reads what" cannot
%%    be answered by each connection reading from `min(cursor)' -- they would all
%%    read the same message. The row's `assigned' map is the answer, and it lives
%%    only in memory (§19.3).
%%  * **An ack names its consumer** (`ack/4'), so a member cannot advance a
%%    position it does not hold (§19.2). A mismatch is `ok' plus a counter, never
%%    a protocol error: the acker is a conn_fsm whose view may lag a rebalance.
%%
%% What the calls decide, in order:
%%
%%  * `init/1' is boot steps 2+3 and all-or-nothing, the same stance T6 froze
%%    for partition recovery: a corrupt `.subs', an unreadable watermark or a
%%    Router that refuses the backfill stops the application loudly, because a
%%    half-loaded session set serves `not_found' for subscriptions that exist on
%%    disk (ADR-011 §11.2's silent-empty lie, one layer up).
%%  * subscribe/join (K2/K5): register in the Router **first** (a rejection fails
%%    while nothing was written anywhere), then fsync `.subs' carrying the init
%%    cursors and the consumer list, then insert the in-memory rows. A crash
%%    between the last two loses nothing: the disk copy is what boot reloads.
%%  * the flush tick (K6): dirty subscriptions' `.cursors' reach the disk
%%    *before* `advance_committed' is called with min(cursor) - 1. Reversing the
%%    order would let a crash rewind a cursor below the committed watermark, and
%%    S2's truncation would then delete messages the subscriber never acked.
-module(broker_subscription_worker).

-behaviour(gen_server).

-include_lib("broker_core/include/broker_message.hrl").

-export([start_link/0,
         subscribe/3, subscribe/4, join/5, join/6, join/7, unsubscribe/2,
         leave/2, ack/4, ack/5, claim/4, claim/5, claim/6, release/4, release/5,
         retry/4,
         ensure_queue/2, join_queue/3, delete_queue/2, queue_ref/2,
         generation/1,
         purge_ready/2, ready_count/2,
         inflight/2, attach/3, detach/2,
         apply_replica/1,
         %% MQ-15: pure cross-node shared decision, exposed for the worker suite.
         reply_new_subscribe_for_test/2]).

-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-define(ENTITIES, broker_subscription_entities).
-define(MEMBERS, broker_subscription_members).
-define(CURSORS, broker_subscription_cursors).
-define(ATTACHMENTS, broker_subscription_attachments).
-define(INFLIGHT, broker_subscription_inflight).

%% MQ-17 §3.3: the replication wire protocol. A session Op is a self-contained
%% description of one mutation, so a replica can apply it without a live
%% connection, a Router or any of the ownership state the writer consults.
%% `Info' is exactly the `?ENTITIES' row (it carries the `consumers' list, which
%% is why `subscribe' needs no separate member op); `Row' is a cursor row as
%% `broker_cursor' produces it.
-type session_op() ::
    {subscribe, ClientId :: binary(), SubRef :: term(), Info :: map()}
  | {unsubscribe, ClientId :: binary(), SubRef :: term()}
  | {inflight, ClientId :: binary(), Term :: term()}
  | {cursor, SubRef :: term(), PartitionId :: term(), Row :: term()}.

%% Exported so the initiator side (Task 3, the node that owns the session) can
%% build the same Op values it hands to `apply_replica/1' without restating the
%% tuple shape.
-export_type([session_op/0]).

%%%_* Client API -----------------------------------------------------------

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

%% S6: the 4-arity form carries the authenticated tenant. The 3-arity form is
%% the pre-S6 API and registers as `<<"*">>' (visible to every tenant), which
%% keeps existing tests and out-of-band callers working unchanged.
subscribe(ClientId, Filter, QoS) ->
    subscribe(ClientId, Filter, QoS, <<"*">>).

subscribe(ClientId, Filter, QoS, Tenant) ->
    case gen_server:call(?MODULE, {subscribe, ClientId, Filter, QoS, Tenant}) of
        {ok, SubRef} = Ok ->
            case maybe_replicate_subscribe(ClientId, SubRef) of
                ok -> Ok;
                {error, _} = Err -> Err
            end;
        {error, _} = Err -> Err
    end.

join(Kind, Group, ClientId, Filter, QoS) ->
    join(Kind, Group, ClientId, Filter, QoS, <<"*">>).

join(Kind, Group, ClientId, Filter, QoS, Tenant) ->
    join(Kind, Group, ClientId, Filter, QoS, Tenant, #{}).

%% RQ-01: `Opts' carries the entity-birth anchor (`anchor => earliest | tail`,
%% default tail). Only a NEWLY created group consults it; joining an existing
%% group never moves cursors.
join(Kind, Group, ClientId, Filter, QoS, Tenant, Opts) when is_map(Opts) ->
    gen_server:call(?MODULE, {join, Kind, Group, ClientId, Filter, QoS,
                              Tenant, Opts}).

unsubscribe(ClientId, Filter) ->
    case gen_server:call(?MODULE, {unsubscribe, ClientId, Filter}) of
        ok -> maybe_replicate_unsubscribe(ClientId, Filter);
        Other -> Other
    end.

leave(SubRef, ClientId) ->
    gen_server:call(?MODULE, {leave, SubRef, ClientId}).

ack(SubRef, PartitionId, Offset, Consumer) ->
    gen_server:call(?MODULE, {ack, SubRef, PartitionId, Offset, Consumer}).

ack(SubRef, PartitionId, Offset, Consumer, Generation) when is_integer(Generation) ->
    gen_server:call(?MODULE, {ack, SubRef, PartitionId, Offset, Consumer,
                              Generation}).

claim(SubRef, PartitionId, Max, Consumer) ->
    gen_server:call(?MODULE, {claim, SubRef, PartitionId, Max, Consumer}).

claim(SubRef, PartitionId, Max, Consumer, Generation) when is_integer(Generation) ->
    claim(SubRef, PartitionId, Max, Consumer, Generation, #{}).

claim(SubRef, PartitionId, Max, Consumer, Generation, Excluded)
  when is_integer(Generation), is_map(Excluded) ->
    gen_server:call(?MODULE,
           {claim, SubRef, PartitionId, Max, Consumer, Generation, Excluded}).

%% ADR-019 §19.5: the caller read back the page and some claimed offsets were not
%% readable yet (the storage `High' watermark is a reservation, not a read
%% bound). Hand exactly those back to the pool so the next claim can re-issue
%% them once the append has landed.
-spec release({exclusive | shared | failover, binary(), binary()},
              partition_id(), [offset()], binary()) -> ok.
release(SubRef, PartitionId, Offsets, Consumer) ->
    gen_server:call(?MODULE, {release, SubRef, PartitionId, Offsets, Consumer}).

release(SubRef, PartitionId, Offsets, Consumer, Generation)
  when is_integer(Generation) ->
    gen_server:call(?MODULE, {release, SubRef, PartitionId, Offsets, Consumer,
                              Generation}).

%% S2-E (ADR-015 §15.1): one delivery attempt failed (ack timeout). The
%% connection only reports; the backoff clock, attempt budget and dead-letter
%% decision live in this worker, because that state must outlive the connection.
-spec retry({exclusive | shared | failover, binary(), binary()},
            partition_id(), offset(), binary()) -> ok.
retry(SubRef, PartitionId, Offset, Consumer) ->
    gen_server:call(?MODULE, {retry, SubRef, PartitionId, Offset, Consumer}).

%% RQ-12: an AMQP queue is a persistent shared entity even with no consumers.
%% Encoding the tuple keeps the established three-element SubRef/file ABI while
%% making tenant + queue one collision-free identity (plain concatenation would
%% alias e.g. tenant "a/b" + queue "c" with tenant "a" + queue "b/c").
queue_ref(Queue, Tenant) ->
    {shared, term_to_binary({Tenant, Queue}), <<"amqp/", Queue/binary>>}.

generation(SubRef) ->
    case ets:lookup(?ENTITIES, SubRef) of
        [{_, Info}] -> maps:get(generation, Info, undefined);
        [] -> undefined
    end.

ensure_queue(Queue, Tenant) ->
    gen_server:call(?MODULE, {ensure_queue, Queue, Tenant}).

join_queue(Queue, Tenant, ClientId) ->
    gen_server:call(?MODULE, {join_queue, Queue, Tenant, ClientId}).

delete_queue(Queue, Tenant) ->
    gen_server:call(?MODULE, {delete_queue, Queue, Tenant}).

purge_ready(SubRef, Destination) ->
    gen_server:call(?MODULE, {purge_ready, SubRef, Destination}).

ready_count(SubRef, Destination) ->
    gen_server:call(?MODULE, {ready_count, SubRef, Destination}).

inflight(ClientId, Term) ->
    case gen_server:call(?MODULE, {inflight, ClientId, Term}) of
        %% MQ-17 §3.4: inflight replication is ASYNC (fire-and-forget), like the
        %% cursor flush. The conn_fsm fires `inflight/2' on a ~20 ms cadence and
        %% ignores its result, so replication is NOT gated on any SUBACK -- a sync
        %% call would only couple connection latency to follower health with no
        %% correctness benefit. The local commit (the gen_server call above) is
        %% the authoritative write; the async replica cannot fail the caller, so
        %% `inflight/2' answers `ok' unconditionally after that commit.
        ok ->
            _ = maybe_replicate_inflight(ClientId, Term),
            ok;
        Other -> Other
    end.

%% MQ-17 §3.4 / 不变量 I2: the session-replication hook (spec §3.4). It lives
%% in `persistent_term' under `{?MODULE, session_replicator}' and is either
%% `undefined' (the absent default: a single node answers every Op locally and no
%% replication happens at all -- zero overhead, byte-identical to before) or
%% `fun((session_op()) -> ok | {error, term()})', installed by `broker_cluster'
%% (env-gated, Plan 1 Task 5). Everything below is the initiator side: the worker
%% itself never replicates, it only consults the hook in the *caller's* process
%% (the conn_fsm), mirroring how `broker_queue:append_replica/1' is called by
%% the process that owns the append rather than by the queue's gen_server --
%% blocking the single writer on cross-node rpc per subscribe would stall every
%% other session write.
session_replicator() ->
    persistent_term:get({?MODULE, session_replicator}, undefined).

%% Caller-process SYNC replication. `ok' when there is no hook; a hook returning
%% `{error,_}' is honoured so the caller can fail the SUBACK (§3.4 "多数派 ack
%% 后才回 ACK"). A crashing hook is an error too, not a crashed caller.
-spec replicate_sync(session_op()) -> ok | {error, term()}.
replicate_sync(Op) ->
    case session_replicator() of
        undefined ->
            ok;
        Fun ->
            try Fun(Op)
            catch Class:Reason -> {error, {session_replication, {Class, Reason}}}
            end
    end.

%% Fire-and-forget cursor replication (the ONLY site that may block: the flush
%% tick inside the worker). No hook -> no spawn at all (I2: the flush tick does
%% not pay for replication on a single node). When a hook exists it spawns one
%% process per flushed subscription (which iterates the SubRef's cursor rows),
%% so the worker's tick never waits on a replica round-trip.
-spec replicate_cursor_async(term()) -> ok.
replicate_cursor_async(SubRef) ->
    case session_replicator() of
        undefined ->
            ok;
        Fun ->
            _ = spawn(fun() -> replicate_cursors_once(SubRef, Fun) end),
            ok
    end.

%% One `{cursor,...}' Op per row of the flushed subscription. Isolated in its
%% own function (rather than a comprehension) so the row's SubRef/P are new
%% bindings and the hook call's `catch' is `try ... catch' (warnings_as_errors).
%%
%% The ENTIRE body is wrapped in `try ... catch' (not just `Fun(Op)'): during
%% shutdown the replica process may run after `?CURSORS' is gone, and an
%% uncaught error here would emit a crash report from a fire-and-forget process.
%% The whole thing is best-effort -- cursors only move forward and the replica's
%% per-key writes are idempotent, so it may legally receive a cursor slightly
%% ahead of the just-fsync'd disk state; dropping it loses nothing that the next
%% tick won't resend.
replicate_cursors_once(SubRef, Fun) ->
    try
        Rows = ets:match_object(?CURSORS, {{SubRef, '_'}, '_'}),
        lists:foreach(
          fun({{_SubRef, PartitionId}, Row}) ->
                  _ = try Fun({cursor, SubRef, PartitionId, Row})
                      catch _:_ -> ok
                      end,
                  ok
          end, Rows),
        ok
    catch
        _:_ -> ok
    end.

%% Fire-and-forget inflight replication (MQ-17 §3.4): parallel to
%% `replicate_cursor_async/1'. No hook -> no spawn at all (I2). The detached
%% process swallows every error -- replication failure is only counted, never
%% propagated (unlike subscribe/unsubscribe, which stay SYNC because the caller
%% gates a SUBACK on them).
-spec replicate_inflight_async(session_op()) -> ok.
replicate_inflight_async(Op) ->
    case session_replicator() of
        undefined ->
            ok;
        Fun ->
            _ = spawn(fun() ->
                      try Fun(Op)
                      catch _:_ -> ok
                      end
                  end),
            ok
    end.

%% The subscribe/unsubscribe replication is gated on hook presence *before%
%% touching the tables, so the absent-hook path stays zero-overhead: no
%% `ets:lookup', no extra match, no spawn -- exactly today's behaviour. Inflight
%% is fire-and-forget (see `replicate_inflight_async/1'); it has no table to read
%% here, so its gate lives in the helper and likewise spawns nothing when absent.
maybe_replicate_subscribe(ClientId, SubRef) ->
    case session_replicator() of
        undefined -> ok;
        _ ->
            case ets:lookup(?ENTITIES, SubRef) of
                [{SubRef, Info}] -> replicate_sync({subscribe, ClientId, SubRef, Info});
                [] -> ok
            end
    end.

%% Inflight replication is fire-and-forget (§3.4): no hook -> no spawn (I2),
%% otherwise one detached process applies the Op. Failure is never propagated --
%% the caller already got its `ok' (see `inflight/2').
maybe_replicate_inflight(ClientId, Term) ->
    replicate_inflight_async({inflight, ClientId, Term}).

%% The local removal already happened and cannot be rolled back, so a hook error
%% here only warns -- the caller still gets `ok' (see unsubscribe's contract).
%% The Op names the deterministic exclusive SubRef (`{exclusive, ClientId,
%% Filter}') the removal path used, which is also what `apply_replica/1' consumes.
maybe_replicate_unsubscribe(ClientId, Filter) ->
    case session_replicator() of
        undefined -> ok;
        _ ->
            case replicate_sync({unsubscribe, ClientId, {exclusive, ClientId, Filter}}) of
                ok -> ok;
                {error, Reason} ->
                    log_warning("session replication of unsubscribe failed for ~p (~p)",
                                [ClientId, Reason]),
                    ok
            end
    end.

attach(ClientId, Pid, Persist) ->
    gen_server:call(?MODULE, {attach, ClientId, Pid, Persist}).

detach(ClientId, Pid) ->
    gen_server:call(?MODULE, {detach, ClientId, Pid}).

%% @doc 接收侧（spec §3.3 / 不变量 I1）：副本本地应用一个会话 Op。仿
%% `broker_queue:append_replica'——不跑所有权守卫、不通知订阅者、不注册 Router，
%% 纯写本地 ETS，覆盖写幂等（跨节点 rpc 可能重复投递）。
%%
%% 这是**唯一**一处刻意不经 `gen_server' 的写入：Task 3 的发起侧以
%% `rpc:call(Node, ?MODULE, apply_replica, [Op])' 投递，本函数在 rpc 调用者的进程里
%% 执行，而不是在这个 worker 里。它之所以成立，是因为四张会话表是 `public'
%% （见 `create_tables/0'），且每个 Op 只覆盖整键（invariant I1：Op 只落在非 owner
%% 节点，两个写者不会同时写同一行）。
%%
%% 磁盘与 Router 都不在这里动：副本不权威（`.subs'/`.cursors' 由本节点 worker 自管），
%% 也不服务读者（不注册 Router 就没有 dispatch 路由到副本的 SubRef）。
-spec apply_replica(session_op()) -> ok.
apply_replica({subscribe, ClientId, SubRef, Info}) ->
    %% `Info' 携带 `consumers'，所以订阅 Op 一次就把第二索引铺好：entity owns the
    %% list, `?MEMBERS' only points (ADR-019).
    true = ets:insert(?ENTITIES, {SubRef, Info}),
    lists:foreach(
      fun(C) -> true = ets:insert(?MEMBERS, {{C, SubRef}}) end,
      maps:get(consumers, Info, [])),
    _ = ClientId,
    ok;
apply_replica({unsubscribe, _ClientId, SubRef}) ->
    %% 与 `remove_local/1' 同序：先删 entity 再删 cursor 行，最后清第二索引。
    %% 节点已无 owner、也不服务读者，这里的顺序只为与本地拆除路径保持一致。
    true = ets:delete(?ENTITIES, SubRef),
    lists:foreach(fun({{S, P}, _Row}) -> true = ets:delete(?CURSORS, {S, P}) end,
                  ets:match_object(?CURSORS, {{SubRef, '_'}, '_'})),
    %% `unsubscribe' Op 只为「完整 / exclusive 会话拆除」生成（Plan 1 Task 4）：
    %% 此刻这个 SubRef 已无剩余消费者。部分 shared-group 退订（`leave/2' 仍保留
    %% entity 及其余消费者）绝不能作为 `{unsubscribe,...}' 复制出去——否则副本会
    %% 误把整组清掉。Task 4 必须让共享部分退订要么不复制、要么改用另一个 Op。
    %% 因此这里按 SubRef 整体扫描成员/cursor 指针，今天等价于删除那唯一一个消费者，
    %% 也不依赖 `consumers' 字段是否还在。
    lists:foreach(fun({{C, S}}) -> true = ets:delete(?MEMBERS, {C, S}) end,
                  ets:match_object(?MEMBERS, {{'_', SubRef}})),
    ok;
apply_replica({inflight, ClientId, Term}) ->
    true = ets:insert(?INFLIGHT, {ClientId, Term}),
    ok;
apply_replica({cursor, SubRef, PartitionId, Row}) ->
    true = ets:insert(?CURSORS, {{SubRef, PartitionId}, Row}),
    ok.

%%%_* gen_server -----------------------------------------------------------

init([]) ->
    %% A malformed dead-letter template is a configuration error, and the moment
    %% to say so is boot -- not the first message that needed a DLQ (S2-E E-6).
    case broker_dlq:validate_pattern(dlq_pattern()) of
        ok -> init_tables();
        {error, Reason} -> {stop, {invalid_dlq_pattern, Reason}}
    end.

init_tables() ->
    create_tables(),
    Partitions = broker_queue:partition_ids(),
    State = #{partitions => Partitions,
              max_regress => application:get_env(broker_subscription, cursor_max_regress, 64),
              cursor_interval => application:get_env(broker_subscription, cursor_flush_interval_ms, 100),
              inflight_interval => application:get_env(broker_subscription, inflight_flush_interval_ms, 100),
              shared_state_max => application:get_env(broker_subscription, shared_state_max, 4096),
              retry_interval => application:get_env(broker_subscription, retry_tick_ms, 1000),
              retry_base => application:get_env(broker_subscription, retry_base_ms, 1000),
              retry_max => application:get_env(broker_subscription, retry_max_delay_ms, 60000),
              max_attempts => application:get_env(broker_subscription, max_attempts, 10),
              last_committed => #{},
              cursor_dirty => #{},
              inflight_dirty => #{},
              active_of => #{}},
    case boot(Partitions) of
        {ok, LastCommitted} ->
            State1 = State#{last_committed := LastCommitted},
            {ok, rearm(retry_tick,
                       rearm(inflight_tick, rearm(cursor_tick, State1)))};
        {error, Reason} ->
            %% `{stop, Reason}' from init fails start_link, which fails the
            %% application: nobody can serve a subscription set that only partly
            %% loaded.
            {stop, {subscription_boot_failed, Reason}}
    end.

dlq_pattern() ->
    application:get_env(broker_subscription, dlq_name_pattern,
                        <<"$dlq/{tenant}/{original}">>).

handle_call({subscribe, ClientId, Filter, QoS}, From, State) ->
    handle_call({subscribe, ClientId, Filter, QoS, <<"*">>}, From, State);
handle_call({subscribe, ClientId, Filter, QoS, Tenant}, _From, State) ->
    SubRef = {exclusive, ClientId, Filter},
    case ets:lookup(?ENTITIES, SubRef) of
        [_] ->
            %% Re-subscribe (MQTT replaces the QoS of a live filter): the
            %% Router entry is keyed by the same opaque tuple under the same
            %% filter, so it is already exact -- touching it would open an
            %% unregister/register window for zero effect (K2). The cursor is
            %% deliberately *not* re-anchored: a re-subscribe continues from
            %% where the subscription left off.
            reply_resubscribe(SubRef, QoS, State);
        [] ->
            reply_new_subscribe(SubRef, #{kind => exclusive, key => ClientId,
                                          filter => Filter, qos => QoS,
                                          tenant_id => Tenant,
                                          consumers => [ClientId]},
                                State)
    end;

handle_call({join, Kind, Group, ClientId, Filter, QoS}, From, State)
  when Kind =:= shared; Kind =:= failover ->
    handle_call({join, Kind, Group, ClientId, Filter, QoS, <<"*">>}, From, State);
handle_call({join, Kind, Group, ClientId, Filter, QoS, Tenant}, From, State)
  when Kind =:= shared; Kind =:= failover ->
    handle_call({join, Kind, Group, ClientId, Filter, QoS, Tenant, #{}},
                From, State);
handle_call({join, Kind, Group, ClientId, Filter, QoS, Tenant, Opts}, _From,
            State)
  when Kind =:= shared; Kind =:= failover, is_map(Opts) ->
    SubRef = {Kind, Group, Filter},
    case ets:lookup(?ENTITIES, SubRef) of
        [{_, #{consumers := Consumers, qos := OldQoS} = Info}] ->
            case lists:member(ClientId, Consumers) of
                true ->
                    %% Already a member: a re-SUBSCRIBE may only change the QoS,
                    %% and it must not move the consumer's place in the order
                    %% (that order is the failover active election, ADR-019 §19.4).
                    Info1 = Info#{qos => QoS},
                    case persist_entity(SubRef, Info1) of
                        ok -> {reply, {ok, SubRef}, State};
                        {error, Reason} ->
                            {reply, {error, {persist_subs, Reason}}, State}
                    end;
                false ->
                    _ = OldQoS,
                    %% Appended at the tail: a joining member never displaces the
                    %% active one, and a reconnecting one is appended rather than
                    %% restored to its old slot -- membership order is "who joined
                    %% first among the current members", which is the only rule
                    %% that survives an arbitrary death order.
                    Info1 = Info#{consumers => Consumers ++ [ClientId],
                                  qos => QoS},
                    case track_shared_join(Kind, SubRef, ClientId) of
                        ok ->
                            case persist_entity(SubRef, Info1) of
                                ok ->
                                    true = ets:insert(?ENTITIES, {SubRef, Info1}),
                                    true = ets:insert(?MEMBERS, {{ClientId, SubRef}}),
                                    {reply, {ok, SubRef},
                                     refresh_active(SubRef, State)};
                                {error, Reason} ->
                                    _ = track_shared_leave(Kind, SubRef, ClientId),
                                    {reply, {error, {persist_subs, Reason}}, State}
                            end;
                        {error, Reason} ->
                            {reply, {error, {cluster_join, Reason}}, State}
                    end
            end;
        [] ->
            case broker_router:register(Filter, SubRef,
                                        #{qos => QoS, tenant_id => Tenant}) of
                Result when Result =:= ok;
                            Result =:= {error, {already_registered, SubRef}} ->
                    Info = #{kind => Kind, key => Group, filter => Filter,
                             qos => QoS, tenant_id => Tenant,
                             consumers => [ClientId],
                             anchor => anchor_opt(Opts)},
                    case track_shared_join(Kind, SubRef, ClientId) of
                        ok -> reply_new_subscribe2(SubRef, Info, State);
                        {error, Reason} ->
                            _ = broker_router:unregister(SubRef),
                            {reply, {error, {cluster_join, Reason}}, State}
                    end;
                {error, Reason} ->
                    {reply, {error, {router_register, Reason}}, State}
            end
    end;

handle_call({join, _Kind, _Group, _ClientId, _Filter, _QoS}, From, State) ->
    handle_call({join, _Kind, _Group, _ClientId, _Filter, _QoS, <<"*">>}, From, State);
handle_call({join, _Kind, _Group, _ClientId, _Filter, _QoS, Tenant}, From, State) ->
    handle_call({join, _Kind, _Group, _ClientId, _Filter, _QoS, Tenant, #{}},
                From, State);
handle_call({join, _Kind, _Group, _ClientId, _Filter, _QoS, _Tenant, _Opts},
            _From, State) ->
    {reply, {error, wrong_kind}, State};

handle_call({ensure_queue, Queue, Tenant}, _From, State) ->
    SubRef = queue_ref(Queue, Tenant),
    case ets:lookup(?ENTITIES, SubRef) of
        [{_, #{queue_owned := true} = Info}] ->
            case maps:is_key(generation, Info) of
                true ->
                    case reconcile_queue_generation(SubRef,
                                                    maps:get(generation, Info)) of
                        ok -> {reply, {ok, SubRef}, State};
                        stale ->
                            {reply, ok, State1} = remove_subscription(SubRef, State),
                            recreate_queue(SubRef, Queue, Tenant, State1);
                        {error, Reason} ->
                            {reply, {error, {cluster_restore, Reason}}, State}
                    end;
                false ->
                    case ensure_queue_generation(SubRef, Info, State) of
                        {reply, _, _} = Reply -> Reply;
                        {ok, _Generation, State1} ->
                            {reply, {ok, SubRef}, State1}
                    end
            end;
        [] ->
            recreate_queue(SubRef, Queue, Tenant, State);
        _ ->
            {reply, {error, queue_identity_conflict}, State}
    end;

handle_call({join_queue, Queue, Tenant, ClientId}, From, State) ->
    %% Keep the API invariant even when a protocol calls join before declare:
    %% this must attach to a queue-owned entity, never mint an ordinary group
    %% that would disappear with its last consumer.
    case handle_call({ensure_queue, Queue, Tenant}, From, State) of
        {reply, {ok, _Ref}, State1} ->
            {shared, Key, Filter} = queue_ref(Queue, Tenant),
            handle_call({join, shared, Key, ClientId, Filter, 1, Tenant,
                         #{anchor => earliest}}, From, State1);
        {reply, {error, _} = Error, State1} ->
            {reply, Error, State1}
    end;

handle_call({delete_queue, Queue, Tenant}, _From, State) ->
    SubRef = queue_ref(Queue, Tenant),
    case ets:lookup(?ENTITIES, SubRef) of
        [{_, #{queue_owned := true} = Info}] ->
            case ensure_queue_generation(SubRef, Info, State) of
                {reply, _, _} = Reply -> Reply;
                {ok, Generation, State1} ->
                    case reconcile_queue_generation(SubRef, Generation) of
                        ok ->
                            case cluster_flag() andalso
                                 broker_cluster:shared_delete(SubRef, Generation) of
                                false -> remove_subscription(SubRef, State1);
                                {error, _} = Error -> {reply, Error, State1};
                                {ok, _} -> remove_subscription(SubRef, State1)
                            end;
                        stale -> remove_subscription(SubRef, State1);
                        {error, Reason} ->
                            {reply, {error, {cluster_restore, Reason}}, State1}
                    end
            end;
        _ ->
            {reply, ok, State}
    end;

handle_call({ready_count, SubRef, Destination}, _From, State) ->
    case scan_destination(SubRef, Destination, false, State) of
        {ok, Count, State1} -> {reply, {ok, Count}, State1};
        {error, _} = Error -> {reply, Error, State}
    end;

handle_call({purge_ready, SubRef, Destination}, _From, State) ->
    Before = cursor_snapshot(SubRef),
    Dirty = maps:get(cursor_dirty, State),
    case scan_destination(SubRef, Destination, true, State) of
        {ok, Count, State1} ->
            %% Purge's durability boundary is this call, not the periodic cursor
            %% tick. Always force the write: ready holes above a held `low' change
            %% the row without changing its contiguous prefix.
            case force_flush_sub_cursors(SubRef, State1) of
                {ok, State2} -> {reply, {ok, Count}, State2};
                {error, Reason, State2} ->
                    case cluster_flag() of
                        true -> {reply, {error, {persist_cursors, Reason}}, State2};
                        false ->
                            restore_cursor_snapshot(SubRef, Before),
                            {reply, {error, {persist_cursors, Reason}},
                             State2#{cursor_dirty := Dirty}}
                    end
            end;
        {error, Reason, State1} ->
            case cluster_flag() of
                true -> {reply, {error, Reason}, State1};
                false ->
                    restore_cursor_snapshot(SubRef, Before),
                    {reply, {error, Reason}, State}
            end;
        {error, Reason} ->
            {reply, {error, Reason}, State}
    end;

handle_call({unsubscribe, ClientId, Filter}, _From, State) ->
    remove_subscription({exclusive, ClientId, Filter}, State);

handle_call({leave, SubRef, ClientId}, _From, State) ->
    case ets:lookup(?ENTITIES, SubRef) of
        [] ->
            {reply, ok, State};
        [{_, #{kind := exclusive}}] ->
            %% `leave/2' is for group memberships; an exclusive subscription has
            %% exactly one consumer and UNSUBSCRIBE is its removal path.
            {reply, ok, State};
        [{_, #{consumers := Consumers} = Info}] ->
            case lists:member(ClientId, Consumers) of
                false ->
                    {reply, ok, State};
                true ->
                    Rest = lists:delete(ClientId, Consumers),
                    case prepare_shared_leave(maps:get(kind, Info), SubRef,
                                              ClientId, State) of
                        {error, Reason, State1} ->
                            {reply, {error, Reason}, State1};
                        {ok, State1} ->
                            case {Rest, maps:get(queue_owned, Info, false)} of
                                        {[], true} ->
                                            %% Queue state outlives its consumers. Releasing this
                                            %% member's leases above is still correct; deleting the
                                            %% entity/cursors here would resurrect purged messages.
                                            Info1 = Info#{consumers => []},
                                            case persist_entity(SubRef, Info1) of
                                                ok ->
                                                    true = ets:insert(?ENTITIES, {SubRef, Info1}),
                                                    true = ets:delete(?MEMBERS, {ClientId, SubRef}),
                                                    {reply, ok, refresh_active(SubRef, State1)};
                                                {error, Reason} ->
                                                    {reply, {error, {persist_subs, Reason}}, State1}
                                            end;
                                        {[], false} ->
                                            %% Last ordinary member left: the entity, its cursors,
                                            %% its Router entry and its files all go (ADR-019 §19.2).
                                            _ = broker_router:unregister(SubRef),
                                            ok = broker_subscription_files:delete_subscription(SubRef),
                                            remove_local(SubRef),
                                            true = ets:delete(?MEMBERS, {ClientId, SubRef}),
                                            {reply, ok, drop_dirty(SubRef, State1)};
                                        {Remaining, _QueueOwned} when Remaining =/= [] ->
                                            Info1 = Info#{consumers => Remaining},
                                            case persist_entity(SubRef, Info1) of
                                                ok ->
                                                    true = ets:insert(?ENTITIES, {SubRef, Info1}),
                                                    true = ets:delete(?MEMBERS, {ClientId, SubRef}),
                                                    {reply, ok, refresh_active(SubRef, State1)};
                                                {error, Reason} ->
                                                    {reply, {error, {persist_subs, Reason}}, State1}
                                            end
                                    end
                    end
            end
    end;

handle_call({ack, SubRef, PartitionId, Offset, Consumer, Generation}, _From,
            State) when is_integer(Generation) ->
    case generation(SubRef) =:= Generation of
        true -> handle_call({ack, SubRef, PartitionId, Offset, Consumer},
                            _From, State);
        false -> {reply, {error, {stale_generation, SubRef, Generation}}, State}
    end;
handle_call({ack, SubRef, PartitionId, Offset, Consumer}, _From, State) ->
    case ets:lookup(?CURSORS, {SubRef, PartitionId}) of
        [] ->
            {reply, ok, State};
        [{_, Row}] ->
            case cluster_flag() of
                false ->
                    {ok, State1} = ack_local(SubRef, PartitionId, Offset,
                                             Consumer, Row, State),
                    {reply, ok, State1};
                true ->
                    case ack_via_ra(SubRef, PartitionId, Offset, Consumer, State) of
                        {ok, State1} -> {reply, ok, State1};
                        {error, _} = Error -> {reply, Error, State}
                    end
            end
    end;

handle_call({claim, SubRef = {_Kind, _, _}, PartitionId, Max, Consumer,
             Generation, Excluded}, _From, State)
  when is_integer(Generation), is_map(Excluded) ->
    case claim_member(SubRef, Consumer, Generation) of
        true -> claim_current(SubRef, PartitionId, Max, Consumer, Excluded, State);
        false -> {reply, {error, {stale_consumer, SubRef, Consumer}}, State}
    end;
handle_call({claim, SubRef = {_Kind, _, _}, PartitionId, Max, Consumer}, _From, State) ->
    case ets:lookup(?ENTITIES, SubRef) of
        [{_, #{queue_owned := true}}] ->
            {reply, {error, {generation_required, SubRef}}, State};
        _ ->
            claim_current(SubRef, PartitionId, Max, Consumer, #{}, State)
    end;

handle_call({release, SubRef = {_Kind, _, _}, PartitionId, Offsets, Consumer,
             Generation}, _From, State) when is_integer(Generation) ->
    case generation(SubRef) =:= Generation of
        true -> handle_call({release, SubRef, PartitionId, Offsets, Consumer},
                            _From, State);
        false -> {reply, {error, {stale_generation, SubRef, Generation}}, State}
    end;
handle_call({release, SubRef = {_Kind, _, _}, PartitionId, Offsets, Consumer}, _From, State) ->
    case ets:lookup(?CURSORS, {SubRef, PartitionId}) of
        [{_, #{kind := shared} = Row}] ->
            case cluster_flag() of
                false ->
                    %% Ownership-checked per offset inside the cursor module, so a
                    %% rollback cannot resurrect an offset that was acked in the
                    %% meantime (§19.5).
                    true = ets:insert(?CURSORS,
                                      {{SubRef, PartitionId},
                                       broker_cursor:rollback(Row, Offsets, Consumer)}),
                    {reply, ok, State};
                true ->
                    %% Flag on: the global assignment table is the truth, so a
                    %% release returns every unacked offset this consumer holds
                    %% on the partition to the pool (not just the named list) --
                    %% the consumer is done with this partition's batch.
                    case shared_release(SubRef, PartitionId, Consumer) of
                        {ok, _Released} ->
                            update_shared_mirror(SubRef, PartitionId),
                            {reply, ok, State};
                        {error, _} = Error ->
                            broker_metrics:inc(shared_rebalance_no_quorum),
                            {reply, Error, State}
                    end
            end;
        _ ->
            %% The row is gone (subscription left) or not shared: nothing to
            %% return, and the caller is retiring this ref anyway.
            {reply, ok, State}
    end;

handle_call({retry, SubRef = {_Kind, _, _}, PartitionId, Offset, Consumer}, _From,
            State) ->
    {reply, ok, retry_delivery(SubRef, PartitionId, Offset, Consumer, State)};

handle_call({inflight, ClientId, Term}, _From, State) ->
    true = ets:insert(?INFLIGHT, {ClientId, Term}),
    State1 = mark_inflight_dirty(ClientId, State),
    {reply, ok, maybe_flush_inflight(ClientId, State1)};

handle_call({attach, ClientId, Pid, Persist}, _From, State) ->
    %% `{ok, PrevPid | undefined}': the takeover signal the new conn sends to
    %% Prev itself — this process must not touch the old socket (K10's pid
    %% guard stays the authority on eviction). The same-pid case answers
    %% `undefined' so a re-attach never tells a conn to kill itself, and the
    %% replaced row's monitor is released here (ref leak otherwise).
    Prev = case ets:lookup(?ATTACHMENTS, ClientId) of
               [{_, #{pid := Pid, ref := _StillValid}}] ->
                   undefined;
               [{_, #{pid := OldPid, ref := OldRef}}] ->
                   _ = erlang:demonitor(OldRef, [flush]),
                   OldPid;
               [] ->
                   undefined
           end,
    true = ets:insert(?ATTACHMENTS,
                      {ClientId, #{pid => Pid,
                                   ref => erlang:monitor(process, Pid),
                                   persist => Persist}}),
    {reply, {ok, Prev}, refresh_all_active(subs_of(ClientId), State)};

handle_call({detach, ClientId, Pid}, _From, State) ->
    {ok, State1} = do_detach(ClientId, Pid, State),
    {reply, ok, State1};

handle_call(Request, _From, State) ->
    {stop, {unexpected_call, Request}, State}.

%% @doc MQ-11: the per-consumer fair-share quota for a shared claim.
%%
%% `shared_per_consumer_max > 0' is a fixed cap an operator sets for a predictable
%% ceiling. Otherwise the window is split evenly across the group's consumers:
%% `max(1, Limit div N)'. N is read from the `?ENTITIES' consumers list; with no
%% consumers it degenerates to the whole `Limit' (a single implicit consumer),
%% which is the pre-MQ-11 behaviour. The quotient floors, so N consumers never
%% over-allocate the window -- when the window fills, the group (not one slow
%% consumer) holds it, and a consumer that stops claiming frees its share for
%% the others.
-spec shared_per_consumer_quota(term(), pos_integer()) -> pos_integer().
shared_per_consumer_quota(SubRef, Limit) ->
    case application:get_env(broker_subscription, shared_per_consumer_max, 0) of
        Fixed when is_integer(Fixed), Fixed > 0 ->
            max(1, Fixed);
        _ ->
            case consumers_of(SubRef) of
                [] -> Limit;
                Consumers -> max(1, Limit div length(Consumers))
            end
    end.

%% @doc The `consumers' list for a shared subscription, or `[]' when the entity
%% is gone (the subscription left between the pull tick and this call). A
%% missing entity must not crash a claim: it falls back to the whole window.
-spec consumers_of(term()) -> [term()].
consumers_of(SubRef) ->
    case ets:lookup(?ENTITIES, SubRef) of
        [{_, #{consumers := Consumers}}] -> Consumers;
        _ -> []
    end.

claim_current(SubRef, PartitionId, Max, Consumer, Excluded, State) ->
    case ets:lookup(?CURSORS, {SubRef, PartitionId}) of
        [] ->
            {reply, {error, {no_cursor_for_partition, SubRef, PartitionId}}, State};
        [{_, #{kind := Kind}}] when Kind =/= shared ->
            {reply, {error, wrong_kind}, State};
        [{_, Row}] ->
            #{shared_state_max := Limit} = State,
            case cluster_flag() of
                false ->
                    claim_local(SubRef, PartitionId, Max, Consumer, Excluded,
                                Row, Limit, State);
                true ->
                    claim_via_ra(SubRef, PartitionId, Max, Consumer, Excluded,
                                 Row, Limit, State)
            end
    end.

handle_cast(Msg, State) ->
    {stop, {unexpected_cast, Msg}, State}.

%% A DOWN whose (Pid, Ref) matches no attachment is a late death notice for an
%% already-detached or already-replaced connection: the pid guard in do_detach
%% is what keeps an old takeover'd process's DOWN from evicting the new
%% attachment (K10).
handle_info({'DOWN', Ref, process, Pid, _Reason}, State) ->
    case ets:foldr(fun({ClientId, #{pid := P, ref := R}}, Acc) ->
                           case {P, R} of
                               {Pid, Ref} -> ClientId;
                               _ -> Acc
                           end
                   end, undefined, ?ATTACHMENTS) of
        undefined ->
            {noreply, State};
        ClientId ->
            {ok, State1} = do_detach(ClientId, Pid, State),
            {noreply, State1}
    end;

handle_info(cursor_tick, State) ->
    %% K6, the rigid order: every dirty cursor file first, aggregation second.
    State1 = flush_all_dirty_cursors(State),
    State2 = compute_committed(State1),
    _ = sample_gauges(State2),
    {noreply, rearm(cursor_tick, State2)};

handle_info(retry_tick, State) ->
    {noreply, rearm(retry_tick, sweep_retries(State))};

handle_info(inflight_tick, State) ->
    {noreply, rearm(inflight_tick, flush_all_dirty_inflight(State))};

handle_info(_Info, State) ->
    {noreply, State}.

%%%_* RQ-12 destination-aware count / purge ------------------------------------

%% Scan all partitions before changing any row. Pages are bounded by the WAL
%% read size and each captured high watermark; only the small plan is retained.
%% The planning pass also simulates purge algebra so overflow fails before the
%% commit pass. RA mode still re-checks each page at its serialized apply point.
scan_destination(SubRef, Destination, Mutate, State) ->
    case ets:lookup(?ENTITIES, SubRef) of
        [] ->
            {error, {unknown_subscription, SubRef}};
        [{_, #{kind := shared, tenant_id := Tenant}}] ->
            #{shared_state_max := Limit} = State,
            case plan_destination(SubRef, Destination, Tenant, Mutate, Limit,
                                  maps:get(partitions, State), 0, [], State) of
                {ok, _Count, Plans} when Mutate ->
                    apply_purge_plans(SubRef, Destination, Tenant, Plans, 0, State);
                {ok, Count, _Plans} ->
                    {ok, Count, State};
                {error, _} = Error ->
                    Error
            end;
        _ ->
            {error, wrong_kind}
    end.

plan_destination(_SubRef, _Destination, _Tenant, _Mutate, _Limit,
                 [], Count, Plans, _State) ->
    {ok, Count, lists:reverse(Plans)};
plan_destination(SubRef, Destination, Tenant, Mutate, Limit,
                 [P | Ps], Count, Plans, State) ->
    case plan_partition(SubRef, Destination, Tenant, Mutate, Limit, P, State) of
        {ok, N, Plan} ->
            plan_destination(SubRef, Destination, Tenant, Mutate, Limit,
                             Ps, Count + N, [Plan | Plans], State);
        {error, _} = Error ->
            Error
    end.

plan_partition(SubRef, Destination, Tenant, Mutate, Limit, P, _State) ->
    case ets:lookup(?CURSORS, {SubRef, P}) of
        [] ->
            {error, {no_cursor_for_partition, SubRef, P}};
        [{_, Row}] ->
            case broker_queue:watermarks(P) of
                {ok, _Committed, High} ->
                    case plan_records(P, broker_cursor:next_read(Row), High,
                                      Destination, Tenant, Mutate, Limit, Row, 0) of
                        {ok, N, _Projected} -> {ok, N, {P, Row, High}};
                        {error, _} = Error -> Error
                    end;
                {error, Reason} ->
                    {error, {watermark, P, Reason}}
            end
    end.

plan_records(_P, From, High, _Destination, _Tenant, _Mutate, _Limit, Row, Count)
  when From >= High ->
    {ok, Count, Row};
plan_records(P, From, High, Destination, Tenant, Mutate, Limit, Row, Count) ->
    case read_page(P, From, High, Destination, Tenant) of
        {ok, Ready, Other, Next} ->
            case Mutate of
                false ->
                    N = broker_cursor:ready_count(Row, Ready),
                    plan_records(P, Next, High, Destination, Tenant, false,
                                 Limit, Row, Count + N);
                true ->
                    case broker_cursor:purge_ready(Row, Ready, Other, Limit) of
                        {ok, N, Row1} ->
                            plan_records(P, Next, High, Destination, Tenant,
                                         true, Limit, Row1, Count + N);
                        {error, overflow} = Error ->
                            Error
                    end
            end;
        {error, _} = Error ->
            Error
    end.

apply_purge_plans(_SubRef, _Destination, _Tenant, [], Count, State) ->
    {ok, Count, State};
apply_purge_plans(SubRef, Destination, Tenant, [{P, Row, High} | Ps], Count, State) ->
    case cluster_flag() of
        false ->
            case stage_local_purge(P, Destination, Tenant,
                                   broker_cursor:next_read(Row), High, Row, Count,
                                   maps:get(shared_state_max, State)) of
                {ok, N, Row1} ->
                    {ok, N1, State1} = commit_local_purge(SubRef, P, Row, Row1,
                                                         N, State),
                    apply_purge_plans(SubRef, Destination, Tenant, Ps, N1, State1);
                {error, Reason} ->
                    {error, Reason, State}
            end;
        true ->
            case purge_record_pages(SubRef, P, Destination, Tenant,
                                    broker_cursor:next_read(Row), High, Count, State) of
                {ok, N, State1} ->
                    apply_purge_plans(SubRef, Destination, Tenant, Ps, N, State1);
                {error, Reason, State1} ->
                    {error, Reason, State1}
            end
    end.

stage_local_purge(_P, _Destination, _Tenant, From, High, Row, Count, _Limit)
  when From >= High ->
    {ok, Count, Row};
stage_local_purge(P, Destination, Tenant, From, High, Row, Count, Limit) ->
    case read_page(P, From, High, Destination, Tenant) of
        {ok, Ready, Other, Next} ->
            case broker_cursor:purge_ready(Row, Ready, Other, Limit) of
                {ok, N, Row1} ->
                    stage_local_purge(P, Destination, Tenant,
                                      Next, High, Row1, Count + N, Limit);
                {error, Reason} ->
                    {error, Reason}
            end;
        {error, Reason} ->
            {error, Reason}
    end.

cursor_snapshot(SubRef) ->
    maps:from_list([{{S, P}, Row}
                    || {{S, P}, Row} <- ets:match_object(?CURSORS,
                                                          {{SubRef, '_'}, '_'})]).

restore_cursor_snapshot(SubRef, Snapshot) ->
    lists:foreach(fun({{S, P}, _}) -> true = ets:delete(?CURSORS, {S, P}) end,
                  ets:match_object(?CURSORS, {{SubRef, '_'}, '_'})),
    true = ets:insert(?CURSORS, maps:to_list(Snapshot)),
    ok.

commit_local_purge(SubRef, P, Expected, Row, Count, State) ->
    [{_, Expected}] = ets:lookup(?CURSORS, {SubRef, P}),
    true = ets:insert(?CURSORS, {{SubRef, P}, Row}),
    State1 = case Row =:= Expected of
                 true -> State;
                 false -> mark_cursor_dirty(SubRef, State)
             end,
    {ok, Count, State1}.

purge_record_pages(_SubRef, _P, _Destination, _Tenant, From, High, Count, State)
  when From >= High ->
    {ok, Count, State};
purge_record_pages(SubRef, P, Destination, Tenant, From, High, Count, State) ->
    case read_page(P, From, High, Destination, Tenant) of
        {ok, Ready, Other, Next} ->
            case purge_partition(SubRef, P, Ready, Other, State) of
                {ok, N, State1} ->
                    purge_record_pages(SubRef, P, Destination, Tenant,
                                       Next, High, Count + N, State1);
                {error, Reason, State1} ->
                    {error, Reason, State1}
            end;
        {error, Reason} ->
            {error, Reason, State}
    end.

read_page(P, From, High, Destination, Tenant) ->
    %% High is reserved, not a readability guarantee: an allocated but not yet
    %% indexed WAL record must fail the scan rather than survive the purge.
    case broker_queue:read_from(P, From, 256) of
        {ok, [], _Next} ->
            {error, {purge_scan_incomplete, P, From, High}};
        {ok, Page, Next} when is_list(Page), Next > From ->
            Bounded = [{O, Msg} || {O, Msg} <- Page, O < High],
            {Ready, Other} =
                lists:foldl(
                  fun({O, Msg}, {R, S}) ->
                          case Msg#broker_message.destination =:= Destination andalso
                               (Tenant =:= <<"*">> orelse
                                Msg#broker_message.tenant_id =:= Tenant) of
                              true -> {[O | R], S};
                              false -> {R, [O | S]}
                          end
                  end, {[], []}, Bounded),
            Next1 = min(Next, High),
            case Bounded =/= [] orelse Next1 > From of
                true -> {ok, Ready, Other, Next1};
                false -> {error, {purge_scan_stalled, P, From}}
            end;
        {error, Reason} ->
            {error, {purge_scan_failed, P, Reason}};
        _ ->
            {error, {purge_scan_stalled, P, From}}
    end.

purge_partition(SubRef, P, Ready, Other, State) ->
    #{shared_state_max := Limit} = State,
    case cluster_flag() of
        false ->
            case ets:lookup(?CURSORS, {SubRef, P}) of
                [{_, Row}] ->
                    case broker_cursor:purge_ready(Row, Ready, Other, Limit) of
                        {ok, N, Row1} ->
                            true = ets:insert(?CURSORS, {{SubRef, P}, Row1}),
                            State1 = case Row1 =:= Row of
                                         true -> State;
                                         false -> mark_cursor_dirty(SubRef, State)
                                     end,
                            {ok, N, State1};
                        {error, Reason} ->
                            {error, Reason, State}
                    end;
                [] ->
                    {error, {no_cursor_for_partition, SubRef, P}, State}
            end;
        true ->
            State1 = mark_cursor_dirty(SubRef, State),
            case shared_purge(SubRef, P, Ready, Other, Limit) of
                {ok, N} ->
                    update_shared_mirror(SubRef, P),
                    {ok, N, State1};
                {error, Reason} ->
                    {error, Reason, State1}
            end
    end.

%%%_* MQ-15 shared claim/ack helpers ------------------------------------------
%%
%% Standalone (not inside the handle_call/3 clause chain): the flag-off branch
%% is the pre-MQ-15 worker-local path, kept verbatim; the flag-on branch routes
%% the decision through the ra metadata group and mirrors the committed row back.

%% Flag off (default): the pre-MQ-15 worker-local grab-next-free claim, verbatim.
claim_local(SubRef, PartitionId, Max, Consumer, Excluded, Row, Limit, State) ->
    case broker_queue:watermarks(PartitionId) of
        {ok, _Committed, High} ->
            Blocked = broker_cursor:blocked(Row, now_ms(), High),
            PerConsumerMax = shared_per_consumer_quota(SubRef, Limit),
            case broker_cursor:claim(Row, Max, High, Consumer, Limit,
                                     Blocked, PerConsumerMax, Excluded) of
                {ok, [], _Row1} ->
                    %% The tail: not an error, and not a claim either.
                    {reply, {ok, []}, State};
                {ok, quota_hit, _Row1} ->
                    %% MQ-11: this consumer hit its own fair share but the group
                    %% window still has room. Other consumers can keep claiming.
                    broker_metrics:inc(shared_consumer_quota_hit),
                    {reply, {ok, []}, State};
                {ok, Offsets, Row1} ->
                    true = ets:insert(?CURSORS, {{SubRef, PartitionId}, Row1}),
                    broker_metrics:inc(shared_claims),
                    {reply, {ok, Offsets}, State};
                {error, overflow} ->
                    broker_metrics:inc(shared_window_full),
                    {reply, {error, overflow}, State}
            end;
        {error, Reason} ->
            %% The pull loop degrades to `idle' this round and retries on the poll
            %% tick; a watermark read must not crash a connection (§19.1).
            {reply, {error, {watermark, PartitionId, Reason}}, State}
    end.

%% Flag on: the assignment decision lives in the ra metadata group. The local
%% `?CURSORS' row becomes a read-only mirror of the committed table; the `Blocked'
%% set is computed from that mirror as in the local path (it carries the global
%% `assigned' after the previous `update_shared_mirror').
claim_via_ra(SubRef, PartitionId, Max, Consumer, Excluded, Row, Limit, State) ->
    case broker_queue:watermarks(PartitionId) of
        {ok, _Committed, High} ->
            Blocked = broker_cursor:blocked(Row, now_ms(), High),
            PerConsumerMax = shared_per_consumer_quota(SubRef, Limit),
            case shared_claim(SubRef, PartitionId, Consumer,
                              Max, High, Blocked, PerConsumerMax, Excluded) of
                {ok, Offsets} when is_list(Offsets) ->
                    update_shared_mirror(SubRef, PartitionId),
                    broker_metrics:inc(shared_claims),
                    {reply, {ok, Offsets}, State};
                {ok, quota_hit} ->
                    %% This consumer hit its own share while the group has room.
                    %% §4.1(b): on flag-on, check the group's imbalance and reclaim
                    %% from the most-loaded to the least-loaded consumer if past the
                    %% hysteresis + cooldown (reuses the poll tick, no new process).
                    maybe_rebalance(SubRef, PartitionId, Consumer),
                    broker_metrics:inc(shared_consumer_quota_hit),
                    {reply, {ok, []}, State};
                {error, overflow} ->
                    broker_metrics:inc(shared_window_full),
                    {reply, {error, overflow}, State};
                {error, _} = Error ->
                    broker_metrics:inc(shared_rebalance_no_quorum),
                    {reply, Error, State}
            end;
        {error, Reason} ->
            {reply, {error, {watermark, PartitionId, Reason}}, State}
    end.

%% Pull the committed assignment row for `{SubRef, PartitionId}' back from the ra
%% cache mirror into the local `?CURSORS' row, so the next `Blocked' compute and
%% the read path see the cluster-wide assignment, not a stale local copy.
update_shared_mirror(SubRef, PartitionId) ->
    case broker_cluster_cache:shared_assignment(SubRef, PartitionId) of
        {ok, MirrorRow} ->
            true = ets:insert(?CURSORS, {{SubRef, PartitionId}, MirrorRow}),
            ok;
        not_found ->
            ok
    end.

%% Flag off (default): the pre-MQ-15 ack against the worker-local row.
ack_local(SubRef, PartitionId, Offset, Consumer, Row, State) ->
    case ack_row(Row, Offset, Consumer) of
        unowned ->
            broker_metrics:inc(shared_ack_unowned),
            {ok, State};
        {ok, Row1} ->
            true = ets:insert(?CURSORS, {{SubRef, PartitionId}, Row1}),
            State2 = absorb_advance(SubRef, delta(Row, Row1), State),
            _ = maybe_account_dlq_consume(SubRef, PartitionId, Offset),
            {ok, State2}
    end.

%% Flag on: the ack is applied in the ra metadata group (advancing the committed
%% read point cluster-wide), then mirrored back into the local row.
ack_via_ra(SubRef, PartitionId, Offset, Consumer, State) ->
    case shared_ack(SubRef, PartitionId, Offset, Consumer) of
        {ok, _Low} ->
            update_shared_mirror(SubRef, PartitionId),
            _ = maybe_account_dlq_consume(SubRef, PartitionId, Offset),
            {ok, State};
        {error, unowned} ->
            broker_metrics:inc(shared_ack_unowned),
            {ok, State};
        {error, _} = Error ->
            broker_metrics:inc(shared_rebalance_no_quorum),
            Error
    end.

terminate(_Reason, State) ->
    %% Best effort only: this runs while the application is being stopped, and
    %% `broker_queue' may already be gone. The §5.3 bound that the batched tiers
    %% promise is against *crash*, not against a clean shutdown that lost a
    %% tick -- and a failed write here is indistinguishable from that bound.
    try
        _ = flush_all_dirty_cursors(State),
        _ = flush_all_dirty_inflight(State)
    catch
        _:_ -> ok
    end,
    ok.

%%%_* Boot: steps 2 + 3 ------------------------------------------------------

boot(Partitions) ->
    %% ADR-019 §19.4: migration first, then the orphan sweep, then the load. A
    %% directory that is half v1 is refused rather than served with a smaller
    %% subscription set.
    case broker_subscription_files:migrate_v1() of
        ok ->
            ok = broker_subscription_files:prune_orphan_cursors(),
            boot_subscriptions(Partitions);
        {error, Reason} ->
            %% Same wrapper the load path uses: a corrupt session file is one
            %% refusal whatever stage noticed it.
            {error, {session_scan, Reason}}
    end.

boot_subscriptions(Partitions) ->
    case {live_watermarks(Partitions), broker_subscription_files:list_subscriptions()} of
        {{ok, Watermarks}, {ok, Subs}} ->
            LastCommitted = maps:from_list([{P, C} || {P, {C, _High}} <- Watermarks]),
            WM = maps:from_list([{P, High} || {P, {_C, High}} <- Watermarks]),
            case load_entities(Subs, Partitions, WM, []) of
                {ok, Refs} ->
                    case backfill(Refs) of
                        ok ->
                            load_all_inflight(),
                            {ok, LastCommitted};
                        {error, Reason} -> {error, Reason}
                    end;
                {error, Reason} ->
                    {error, Reason}
            end;
        {{error, Reason}, _} ->
            {error, Reason};
        {_, {error, Reason}} ->
            {error, {session_scan, Reason}}
    end.

live_watermarks(Partitions) ->
    live_watermarks(Partitions, []).

live_watermarks([P | Rest], Acc) ->
    case broker_queue:watermarks(P) of
        {ok, Committed, High} -> live_watermarks(Rest, [{P, {Committed, High}} | Acc]);
        {error, Reason} -> {error, {watermark, P, Reason}}
    end;
live_watermarks([], Acc) ->
    {ok, lists:reverse(Acc)}.

%% Step 2: entities + members + cursors from disk. The rule per (SubRef,
%% PartitionId): `.cursors' if it carries the key, else the init anchor embedded
%% in `.subs' (K5) -- never `Committed', never 0, never a fresh High for a
%% partition the subscription already had (that would rewind past acks or skip
%% past un-acknowledged backlog). A partition missing from *both* files is one
%% that did not exist when the subscription was made; it anchors at the live
%% tail, which is what subscribing to it today would do.
load_entities([{SubRef, Body} | Rest], Partitions, WM, Refs) ->
    case load_subscription(SubRef, Body, Partitions, WM) of
        {ok, Ref} -> load_entities(Rest, Partitions, WM, Refs ++ [Ref]);
        {error, Reason} -> {error, {SubRef, Reason}}
    end;
load_entities([], _Partitions, _WM, Refs) ->
    {ok, Refs}.

load_subscription(SubRef, Body, Partitions, WM) ->
    case broker_subscription_files:read_cursors(SubRef) of
        {ok, Flushed0} ->
            try
                #{kind := Kind, filter := Filter, consumers := Consumers,
                  init_cursors := InitCursors} = Body,
                true = ets:insert(?ENTITIES, {SubRef, Body}),
                lists:foreach(fun(C) -> true = ets:insert(?MEMBERS, {{C, SubRef}}) end,
                              Consumers),
                Init = maps:from_list(InitCursors),
                Flushed = flushed_rows(SubRef, Flushed0),
                lists:foreach(
                  fun(P) ->
                      Row = restored_row(Kind, P, Flushed, Init, WM),
                      true = ets:insert(?CURSORS, {{SubRef, P}, Row})
                  end, Partitions),
                {ok, {SubRef, Filter, maps:get(tenant_id, Body, <<"*">>)}}
            catch
                Class:Reason -> {error, {load_failed, Class, Reason}}
            end;
        {error, Reason} ->
            {error, {cursors_file, Reason}}
    end.

flushed_rows(_SubRef, none) ->
    #{};
flushed_rows(SubRef, #{rows := Rows}) when is_map(Rows) ->
    maps:from_list([{P, Row} || {P, Row} <- maps:to_list(Rows),
                                is_map(Row), maps:get(kind, Row) =:= element(1, SubRef)]).

restored_row(Kind, P, Flushed, Init, WM) ->
    case Flushed of
        #{P := Row} ->
            %% `assigned' never reached the disk (§19.3), so a shared row comes
            %% back with its claim list empty: everything un-acked is owed again.
            broker_cursor:restore(Row);
        _ ->
            %% `.cursors' has no row for this partition: fall back to the init
            %% anchor inside `.subs' (K5), then to the live tail.
            Offset = case Init of
                         #{P := I} -> I;
                         _ -> maps:get(P, WM, 0)
                     end,
            new_row(Kind, Offset)
    end.

new_row(shared, Offset) -> broker_cursor:new_shared(Offset);
new_row(Kind, Offset) -> broker_cursor:new_plain(Kind, Offset).

%% In-flight blobs are client-keyed and independent of the subscription scan
%% (§19.3), so they load once per client after the entities are in place.
load_all_inflight() ->
    %% S2.5 (ADR-017): a v5 session whose Expiry Interval elapsed while the
    %% broker was down must not come back as `session_present=1'. The deadline
    %% is stamped by the connection at disconnect; boot is the only place that
    %% can enforce it before a client asks. Expired sessions are torn down
    %% (disk first, then Router, then memory -- same order as clean_session).
    Clients = all_clients(),
    Expired = [C || C <- Clients, inflight_expired(C)],
    lists:foreach(
      fun(ClientId) ->
              log_expired(ClientId),
              _ = teardown_session(ClientId, #{cursor_dirty => #{},
                                               inflight_dirty => #{}})
      end, Expired),
    lists:foreach(
      fun(ClientId) ->
              case broker_subscription_files:read_inflight(ClientId) of
                  {ok, none} -> ok;
                  {ok, Term} -> true = ets:insert(?INFLIGHT, {ClientId, Term})
              end
      end, Clients -- Expired).

inflight_expired(ClientId) ->
    case broker_subscription_files:read_inflight(ClientId) of
        {ok, Term} when is_map(Term) ->
            case maps:get(session_expires_at, Term, undefined) of
                At when is_integer(At) ->
                    At =< erlang:system_time(millisecond);
                _ ->
                    false
            end;
        _ ->
            false
    end.

log_expired(ClientId) ->
    logger:info("broker_subscription: session expired at boot ~p", [ClientId]).

all_clients() ->
    lists:usort([C || {{C, _SubRef}} <- ets:tab2list(?MEMBERS)]).

%% Step 3: backfill the Router index. `already_registered' is ok (K8): the
%% crash window that orphans a Router entry ends with exactly this file on disk
%% and this SubRef still indexed, and refusing to boot over it would let a
%% bookkeeping gap in one layer take down another.
backfill([{SubRef, Filter, Tenant} | Rest]) ->
    case broker_router:register(Filter, SubRef, #{tenant_id => Tenant}) of
        ok -> backfill(Rest);
        {error, {already_registered, SubRef}} -> backfill(Rest);
        {error, Reason} -> {error, {backfill, SubRef, Reason}}
    end;
backfill([]) ->
    ok.

%%%_* subscribe / join -------------------------------------------------------

reply_resubscribe(SubRef = {_Kind, _Key, _Filter}, QoS, State) ->
    [{SubRef, Info}] = ets:lookup(?ENTITIES, SubRef),
    Info1 = Info#{qos => QoS},
    case persist_entity(SubRef, Info1) of
        ok ->
            true = ets:insert(?ENTITIES, {SubRef, Info1}),
            {reply, {ok, SubRef}, State};
        {error, Reason} ->
            {reply, {error, {persist_subs, Reason}}, State}
    end.

reply_new_subscribe(SubRef, Info, State) ->
    #{filter := Filter} = Info,
    SubOpts = #{qos => maps:get(qos, Info),
                tenant_id => maps:get(tenant_id, Info, <<"*">>)},
    case broker_router:register(Filter, SubRef, SubOpts) of
        Result when Result =:= ok;
                    Result =:= {error, {already_registered, SubRef}} ->
            reply_new_subscribe2(SubRef, Info, State);
        {error, Reason} ->
            {reply, {error, {router_register, Reason}}, State}
    end.

reply_new_subscribe2(SubRef = {Kind, _, _}, Info, State) ->
    #{partitions := Partitions} = State,
    %% ADR-034 D5: `shared' claims offsets from a worker-local row, so two nodes
    %% would each hand out the same offset. Refuse instead of duplicating.
    case cross_node_subscribe_ok(Kind, Partitions) of
        ok ->
            new_subscribe_cursors(SubRef, Info, Partitions, State);
        {error, Reason} ->
            _ = broker_router:unregister(SubRef),
            {reply, {error, Reason}, State}
    end.

%% RQ-01 (`anchor => earliest`) still decides where a new cursor starts, so the
%% cross-node guard above is a gate on top of the same cursor initialisation,
%% not a second one.
new_subscribe_cursors(SubRef, Info, Partitions, State) ->
    case init_cursors(Info, Partitions) of
        {ok, InitCursors} ->
            Full = Info#{init_cursors => InitCursors,
                         created_at => erlang:system_time(millisecond)},
            case persist_entity(SubRef, Full) of
                ok ->
                    true = ets:insert(?ENTITIES, {SubRef, Full}),
                    lists:foreach(
                      fun(C) -> true = ets:insert(?MEMBERS, {{C, SubRef}}) end,
                      maps:get(consumers, Full)),
                    Kind = maps:get(kind, Full),
                    lists:foreach(
                      fun({P, Offset}) ->
                          true = ets:insert(?CURSORS,
                                            {{SubRef, P}, new_row(Kind, Offset)})
                      end, InitCursors),
                    {reply, {ok, SubRef}, refresh_active(SubRef, State)};
                {error, Reason} ->
                    %% Roll the Router back so a rejected subscribe leaves no
                    %% trace anywhere: the K8 orphan tolerance exists for
                    %% crashes, not for refusals we could have prevented.
                    _ = broker_router:unregister(SubRef),
                    {reply, {error, {persist_subs, Reason}}, State}
            end;
        {error, Reason} ->
            _ = broker_router:unregister(SubRef),
            {reply, {error, {watermarks, Reason}}, State}
    end.

%% RQ-01: `anchor => earliest' (AMQP queues) anchors every partition at 0 so a
%% consumer that joins after the messages were written still reads them; the
%% default `tail' keeps the §4.6 no-replay contract (MQTT/NATS/WS). The anchor
%% rides `Info' into `.subs', so the boot restore (`restored_row/5') keeps the
%% same origin for partitions born after the subscribe.
init_cursors(Info, Partitions) ->
    case maps:get(anchor, Info, tail) of
        %% Log offsets are 1-based: the first slot ever written is 1.
        earliest -> {ok, [{P, 1} || P <- Partitions]};
        _ -> tail_offsets(Partitions, [])
    end.

anchor_opt(Opts) ->
    case maps:get(anchor, Opts, tail) of
        earliest -> earliest;
        _ -> tail
    end.

tail_offsets([P | Rest], Acc) ->
    case broker_queue:watermarks(P) of
        {ok, _Committed, High} -> tail_offsets(Rest, [{P, High} | Acc]);
        {error, Reason} -> {error, {P, Reason}}
    end;
tail_offsets([], Acc) ->
    {ok, lists:reverse(Acc)}.

%% ADR-034 D5: with cross-node delivery on, a `shared' group is refused unless
%% this node owns every partition it covers. `claim/4' distributes offsets from
%% a worker-local ETS row, so two nodes claiming independently would deliver the
%% same offset twice -- a violation that is silent, not an error. Exclusive and
%% failover are correct across nodes (one reader, cursor-local), so they are
%% untouched.
cross_node_subscribe_ok(Kind, _Partitions) when Kind =/= shared ->
    ok;
cross_node_subscribe_ok(shared, Partitions) ->
    cross_node_shared_decision(shared, Partitions).

%% MQ-15: the cross-node shared gate. Off (default), the worker-local claim path
%% would let two nodes hand out the same offset, so a shared subscription that
%% spans partitions owned by other nodes is refused exactly as before ADR-034
%% -- zero regression. On, the assignment lives in the ra metadata group (one
%% truth, single-threaded apply), so a cross-owner partition is safe: the claim
%% is serialised cluster-wide. If the ra metadata group is not running we still
%% refuse -- accepting a cross-node shared group we cannot serialize would be the
%% very duplicate delivery MQ-15 exists to remove.
cross_node_shared_decision(shared, Partitions) ->
    case cluster_flag() of
        false ->
            case persistent_term:get({broker_subscription, owner}, undefined) of
                Owner when is_function(Owner, 1) ->
                    case [P || P <- Partitions, not owner_is_self(Owner, P)] of
                        [] -> ok;
                        [P | _] -> {error, {cross_node_shared_unsupported, P}}
                    end;
                _ ->
                    ok
            end;
        true ->
            case ra_metadata_available() of
                true -> ok;
                false -> {error, {shared_rebalance_unavailable, no_meta}}
            end
    end;
cross_node_shared_decision(Kind, _Partitions) when Kind =/= shared ->
    ok.

%% Test seam: the cross-node shared decision as a plain value, so the worker
%% suite can assert the flag off/on behaviour without a running ra group.
-spec reply_new_subscribe_for_test(term(), [partition_id()]) -> ok | {error, term()}.
reply_new_subscribe_for_test(SubRef, Partitions) ->
    case element(1, SubRef) of
        Kind -> cross_node_shared_decision(Kind, Partitions)
    end.

cluster_flag() ->
    application:get_env(broker_subscription, cluster_shared_rebalance, false).

%% MQ-15 §4.1(b): threshold-triggered rebalance. Fired from the claim path when a
%% consumer hits its per-consumer quota (the group still has room, so someone else
%% is under-loaded). Reads the committed mirror for the group's `assigned', and if
%% the per-group imbalance (max held - min held) exceeds the hysteresis AND the
%% reclaim cooldown has elapsed, reclaims the most-loaded consumer's offsets beyond
%% the mean to the least-loaded one. Flag off (default) is a no-op: zero regression.
maybe_rebalance(SubRef, PartitionId, Overloaded) ->
    case cluster_flag() of
        false -> ok;
        true -> maybe_rebalance_via_ra(SubRef, PartitionId, Overloaded)
    end.

maybe_rebalance_via_ra(SubRef, PartitionId, _Overloaded) ->
    case broker_cluster_cache:shared_assignment(SubRef, PartitionId) of
        {ok, Row} ->
            Assigned = maps:get(assigned, Row, #{}),
            Counts = per_client_counts(Assigned),
            case maps:size(Counts) < 2 of
                true ->
                    ok;
                false ->
                    {FromId, MaxN} = max_client(Counts),
                    {ToId, MinN} = min_client(Counts),
                    Hyst = rebalance_hysteresis(),
                    Cooldown = rebalance_cooldown_ms(),
                    case MaxN - MinN > Hyst andalso
                         cooldown_elapsed(SubRef, PartitionId, Cooldown) of
                        true ->
                            Mean = mean_count(Counts),
                            Offsets = pick_overloaded(Assigned, FromId, MaxN, Mean),
                            case Offsets of
                                [] -> ok;
                                _ ->
                                    mark_reclaim(SubRef, PartitionId),
                                    _ = shared_reclaim(
                                          SubRef, PartitionId, FromId, ToId, Offsets),
                                    update_shared_mirror(SubRef, PartitionId),
                                    broker_metrics:inc(shared_reclaim),
                                    ok
                            end;
                        false ->
                            ok
                    end
            end;
        not_found ->
            ok
    end.

%% `Offset => ClientId' -> `#{ClientId => Held}'.
per_client_counts(Assigned) ->
    maps:fold(
      fun(_O, C, Acc) ->
              Acc#{C => maps:get(C, Acc, 0) + 1}
      end, #{}, Assigned).

max_client(Counts) -> max_client(maps:to_list(Counts), {undefined, 0}).
max_client([{C, N} | Rest], {_, Best}) when N > Best -> max_client(Rest, {C, N});
max_client([_ | Rest], Best) -> max_client(Rest, Best);
max_client([], Best) -> Best.

min_client(Counts) -> min_client(maps:to_list(Counts), {undefined, undefined}).
min_client([{C, N} | Rest], {_, Best}) when Best =:= undefined; N < Best ->
    min_client(Rest, {C, N});
min_client([_ | Rest], Best) -> min_client(Rest, Best);
min_client([], Best) -> Best.

mean_count(Counts) ->
    Total = maps:fold(fun(_C, N, Acc) -> Acc + N end, 0, Counts),
    Total div maps:size(Counts).

%% The `FromId' offsets beyond the mean, capped at a sane batch (never more than the
%% per-consumer window), reclaimed to the least-loaded consumer. Only offsets
%% `FromId' actually holds are chosen -- reclaim never invents an assignment.
pick_overloaded(Assigned, FromId, MaxN, Mean) ->
    Move = MaxN - Mean,
    case Move =< 0 of
        true -> [];
        false ->
            Cap = erlang:min(Move, MaxN),
            Held = lists:sort(
                     [O || {O, C} <- maps:to_list(Assigned), C =:= FromId]),
            lists:sublist(Held, Cap)
    end.

%% Reclaim cooldown, process-local: persistent_term `{..., last_reclaim}' holds the
%% last reclaim time per `{SubRef, PartitionId}'. No prior reclaim counts as elapsed.
cooldown_elapsed(SubRef, PartitionId, Cooldown) ->
    Key = {broker_subscription, last_reclaim, SubRef, PartitionId},
    case persistent_term:get(Key, undefined) of
        undefined -> true;
        Last -> now_ms() - Last >= Cooldown
    end.

mark_reclaim(SubRef, PartitionId) ->
    Key = {broker_subscription, last_reclaim, SubRef, PartitionId},
    try
        persistent_term:put(Key, now_ms())
    catch
        _:_ -> ok
    end,
    ok.

rebalance_hysteresis() ->
    application:get_env(broker_subscription, shared_rebalance_hysteresis, 2).

rebalance_cooldown_ms() ->
    application:get_env(broker_subscription, shared_rebalance_cooldown_ms, 5000).

%% MQ-15: record that `ClientId' on this node joined/left a shared group, so a
%% later node crash can release exactly the offsets that node's consumers held
%% (the nodedown handler queries `broker_cluster:shared_consumers_on/1'). Only
%% shared groups, only when the flag is on, and defensive: a missing ra group is
%% not fatal to a local join/leave.
track_shared_join(Kind, SubRef, ClientId) ->
    case Kind =:= shared andalso cluster_flag() of
        true ->
            try shared_join(SubRef, ClientId, node()) of
                {ok, _} -> ok;
                {error, _} = Error -> Error
            catch
                _:_ -> {error, shared_join_failed}
            end;
        false ->
            ok
    end.

track_shared_leave(Kind, SubRef, ClientId) ->
    case Kind =:= shared andalso cluster_flag() of
        true ->
            try shared_leave(SubRef, ClientId) of
                {ok, _} -> ok;
                {error, _} = Error -> Error
            catch
                _:_ -> {error, shared_leave_failed}
            end;
        false ->
            ok
    end.

%% Is the ra metadata group (the shared-assignment truth) running on this node?
%% ra registers the server under the local name `broker_cluster_meta' (the first
%% element of its `{broker_cluster_meta, Node}' id); absent, there is no group to
%% serialize a cross-node claim, so the gate refuses.
ra_metadata_available() ->
    whereis(broker_cluster_meta) =/= undefined.

owner_is_self(Owner, Partition) ->
    try Owner(Partition) of
        {ok, Node} -> Node =:= node();
        %% No ownership metadata means the single-node default: nobody is fenced,
        %% so the subscription is allowed (the same answer `route_op' gives).
        not_found -> true;
        _ -> false
    catch
        _:_ -> false
    end.

recreate_queue(SubRef, Queue, Tenant, State) ->
    Filter = <<"amqp/", Queue/binary>>,
    Info = #{kind => shared, key => Queue, filter => Filter, qos => 1,
             tenant_id => Tenant, consumers => [], anchor => earliest,
             queue_owned => true},
    case broker_router:register(Filter, SubRef,
                                #{qos => 1, tenant_id => Tenant}) of
        Result when Result =:= ok;
                    Result =:= {error, {already_registered, SubRef}} ->
            case new_queue_generation(SubRef) of
                {ok, Generation} ->
                    reply_new_subscribe2(
                      SubRef, Info#{generation => Generation}, State);
                {error, Reason} ->
                    _ = broker_router:unregister(SubRef),
                    {reply, {error, {cluster_restore, Reason}}, State}
            end;
        {error, Reason} ->
            {reply, {error, {router_register, Reason}}, State}
    end.

reconcile_queue_generation(SubRef, Generation) ->
    case cluster_flag() of
        false -> ok;
        true ->
            case broker_cluster:shared_restore(SubRef, Generation, #{}) of
                {ok, _} ->
                    lists:foreach(
                      fun({{S, P}, _Row}) when S =:= SubRef ->
                              update_shared_mirror(SubRef, P);
                         (_Entry) -> ok
                      end, ets:match_object(?CURSORS, {{SubRef, '_'}, '_'})),
                    ok;
                {error, {stale_generation, _, _, _}} -> stale;
                {error, {unknown_generation, _, _}} -> stale;
                {error, _} = Error -> Error
            end
    end.

new_queue_generation(SubRef) ->
    case cluster_flag() of
        false -> broker_subscription_files:next_generation(SubRef);
        true -> broker_cluster:shared_restore(SubRef, new, #{})
    end.

ensure_queue_generation(_SubRef, #{generation := Generation}, State) ->
    {ok, Generation, State};
ensure_queue_generation(SubRef, Info, State) ->
    case new_queue_generation(SubRef) of
        {ok, Generation} ->
            Info1 = Info#{generation => Generation},
            case persist_entity(SubRef, Info1) of
                ok ->
                    true = ets:insert(?ENTITIES, {SubRef, Info1}),
                    {ok, Generation, State};
                {error, Reason} ->
                    {reply, {error, {persist_subs, Reason}}, State}
            end;
        {error, Reason} ->
            {reply, {error, {cluster_restore, Reason}}, State}
    end.

queue_generation(SubRef) ->
    case ets:lookup(?ENTITIES, SubRef) of
        [{_, Info}] -> maps:get(generation, Info, undefined);
        [] -> undefined
    end.

claim_member(SubRef, Consumer, Generation) ->
    case ets:lookup(?ENTITIES, SubRef) of
        [{_, #{generation := Generation, consumers := Consumers}}] ->
            lists:member(Consumer, Consumers);
        _ -> false
    end.

shared_claim(SubRef, P, ClientId, Max, High, Blocked, PerConsumerMax, Excluded) ->
    case queue_generation(SubRef) of
        undefined ->
            broker_cluster:shared_claim(SubRef, P, ClientId, Max, High,
                                        Blocked, PerConsumerMax, Excluded,
                                        undefined);
        Gen ->
            broker_cluster:shared_claim(SubRef, P, ClientId, Max, High,
                                        Blocked, PerConsumerMax, Excluded, Gen)
    end.

shared_ack(SubRef, P, Offset, ClientId) ->
    case queue_generation(SubRef) of
        undefined -> broker_cluster:shared_ack(SubRef, P, Offset, ClientId);
        Gen -> broker_cluster:shared_ack(SubRef, P, Offset, ClientId, Gen)
    end.

shared_release(SubRef, P, ClientId) ->
    case queue_generation(SubRef) of
        undefined -> broker_cluster:shared_release(SubRef, P, ClientId);
        Gen -> broker_cluster:shared_release(SubRef, P, ClientId, Gen)
    end.

shared_purge(SubRef, P, Ready, Other, Limit) ->
    case queue_generation(SubRef) of
        undefined -> broker_cluster:shared_purge(SubRef, P, Ready, Other, Limit);
        Gen -> broker_cluster:shared_purge(SubRef, P, Ready, Other, Limit, Gen)
    end.

shared_reclaim(SubRef, P, FromId, ToId, Offsets) ->
    case queue_generation(SubRef) of
        undefined -> broker_cluster:shared_reclaim(SubRef, P, FromId, ToId,
                                                    Offsets);
        Gen -> broker_cluster:shared_reclaim(SubRef, P, FromId, ToId, Offsets,
                                             Gen)
    end.

shared_join(SubRef, ClientId, Node) ->
    case queue_generation(SubRef) of
        undefined -> broker_cluster:shared_join(SubRef, ClientId, Node);
        Gen -> broker_cluster:shared_join(SubRef, ClientId, Node, Gen)
    end.

shared_leave(SubRef, ClientId) ->
    case queue_generation(SubRef) of
        undefined -> broker_cluster:shared_leave(SubRef, ClientId);
        Gen -> broker_cluster:shared_leave(SubRef, ClientId, Gen)
    end.

persist_entity(SubRef, #{kind := Kind, key := Key, filter := Filter, qos := QoS,
                         consumers := Consumers, init_cursors := Init} = Info) ->
    Base = #{kind => Kind, key => Key, filter => Filter, qos => QoS,
             consumers => Consumers, init_cursors => Init,
             tenant_id => maps:get(tenant_id, Info, <<"*">>),
             created_at => maps:get(created_at, Info, 0)},
    broker_subscription_files:write_subs(
      SubRef, maps:merge(Base, maps:with([anchor, queue_owned, generation], Info))).

%%%_* unsubscribe / leave ---------------------------------------------------

remove_subscription(SubRef = {_Kind, _Key, _Filter}, State) ->
    case ets:lookup(?ENTITIES, SubRef) of
        [] ->
            {reply, ok, State};
        [{_, #{consumers := Consumers}}] ->
            %% Disk first, then Router, then memory: a crash between persist
            %% and unregister leaves a Router orphan the dispatch path skips
            %% (K8), whereas unregistering a still-persisted subscription first
            %% would silently stop delivering a sub that reboot brings back. A
            %% failed persist changes nothing anywhere.
            ok = broker_subscription_files:delete_subscription(SubRef),
            _ = broker_router:unregister(SubRef),
            remove_local(SubRef),
            lists:foreach(fun(C) -> true = ets:delete(?MEMBERS, {C, SubRef}) end,
                          Consumers),
            {reply, ok, drop_dirty(SubRef, State)}
    end.

prepare_shared_leave(Kind, SubRef, ClientId, State) ->
    case Kind =:= shared andalso cluster_flag() of
        true ->
            case track_shared_leave(Kind, SubRef, ClientId) of
                ok ->
                    lists:foreach(
                      fun({{S, P}, _Row}) when S =:= SubRef ->
                              update_shared_mirror(SubRef, P);
                         (_Entry) -> ok
                      end, ets:match_object(?CURSORS, {{SubRef, '_'}, '_'})),
                    {ok, State};
                {error, Reason} -> {error, Reason, State}
            end;
        false ->
            maybe_release(SubRef, ClientId, State)
    end.

%% A member's claimed-but-unacked offsets go back to the pool. Only shared rows
%% have assignments; the plain rows of a departed exclusive subscriber keep
%% their scalar cursor, which is the session that will resume.
maybe_release(SubRef, ClientId, State) ->
    lists:foldl(
      fun({{S, P}, Row}, Acc) when S =:= SubRef ->
              case maps:get(kind, Row, undefined) of
                  shared ->
                      case release_shared_member(S, P, ClientId) of
                          ok -> Acc;
                          {error, Reason} -> {error, Reason, State}
                      end;
                  _ -> Acc
              end;
         (_Entry, Acc) ->
              Acc
      end, {ok, State}, ets:match_object(?CURSORS, {{SubRef, '_'}, '_'})).

%% A leave/detach must release through the same authority as claim and purge.
%% Mutating only the local mirror in RA mode would strand the old owner's leases
%% after the queue's last consumer departed, so a later purge could not count
%% those now-ready records and another consumer could never reclaim them.
release_shared_member(SubRef, PartitionId, ClientId) ->
    case cluster_flag() of
        false ->
            [{_, Row}] = ets:lookup(?CURSORS, {SubRef, PartitionId}),
            true = ets:insert(?CURSORS,
                              {{SubRef, PartitionId},
                               broker_cursor:release(Row, ClientId)}),
            ok;
        true ->
            case shared_release(SubRef, PartitionId, ClientId) of
                {ok, _Released} ->
                    update_shared_mirror(SubRef, PartitionId),
                    ok;
                {error, _} = Error ->
                    broker_metrics:inc(shared_rebalance_no_quorum),
                    Error
            end
    end.

%%%_* ack / cursor aggregation ------------------------------------------------

%% A dead letter is consumed like any other message, but its depth gauge must
%% come back down. Only a subscription whose filter lives in the `$dlq'
%% namespace can ever receive one, so gate the probe there and leave the hot ack
%% path of ordinary subscriptions untouched.
maybe_account_dlq_consume({_Kind, _Key, Filter}, PartitionId, Offset)
  when is_binary(Filter) ->
    case broker_dlq:is_dlq_namespace(Filter) of
        true -> broker_dlq:on_consume(PartitionId, Offset);
        false -> ok
    end;
maybe_account_dlq_consume(_SubRef, _PartitionId, _Offset) ->
    ok.


ack_row(#{kind := shared} = Row, Offset, Consumer) ->
    broker_cursor:ack_shared(Row, Offset, Consumer);
ack_row(Row, Offset, _Consumer) ->
    {ok, broker_cursor:advance_plain(Row, Offset)}.

delta(Row, Row1) ->
    broker_cursor:next_read(Row1) - broker_cursor:next_read(Row).

absorb_advance(_SubRef, 0, State) ->
    State;
absorb_advance(_SubRef, Delta, State) when Delta < 0 ->
    _ = Delta,
    State;
absorb_advance(SubRef, Delta, State) ->
    #{cursor_dirty := Dirty, max_regress := MaxRegress, cursor_interval := Interval} = State,
    Count = maps:get(SubRef, Dirty, 0) + Delta,
    State1 = State#{cursor_dirty := Dirty#{SubRef => Count}},
    if
        %% The two §5.3 knobs meet here: the interval arms a timer, the count
        %% bounds how far a busy subscription can run ahead of its file. An
        %% interval of 0 selects the near-zero-regress tier: every advance
        %% flushes.
        Interval =:= 0, Count > 0 -> flush_sub_cursors(SubRef, compute_committed(State1));
        Count >= MaxRegress -> flush_sub_cursors(SubRef, compute_committed(State1));
        true -> State1
    end.

flush_sub_cursors(SubRef, State) ->
    #{cursor_dirty := Dirty} = State,
    case ets:lookup(?ENTITIES, SubRef) of
        [] ->
            %% The subscription was torn down between its cursor was marked
            %% dirty and this flush tick -- a clean-session teardown or a
            %% takeover can race the tick (the WS compat suite hits this with
            %% rapid real-client connect/subscribe/disconnect churn). There is
            %% no entity and no cursor file to write; drop the stale key so the
            %% next tick does not trip over it again.
            State#{cursor_dirty := maps:remove(SubRef, Dirty)};
        [_] ->
            case broker_subscription_files:write_cursors(SubRef, cursors_body(SubRef)) of
                ok ->
                    %% MQ-17 §3.4: cursors replicate ASYNC, from inside the worker
                    %% (the only site that may run in it). The helper spawns one
                    %% process per flushed subscription (iterating the SubRef's
                    %% cursor rows) so the flush tick never waits on a round-trip.
                    _ = replicate_cursor_async(SubRef),
                    State#{cursor_dirty := maps:remove(SubRef, Dirty)};
                {error, _Reason} ->
                    %% The in-memory cursor is still correct to read (a restart is the
                    %% only consumer of the file); the tick retries. The regress bound
                    %% degrades to "as good as the next tick", which is what the
                    %% interval knob already promises.
                    State
            end
    end.

%% Purge cannot use the batched `absorb_advance/3' contract: holes above an
%% unacked low do not advance it. This write is the success barrier and reports
%% failure to the caller; a failed write stays dirty for the periodic retry.
force_flush_sub_cursors(SubRef, State) ->
    #{cursor_dirty := Dirty} = State,
    case ets:lookup(?ENTITIES, SubRef) of
        [] ->
            {error, subscription_removed,
             State#{cursor_dirty := maps:remove(SubRef, Dirty)}};
        [_] ->
            case broker_subscription_files:write_cursors(SubRef, cursors_body(SubRef)) of
                ok ->
                    _ = replicate_cursor_async(SubRef),
                    {ok, compute_committed(
                           State#{cursor_dirty := maps:remove(SubRef, Dirty)})};
                {error, Reason} ->
                    {error, Reason,
                     State#{cursor_dirty := Dirty#{SubRef => 1}}}
            end
    end.

cursors_body(SubRef) ->
    [{_, #{kind := Kind}}] = ets:lookup(?ENTITIES, SubRef),
    #{kind => Kind,
      rows => maps:from_list(
                [{P, broker_cursor:persist(Row)}
                 || {{_SubRef, P}, Row} <- ets:match_object(?CURSORS, {{SubRef, '_'}, '_'})])}.

flush_all_dirty_cursors(State) ->
    #{cursor_dirty := Dirty} = State,
    lists:foldl(fun(SubRef, Acc) -> flush_sub_cursors(SubRef, Acc) end,
                State, maps:keys(Dirty)).

%% K6: committed = min(live cursors) - 1, and only for partitions that have at
%% least one cursor (an S1 partition with no subscriber is pinned by nobody --
%% dropping to `none' and back on the first subscribe would regress the
%% watermark, which the storage guard would rightly refuse). `compute_committed'
%% must run after the cursor files: see the module doc.
compute_committed(State) ->
    #{last_committed := Last, partitions := Partitions} = State,
    Mins = ets:foldr(fun({{_SubRef, P}, Row}, Acc) ->
                             Next = broker_cursor:next_read(Row),
                             maps:update_with(P, fun(Min) -> erlang:min(Min, Next) end,
                                              Next, Acc)
                     end, #{}, ?CURSORS),
    NewLast =
        lists:foldl(
          fun(P, Acc) ->
                  case Mins of
                      #{P := Min} ->
                          Candidate = Min - 1,
                          Old = maps:get(P, Acc, none),
                          case Old =:= none orelse Candidate > Old of
                              true ->
                                  case broker_queue:advance_committed(P, Candidate) of
                                      ok -> Acc#{P => Candidate};
                                      %% Stale handle, guard refusal, whatever:
                                      %% the next tick recomputes from cursors
                                      %% that only moved forward.
                                      {error, _Reason} -> Acc
                                  end;
                              false ->
                                  Acc
                          end;
                      #{} ->
                          Acc
                  end
          end, Last, Partitions),
    State#{last_committed := NewLast}.

%% ADR-016's backlog gauges, refreshed on the cursor tick (100 ms by default):
%%
%%   * subscription_backlog = sum over cursor rows of (High - next_read): messages
%%     a subscription has not read yet.
%%   * cursor_lag = sum over partitions of (High - Committed): the window not
%%     yet acknowledged by *every* subscriber, i.e. what retention may not
%%     reclaim.
%%
%% Both are single aggregate values on purpose -- per-subscription keys would be
%% unbounded cardinality (ADR-016 §16.2). A watermark failure (a writer crash
%% between two ticks) simply skips that partition for this sample.
sample_gauges(#{partitions := Partitions}) ->
    Marks = maps:from_list(
              [{P, WM} || P <- Partitions,
                          WM <- [try broker_queue:watermarks(P) of
                                     {ok, _C, _H} = Ok -> Ok;
                                     _ -> undefined
                                 catch
                                     _:_ -> undefined
                                 end],
                          WM =/= undefined]),
    {Backlog, Lag} =
        lists:foldl(
          fun({{_SubRef, P}, Row}, {B, L}) ->
                  case maps:get(P, Marks, undefined) of
                      {ok, _Committed, High} ->
                          {B + max(0, High - broker_cursor:next_read(Row)), L};
                      undefined -> {B, L}
                  end
          end, {0, 0}, ets:tab2list(?CURSORS)),
    {Backlog1, Lag1} =
        maps:fold(
          fun(_P, {ok, Committed, High}, {B, L}) ->
                  {B, L + max(0, High - Committed)};
             (_P, _Other, Acc) ->
                  Acc
          end, {Backlog, Lag}, Marks),
    broker_metrics:gauge(subscription_backlog, Backlog1),
    broker_metrics:gauge(cursor_lag, Lag1),
    ok.

%%%_* Retry scheduling and dead letters (S2-E, ADR-015) -----------------------

%% The failure signal is an ack timeout reported by the connection (E-1). What
%% happens next is decided here so it survives the connection:
%%
%%   * `attempts' counts *failures*; reaching `max_attempts' dead-letters the
%%     message, advances the cursor and frees the window (§15.2);
%%   * otherwise the offset is scheduled at `base * 2^(n-1)' (capped) and the
%%     retry tick wakes whoever can redeliver it then.
%%
%% `owns/3' drops a report from a consumer that no longer holds the offset: that
%% is a rebalance racing a timeout, not a retry.
retry_delivery(SubRef, PartitionId, Offset, Consumer, State) ->
    case ets:lookup(?CURSORS, {SubRef, PartitionId}) of
        [] ->
            State;
        [{_, Row}] ->
            case owns(Row, Offset, Consumer) of
                false ->
                    State;
                true ->
                    Now = now_ms(),
                    Attempts = broker_cursor:attempts(Row, Offset) + 1,
                    case Attempts >= maps:get(max_attempts, State) of
                        true ->
                            dead_letter(SubRef, PartitionId, Offset, Attempts,
                                        Row, State);
                        false ->
                            NextAt = Now + backoff(Attempts, State),
                            Row1 = schedule_retry(Row, Offset, NextAt, Now,
                                                  ack_timeout),
                            store_row(SubRef, PartitionId, Row1, State)
                    end
            end
    end.

owns(#{kind := shared, assigned := Assigned}, Offset, Consumer) ->
    maps:get(Offset, Assigned, undefined) =:= Consumer;
owns(_Row, _Offset, _Consumer) ->
    true.

%% A shared offset that just timed out goes back to the pool *after* its
%% backoff: `release_offset/2' drops the assignment, `retry/5' parks the offset
%% in `retries', and `claim/6' will skip it until `next_at' (E-5). A plain row
%% keeps its scalar cursor and its retry entry; nothing is reassigned.
schedule_retry(#{kind := shared} = Row, Offset, NextAt, Now, Reason) ->
    broker_cursor:retry(broker_cursor:release_offset(Row, Offset), Offset,
                        NextAt, Now, Reason);
schedule_retry(Row, Offset, NextAt, Now, Reason) ->
    broker_cursor:retry(Row, Offset, NextAt, Now, Reason).

backoff(Attempts, State) ->
    broker_cursor:backoff(Attempts, maps:get(retry_base, State),
                          maps:get(retry_max, State)).

%% The retry tick is the only scheduler. Each row with retry state is examined
%% against its partition's watermark (an offset the log does not have yet cannot
%% be redelivered):
%%
%%   * a due offset is paused (`next_at = infinity') and its executor woken --
%%     `infinity' means "handed to a connection, waiting for its next timeout",
%%     which is why one wake produces at most one retry;
%%   * a `dlq_append_failed' entry tries the dead-letter append again, keeping
%%     the cursor where it is (§15.5).
sweep_retries(State) ->
    Now = now_ms(),
    lists:foldl(
      fun({{SubRef, P}, Row}, Acc) ->
              case map_size(broker_cursor:retries(Row)) of
                  0 ->
                      Acc;
                  _ ->
                      case broker_queue:watermarks(P) of
                          {ok, _Committed, High} ->
                              lists:foldl(
                                fun(O, SAcc) ->
                                        sweep_one(SubRef, P, O, High, Now, SAcc)
                                end, Acc, broker_cursor:due(Row, Now, High));
                          {error, _Reason} ->
                              Acc
                      end
              end
      end, State, ets:tab2list(?CURSORS)).

sweep_one(SubRef, P, O, _High, _Now, State) ->
    %% Re-read: an ack (which clears the entry) may have landed between the
    %% snapshot `sweep_retries/1' took and this offset's turn.
    case ets:lookup(?CURSORS, {SubRef, P}) of
        [] ->
            State;
        [{_, Row}] ->
            case maps:get(O, broker_cursor:retries(Row), undefined) of
                undefined ->
                    State;
                #{reason := dlq_append_failed, attempts := Attempts} ->
                    dead_letter(SubRef, P, O, Attempts, Row, State);
                #{next_at := At} when is_integer(At) ->
                    Row1 = broker_cursor:pause(Row, [O]),
                    State1 = store_row(SubRef, P, Row1, State),
                    wake_executor(SubRef, P, O, State1),
                    broker_metrics:inc(redelivery_total),
                    State1;
                _ ->
                    State
            end
    end.

dead_letter(SubRef, P, O, Attempts, Row, State) ->
    Kind = element(1, SubRef),
    QoS = entity_qos(SubRef),
    case broker_dlq:dead_letter(P, O, #{qos => QoS, kind => Kind,
                                        attempts => Attempts}) of
        ok ->
            finish_dead_letter(SubRef, P, O, Row, State);
        {error, already_dead_letter} ->
            %% The original is already a dead letter (it timed out on a `$dlq'
            %% subscription). Nesting `$dlq/.../$dlq/...' adds no information, so
            %% the cursor advances and the existing copy stays the evidence.
            log_info("dead letter timed out again; advancing", [SubRef, P, O]),
            finish_dead_letter(SubRef, P, O, Row, State);
        {error, Reason} ->
            %% §15.5: a failed dead-letter append must not consume the cursor.
            %% Park it and retry the append on the next tick.
            log_warning("dead letter append failed ~p for ~p ~p/~p",
                        [Reason, SubRef, P, O]),
            Now = now_ms(),
            Row1 = schedule_retry(Row, O, Now + maps:get(retry_base, State), Now,
                                  dlq_append_failed),
            store_row(SubRef, P, Row1, State)
    end.

%% The broker consumed the offset: plain rows advance their scalar cursor,
%% shared rows settle the assignment even though no consumer acked it.
finish_dead_letter(SubRef, P, O, Row, State) ->
    Row1 = case maps:get(kind, Row) of
               shared -> broker_cursor:settle(Row, O);
               _ -> broker_cursor:advance_plain(Row, O)
           end,
    State1 = store_row(SubRef, P, Row1, State),
    absorb_advance(SubRef, delta(Row, Row1), State1).

%% Who can redeliver this offset now:
%%   * exclusive -- the client that owns the SubRef;
%%   * failover  -- the currently active member (a standby must not pull, §19.4);
%%   * shared    -- *every* attached member: the wake is a hint, a later claim
%%                  decides who actually reads it (ADR-019 §19.4).
wake_executor(SubRef = {shared, _Key, _Filter}, P, O, _State) ->
    case ets:lookup(?ENTITIES, SubRef) of
        [{_, #{consumers := Consumers}}] ->
            lists:foreach(fun(C) -> wake_client(C, {broker_redeliver, shared,
                                                    SubRef, P, O}) end, Consumers);
        [] ->
            ok
    end;
wake_executor(SubRef = {Kind, _Key, _Filter}, P, O, _State) when Kind =:= exclusive ->
    wake_client(element(2, SubRef), {broker_redeliver, Kind, SubRef, P, O});
wake_executor(SubRef = {failover, _Key, _Filter}, P, O, State) ->
    case owner_of(SubRef, State) of
        undefined -> ok;
        ClientId -> wake_client(ClientId, {broker_redeliver, failover, SubRef, P, O})
    end.

owner_of(SubRef, State) ->
    case maps:get(SubRef, maps:get(active_of, State, #{}), undefined) of
        undefined ->
            case ets:lookup(?ENTITIES, SubRef) of
                [{_, #{consumers := Consumers}}] -> first_attached(Consumers);
                [] -> undefined
            end;
        ClientId ->
            ClientId
    end.

wake_client(undefined, _Msg) ->
    ok;
wake_client(ClientId, Msg) ->
    case ets:lookup(?ATTACHMENTS, ClientId) of
        [{_, #{pid := Pid}}] -> Pid ! Msg, ok;
        [] -> ok
    end.

entity_qos(SubRef) ->
    case ets:lookup(?ENTITIES, SubRef) of
        [{_, #{qos := QoS}}] -> QoS;
        [] -> 1
    end.

store_row(SubRef, P, Row, State) ->
    true = ets:insert(?CURSORS, {{SubRef, P}, Row}),
    mark_cursor_dirty(SubRef, State).

%% Retry state lives in the cursor row, so it reaches `.cursors' through the
%% same flush window as the cursor itself (E-2). A crash may therefore lose the
%% last window of attempts, which only means *more* retries -- the safe
%% direction (ADR-015 §15.6).
mark_cursor_dirty(SubRef, State) ->
    #{cursor_dirty := Dirty} = State,
    State#{cursor_dirty := Dirty#{SubRef => maps:get(SubRef, Dirty, 0)}}.

now_ms() ->
    %% System time, not monotonic: `next_at' is persisted and must still mean
    %% something after a VM restart.
    erlang:system_time(millisecond).

log_info(Fmt, Args) -> logger:log(info, "broker_subscription: " ++ Fmt, Args).
log_warning(Fmt, Args) -> logger:log(warning, "broker_subscription: " ++ Fmt, Args).

%%%_* failover active election ------------------------------------------------

%% The consumer list is the order; the active is the first member with a live
%% attachment (ADR-019 §19.4). No separate membership table, and no `failover'
%% state on disk: a standby that dies is simply skipped, and the next reconnect
%% joins at the tail.
refresh_all_active(SubRefs, State) ->
    lists:foldl(fun(SubRef, Acc) -> refresh_active(SubRef, Acc) end, State, SubRefs).

refresh_active(SubRef, State) ->
    case ets:lookup(?ENTITIES, SubRef) of
        [{_, #{kind := failover, consumers := Consumers}}] ->
            #{active_of := Active} = State,
            Old = maps:get(SubRef, Active, undefined),
            New = first_attached(Consumers),
            case {Old, New} of
                {undefined, _} ->
                    State#{active_of := Active#{SubRef => New}};
                {_, Old} ->
                    State;
                {_, _} ->
                    broker_metrics:inc(failover_promotions),
                    State#{active_of := Active#{SubRef => New}}
            end;
        _ ->
            State
    end.

first_attached([C | Rest]) ->
    case ets:lookup(?ATTACHMENTS, C) of
        [{_, #{pid := Pid}}] ->
            case is_process_alive(Pid) of
                true -> C;
                false -> first_attached(Rest)
            end;
        [] ->
            first_attached(Rest)
    end;
first_attached([]) ->
    undefined.

%%%_* inflight (tier 3) ---------------------------------------------------------

mark_inflight_dirty(ClientId, State) ->
    #{inflight_dirty := Dirty} = State,
    State#{inflight_dirty := Dirty#{ClientId => true}}.

maybe_flush_inflight(ClientId, #{inflight_interval := 0} = State) ->
    flush_client_inflight(ClientId, State);
maybe_flush_inflight(_ClientId, State) ->
    State.

flush_client_inflight(ClientId, State) ->
    #{inflight_dirty := Dirty} = State,
    case ets:lookup(?INFLIGHT, ClientId) of
        [{_, Term}] ->
            case broker_subscription_files:write_inflight(ClientId, Term) of
                ok -> State#{inflight_dirty := maps:remove(ClientId, Dirty)};
                {error, _Reason} -> State
            end;
        [] ->
            State#{inflight_dirty := maps:remove(ClientId, Dirty)}
    end.

flush_all_dirty_inflight(State) ->
    #{inflight_dirty := Dirty} = State,
    lists:foldl(fun(ClientId, Acc) -> flush_client_inflight(ClientId, Acc) end,
                State, maps:keys(Dirty)).

%%%_* attachments ---------------------------------------------------------------

%% Pid-guarded (K10): a takeover replaces the attachment row, and the old
%% connection's later detach/DOWN then matches nothing here -- evicting the new
%% attachment because an *old* socket closed would log the survivor out.
do_detach(ClientId, Pid, State) ->
    case ets:lookup(?ATTACHMENTS, ClientId) of
        [{_, #{pid := Pid, ref := Ref, persist := Persist}}] ->
            case release_member_claims(ClientId) of
                {error, _} ->
                    {ok, refresh_all_active(subs_of(ClientId), State)};
                {ok, _} ->
                    _ = erlang:demonitor(Ref, [flush]),
                    true = ets:delete(?ATTACHMENTS, ClientId),
                    State1 = refresh_all_active(subs_of(ClientId), State),
                    case Persist of
                        true -> {ok, State1};
                        false -> {ok, teardown_session(ClientId, State1)}
                    end
            end;
        _ ->
            {ok, State}
    end.

%% The offsets this connection was holding return to the pool the moment it is
%% gone, whether or not its session survives: a claim is a lease tied to a live
%% attachment, and an offset held by a dead reader would pin `low' forever
%% (ADR-019 §19.2 -- this is also why S2-D needs no retry timer).
release_member_claims(ClientId) ->
    Refs = entities_of(ClientId),
    case cluster_flag() of
        false ->
            lists:foldl(
              fun({SubRef, _}, Acc) ->
                      case Acc of
                          {error, _} -> Acc;
                          {ok, _} -> maybe_release(SubRef, ClientId, #{})
                      end
              end, {ok, #{}}, Refs);
        true ->
            Members = [{SubRef, queue_generation(SubRef)} || {SubRef, _} <- Refs],
            case broker_cluster:shared_leave_many(Members, ClientId) of
                {ok, _} ->
                    lists:foreach(
                      fun({SubRef, _}) ->
                              lists:foreach(
                                fun({{S, P}, _Row}) when S =:= SubRef ->
                                        update_shared_mirror(SubRef, P);
                                   (_Entry) -> ok
                                end, ets:match_object(?CURSORS, {{SubRef, '_'}, '_'}))
                      end, Refs),
                    ok;
                {error, _} = Error -> Error
            end
    end.

%% clean_session teardown (§4.2): disk first, then Router, then memory, so a
%% crash mid-teardown restarts with *less* than it had, never a session whose
%% files the client believes deleted. Exclusive subscriptions are deleted
%% outright; group memberships only lose this consumer (§19.2).
teardown_session(ClientId, State) ->
    Removed = lists:foldl(
                fun({SubRef, Info}, Acc) ->
                        case teardown_one(SubRef, Info, ClientId) of
                            removed -> [SubRef | Acc];
                            kept -> Acc
                        end
                end, [], entities_of(ClientId)),
    true = ets:delete(?INFLIGHT, ClientId),
    ok = broker_subscription_files:delete_inflight(ClientId),
    #{cursor_dirty := CD, inflight_dirty := ID} = State,
    %% `cursor_dirty' is SubRef-keyed (mark_cursor_dirty/4); a torn-down
    %% subscription must drop its key here, otherwise the next cursor_tick
    %% would try to flush a cursor file for an entity that no longer exists.
    %% `inflight_dirty' is ClientId-keyed, so that one removes by ClientId.
    State#{cursor_dirty := lists:foldl(fun(S, Acc) -> maps:remove(S, Acc) end, CD, Removed),
           inflight_dirty := maps:remove(ClientId, ID)}.

%% Returns `removed' when the entity was deleted outright, `kept' when a shared
%% subscription survives with a reduced consumer list (its cursor is still live).
teardown_one(SubRef, #{kind := exclusive}, _ClientId) ->
    ok = broker_subscription_files:delete_subscription(SubRef),
    _ = broker_router:unregister(SubRef),
    remove_local(SubRef),
    removed;
teardown_one(SubRef, #{consumers := Consumers} = Info, ClientId) ->
    Rest = lists:delete(ClientId, Consumers),
    case track_shared_leave(maps:get(kind, Info), SubRef, ClientId) of
        {error, _} -> kept;
        ok ->
            case {Rest, maps:get(queue_owned, Info, false)} of
                {[], true} ->
                    %% AMQP queue cursors are queue state, not connection state. A clean
                    %% session detach releases leases but must not reset purge progress.
                    ok = persist_entity(SubRef, Info#{consumers => []}),
                    true = ets:insert(?ENTITIES, {SubRef, Info#{consumers => []}}),
                    true = ets:delete(?MEMBERS, {ClientId, SubRef}),
                    kept;
                {[], false} ->
                    ok = broker_subscription_files:delete_subscription(SubRef),
                    _ = broker_router:unregister(SubRef),
                    remove_local(SubRef),
                    true = ets:delete(?MEMBERS, {ClientId, SubRef}),
                    removed;
                _ ->
                    ok = persist_entity(SubRef, Info#{consumers => Rest}),
                    true = ets:insert(?ENTITIES, {SubRef, Info#{consumers => Rest}}),
                    true = ets:delete(?MEMBERS, {ClientId, SubRef}),
                    kept
            end
    end.

remove_local(SubRef) ->
    true = ets:delete(?ENTITIES, SubRef),
    lists:foreach(fun({{S, P}, _Row}) -> true = ets:delete(?CURSORS, {S, P}) end,
                  ets:match_object(?CURSORS, {{SubRef, '_'}, '_'})).

drop_dirty(SubRef, State) ->
    #{cursor_dirty := CD, inflight_dirty := ID} = State,
    State#{cursor_dirty := maps:remove(SubRef, CD),
           inflight_dirty := ID}.

subs_of(ClientId) ->
    [SubRef || {{C, SubRef}} <- ets:match_object(?MEMBERS, {{ClientId, '_'}}), C =:= ClientId].

entities_of(ClientId) ->
    [{SubRef, Info} || SubRef <- subs_of(ClientId),
                       {_, Info} <- ets:lookup(?ENTITIES, SubRef)].

%%%_* Tables, timers ------------------------------------------------------------

create_tables() ->
    %% MQ-17 §3.3: the four session tables are `public' because `apply_replica/1'
    %% is executed by whichever process called `rpc:call/4' on this node -- a
    %% fresh process, not this gen_server -- and a `protected' table would turn
    %% every replica write into a `badarg'. Replica ops only ever land on a
    %% non-owner node (invariant I1) and only overwrite a whole key, so the
    %% widened write access cannot interleave two writers on one row; it is the
    %% same shape `broker_storage_memory_store' and `broker_cluster_cache' use.
    %%
    %% `?ATTACHMENTS' is deliberately NOT widened: it holds a local connection
    %% pid + its monitor ref (the K10 eviction guard's evidence), nothing in the
    %% session Op protocol writes it, and a public table would let a foreign
    %% process install a pid the guard then trusts.
    lists:foreach(fun(Name) -> create_table(Name, public) end,
                  [?ENTITIES, ?MEMBERS, ?CURSORS, ?INFLIGHT]),
    create_table(?ATTACHMENTS, protected).

create_table(Name, Access) ->
    _ = ets:new(Name, [named_table, set, Access, {read_concurrency, true}]).

rearm(cursor_tick, State = #{cursor_interval := Ms}) when Ms > 0 ->
    _ = erlang:send_after(Ms, self(), cursor_tick),
    State;
rearm(retry_tick, State = #{retry_interval := Ms}) when Ms > 0 ->
    _ = erlang:send_after(Ms, self(), retry_tick),
    State;
rearm(inflight_tick, State = #{inflight_interval := Ms}) when Ms > 0 ->
    _ = erlang:send_after(Ms, self(), inflight_tick),
    State;
rearm(_Tick, State) ->
    State.

%% @doc Metadata Raft state machine (ADR-021 §D2/§D3).
%%
%% The state is tiny on purpose: partition ownership, epoch, replica set and
%% migration state. Message bodies never enter it (ADR-002), so snapshots stay
%% small and a metadata replay is cheap.
%%
%% Epoch monotonicity is enforced here, at the state machine, not at the API:
%% a stale command that reaches the log after a newer one must be rejected even
%% if the caller raced. Every applied change is mirrored into the local cache,
%% which is what the data path reads.
-module(broker_cluster_meta_machine).

-behaviour(ra_machine).

-export([init/1, apply/3, snapshot_installed/5, overview/1]).

-type partition() :: non_neg_integer().
-type meta() :: #{owner := node(),
                  epoch := non_neg_integer(),
                  replicas := [node()],
                  state := active | migrating,
                  index := non_neg_integer()}.
-type state() :: #{partitions := #{partition() => meta()},
                   session_partition_count => pos_integer() | undefined,
                   session_partition_epoch => non_neg_integer(),
                   %% MQ-15: `%{{SubRef, PartitionId} => #{Offset => ClientId}}'. The
                   %% shared assignment table, the one fact that must be globally
                   %% consistent (two nodes claiming independently would duplicate).
                   shared_assignments := #{{sub_key(), partition()} => map()},
                   %% MQ-15: `%{{SubRef, ClientId} => Node | {Node, Generation}}'.
                   %% Generation tags fence crash-release from touching a recreated queue.
                   shared_consumers := #{{sub_key(), binary()} => node() | {node(), non_neg_integer()}},
                   shared_lifecycle := #{sub_key() => #{status := live | deleted,
                                                        generation := non_neg_integer()}}}.
-type sub_key() :: {shared, binary(), binary()}.

-spec init(map()) -> state().
init(_Config) ->
    #{partitions => #{}, session_partition_count => undefined,
      session_partition_epoch => 0,
      shared_assignments => #{}, shared_consumers => #{},
      shared_lifecycle => #{}}.

-spec apply(map(), term(), state()) ->
          {state(), term(), list()} | {state(), term()}.
apply(#{index := Index}, Command, #{partitions := Ps} = State) ->
    case Command of
        {assign, P, Owner, Replicas, Epoch} ->
            assign(P, Owner, Replicas, Epoch, active, Index, Ps, State);
        {migrate, P, _From, To, Epoch} ->
            assign(P, To, replicas_of(P, Ps), Epoch, migrating, Index, Ps, State);
        {finish_migration, P, Epoch} ->
            case maps:find(P, Ps) of
                {ok, #{epoch := E} = M} when E < Epoch ->
                    M1 = M#{state := active, epoch := Epoch, index := Index},
                    broker_cluster_cache:put(P, M1),
                    {State#{partitions := Ps#{P => M1}}, {ok, Epoch}, []};
                {ok, #{epoch := E}} ->
                    {State, {error, {stale_epoch, E, Epoch}}, []};
                error ->
                    {State, {error, not_found}, []}
            end;
        {remove, P, Epoch} ->
            case maps:find(P, Ps) of
                {ok, #{epoch := E}} when E < Epoch ->
                    broker_cluster_cache:clear_partition(P),
                    {State#{partitions := maps:remove(P, Ps)}, {ok, Epoch}, []};
                {ok, #{epoch := E}} ->
                    {State, {error, {stale_epoch, E, Epoch}}, []};
                error ->
                    {State, {error, not_found}, []}
            end;
        {claim, P, Node, Epoch} ->
            claim(P, Node, Epoch, Index, Ps, State);
        {set_session_partition_count, Count, Epoch} ->
            set_session_partition_count(Count, Epoch, Ps, State);
        {shared_claim, Sub, P, ClientId, Max, High, Blocked, PerConsumerMax} ->
            shared_claim(Sub, P, ClientId, Max, High, Blocked, PerConsumerMax,
                         undefined, State);
        {shared_claim, Sub, P, ClientId, Max, High, Blocked, PerConsumerMax, Gen}
          when is_integer(Gen) ->
            shared_claim(Sub, P, ClientId, Max, High, Blocked, PerConsumerMax,
                         Gen, #{}, State);
        {shared_claim, Sub, P, ClientId, Max, High, Blocked, PerConsumerMax,
         Excluded, Gen} when is_map(Excluded),
                             (Gen =:= undefined orelse is_integer(Gen)) ->
            shared_claim(Sub, P, ClientId, Max, High, Blocked, PerConsumerMax,
                         Gen, Excluded, State);
        {shared_ack, Sub, P, Offset, ClientId} ->
            shared_ack(Sub, P, Offset, ClientId, undefined, State);
        {shared_ack, Sub, P, Offset, ClientId, Gen} ->
            shared_ack(Sub, P, Offset, ClientId, Gen, State);
        {shared_release, Sub, P, ClientId} ->
            shared_release(Sub, P, ClientId, undefined, State);
        {shared_release, Sub, P, ClientId, Gen} ->
            shared_release(Sub, P, ClientId, Gen, State);
        {shared_purge, Sub, P, Ready, Other, Limit} ->
            shared_purge(Sub, P, Ready, Other, Limit, undefined, State);
        {shared_purge, Sub, P, Ready, Other, Limit, Gen} ->
            shared_purge(Sub, P, Ready, Other, Limit, Gen, State);
        {shared_delete, Sub} ->
            shared_delete(Sub, undefined, Index, State);
        {shared_delete, Sub, Gen} ->
            shared_delete(Sub, Gen, Index, State);
        {shared_restore, Sub, Expected, InitRows} ->
            shared_restore(Sub, Expected, InitRows, Index, State);
        {shared_release_node, Node} ->
            shared_release_node(Node, State);
        {shared_reclaim, Sub, P, FromId, ToId, Offsets} ->
            shared_reclaim(Sub, P, FromId, ToId, Offsets, undefined, State);
        {shared_reclaim, Sub, P, FromId, ToId, Offsets, Gen} ->
            shared_reclaim(Sub, P, FromId, ToId, Offsets, Gen, State);
        {shared_join, Sub, ClientId, Node} ->
            shared_join(Sub, ClientId, Node, undefined, State);
        {shared_join, Sub, ClientId, Node, Gen} ->
            shared_join(Sub, ClientId, Node, Gen, State);
        {shared_leave, Sub, ClientId} ->
            shared_leave(Sub, ClientId, undefined, State);
        {shared_leave, Sub, ClientId, Gen} ->
            shared_leave(Sub, ClientId, Gen, State);
        {shared_leave_many, Members, ClientId} ->
            shared_leave_many(Members, ClientId, State);
        {shared_consumers_on, Node} ->
            {State, shared_consumers_on(Node, State), []};
        {get, P} ->
            case maps:find(P, Ps) of
                {ok, M} -> {State, {ok, M}, []};
                error -> {State, not_found, []}
            end;
        snapshot ->
            {State, {ok, maps:values(Ps)}, []};
        Other ->
            {State, {error, {unknown_command, Other}}, []}
    end.

%% Rebuilding the cache after a snapshot install: apply/3 is not replayed for
%% entries covered by the snapshot, so without this a restarted node would keep
%% an empty cache until the next ownership change.
snapshot_installed(_Meta, _Snapshot, State, _Machine, _Module) ->
    #{partitions := Ps} = State,
    broker_cluster_cache:clear(),
    maps:foreach(fun(P, M) -> broker_cluster_cache:put(P, M) end, Ps),
    case maps:get(session_partition_count, State, undefined) of
        undefined -> ok;
        C -> broker_cluster_cache:put_session_partition_config(
               C, maps:get(session_partition_epoch, State, 0))
    end,
    %% MQ-15: restore the shared mirrors too, or a restarted node would serve an
    %% empty assignment cache until the next claim.
    _ = broker_cluster_cache:put_shared_assignments(
          maps:get(shared_assignments, State, #{})),
    _ = broker_cluster_cache:put_shared_consumers(
          maps:get(shared_consumers, State, #{})),
    ok.

overview(#{partitions := Ps}) ->
    #{partitions => maps:size(Ps)}.

%%%_* Internal ------------------------------------------------------------

assign(P, Owner, Replicas, Epoch, Phase, Index, Ps, State) ->
    case maps:find(P, Ps) of
        {ok, #{epoch := E}} when E >= Epoch ->
            {State, {error, {stale_epoch, E, Epoch}}, []};
        _ when not is_list(Replicas); Replicas =:= [] ->
            {State, {error, {bad_replicas, Replicas}}, []};
        _ ->
            M = #{owner => Owner, epoch => Epoch, replicas => Replicas,
                  state => Phase, index => Index},
            broker_cluster_cache:put(P, M),
            {State#{partitions := Ps#{P => M}}, {ok, Epoch}, []}
    end.

%% Plan 2 (spec §4): 持连副本节点认领分区所有权。两条守卫：
%%   1. epoch 单调——与 assign 的 epoch 单调守卫同一谓词（assign 写成
%%      `E >= Epoch` 的拒绝形式），防乱序/陈旧 claim；并要求 Epoch 为整数，
%%      否则非整数 epoch 会让分区永久卡死（`1 < bogus` 为真、`bogus < N` 为假）；
%%   2. Node 必须已在 replicas 集中（ADR-034 D7 在会话分区落地）——迁移目标必须
%%      已持副本，否则拒绝。ra 串行 apply 保证全局唯一 owner。
claim(P, Node, Epoch, Index, Ps, State) ->
    case maps:find(P, Ps) of
        {ok, #{epoch := E} = M} when is_integer(Epoch), E < Epoch ->
            case lists:member(Node, maps:get(replicas, M, [])) of
                true ->
                    M1 = M#{owner => Node, epoch => Epoch, state => active,
                            index => Index},
                    broker_cluster_cache:put(P, M1),
                    {State#{partitions := Ps#{P => M1}}, {ok, Epoch}, []};
                false ->
                    {State, {error, {not_a_replica, Node}}, []}
            end;
        {ok, #{epoch := E}} ->
            {State, {error, {stale_epoch, E, Epoch}}, []};
        error ->
            {State, {error, not_found}, []}
    end.

%% Plan 3 (gap #3, design §3.1): 会话分区数的权威值。epoch 单调守卫与 claim
%% 同构：拒绝陈旧写；count 必须是正整数，否则分区空间非法。
%% 更新用 `=>`（可选键）以容忍旧快照缺字段。
set_session_partition_count(Count, Epoch, _Ps, State) ->
    Cur = maps:get(session_partition_epoch, State, 0),
    if
        not is_integer(Count); Count =< 0 ->
            {State, {error, {bad_count, Count}}, []};
        not is_integer(Epoch); Epoch =< Cur ->
            {State, {error, {stale_epoch, Cur, Epoch}}, []};
        true ->
            broker_cluster_cache:put_session_partition_config(Count, Epoch),
            {State#{session_partition_count => Count,
                    session_partition_epoch => Epoch}, {ok, Epoch}, []}
    end.

replicas_of(P, Ps) ->
    case maps:find(P, Ps) of
        {ok, #{replicas := R}} -> R;
        error -> [node()]
    end.

%%%_* MQ-15 shared assignment commands ---------------------------------------
%%
%% Ordinary shared groups use monotone set operations. Queue-owned subscriptions
%% additionally carry a persisted generation: deleted incarnations reject every
%% scoped mutation, so a delayed command cannot repopulate a recreated queue.

shared_claim(Sub, P, ClientId, Max, High, Blocked, PerConsumerMax, Gen, State) ->
    shared_claim(Sub, P, ClientId, Max, High, Blocked, PerConsumerMax,
                 Gen, #{}, State).

shared_claim(Sub, P, ClientId, Max, High, Blocked, PerConsumerMax, Gen,
             Excluded, State) ->
    case shared_guard(Sub, Gen, State) of
        ok ->
            case scoped_consumer(Sub, ClientId, Gen, State) of
                true -> shared_claim_row(Sub, P, ClientId, Max, High, Blocked,
                                         PerConsumerMax, Excluded, State);
                false -> {State, {error, {stale_consumer, Sub, ClientId}}, []}
            end;
        Error -> {State, Error, []}
    end.

scoped_consumer(_Sub, _ClientId, undefined, _State) ->
    true;
scoped_consumer(Sub, ClientId, Gen, State) ->
    case maps:find({Sub, ClientId}, maps:get(shared_consumers, State, #{})) of
        {ok, {_Node, Gen}} -> true;
        _ -> false
    end.

shared_claim_row(Sub, P, ClientId, Max, High, Blocked, PerConsumerMax,
                 Excluded, State) ->
    As = maps:get(shared_assignments, State, #{}),
    Key = {Sub, P},
    %% No stored row yet: this is the first claim for this {Sub,P}. Seed an
    %% empty window at low=1 (`broker_cursor' recomputes `low' from the acked
    %% prefix on every ack, so it is never stored -- design §3.2). `claim/7'
    %% scans from `low' up to the `High' watermark, so it never hands out an
    %% offset past the log tail. `High' bounds the scan; it does not seed low.
    Row = maps:get(Key, As, broker_cursor:new_shared(1)),
    Window = application:get_env(broker_subscription, shared_state_max, 4096),
    case broker_cursor:claim(Row, Max, High, ClientId, Window, Blocked,
                             PerConsumerMax, Excluded) of
        {ok, [], _} ->
            {State, {ok, []}, []};
        {ok, quota_hit, _} ->
            {State, {ok, quota_hit}, []};
        {ok, Offsets, Row1} ->
            As1 = As#{Key => Row1},
            broker_cluster_cache:put_shared_assignments(As1),
            {State#{shared_assignments => As1}, {ok, Offsets}, []};
        {error, overflow} ->
            {State, {error, overflow}, []}
    end.

shared_ack(Sub, P, Offset, ClientId, Gen, State) ->
    case shared_guard(Sub, Gen, State) of
        ok -> shared_ack_row(Sub, P, Offset, ClientId, State);
        Error -> {State, Error, []}
    end.

shared_ack_row(Sub, P, Offset, ClientId, State) ->
    As = maps:get(shared_assignments, State, #{}),
    Key = {Sub, P},
    case maps:find(Key, As) of
        error ->
            {State, {error, not_found}, []};
        {ok, Row} ->
            case broker_cursor:ack_shared(Row, Offset, ClientId) of
                unowned ->
                    {State, {error, unowned}, []};
                {ok, Row1} ->
                    As1 = As#{Key => Row1},
                    broker_cluster_cache:put_shared_assignments(As1),
                    {State#{shared_assignments => As1},
                     {ok, broker_cursor:next_read(Row1)}, []}
            end
    end.

shared_release(Sub, P, ClientId, Gen, State) ->
    case shared_guard(Sub, Gen, State) of
        ok -> shared_release_row(Sub, P, ClientId, State);
        Error -> {State, Error, []}
    end.

shared_release_row(Sub, P, ClientId, State) ->
    As = maps:get(shared_assignments, State, #{}),
    Key = {Sub, P},
    case maps:find(Key, As) of
        error ->
            {State, {ok, 0}, []};
        {ok, Row} ->
            Row1 = broker_cursor:release(Row, ClientId),
            Released = count_held(Row, ClientId),
            As1 = As#{Key => Row1},
            broker_cluster_cache:put_shared_assignments(As1),
            {State#{shared_assignments => As1}, {ok, Released}, []}
    end.

%% @doc Purge and claim share this row and Raft's serial apply order. Re-check
%% readiness here rather than trusting offsets scanned before the command: a
%% concurrent claim may have acquired them, and those assignments must survive.
shared_purge(Sub, P, Ready, Other, Limit, Gen, State) ->
    case shared_guard(Sub, Gen, State) of
        ok -> shared_purge_row(Sub, P, Ready, Other, Limit, State);
        Error -> {State, Error, []}
    end.

shared_purge_row(Sub, P, Ready, Other, Limit, State) ->
    As = maps:get(shared_assignments, State, #{}),
    Key = {Sub, P},
    Row = maps:get(Key, As, broker_cursor:new_shared(1)),
    case broker_cursor:purge_ready(Row, Ready, Other, Limit) of
        {ok, N, Row1} ->
            As1 = As#{Key => Row1},
            broker_cluster_cache:put_shared_assignments(As1),
            {State#{shared_assignments => As1}, {ok, N}, []};
        {error, overflow} = Error ->
            {State, Error, []}
    end.

shared_delete(Sub, undefined, Index, State) ->
    delete_shared_incarnation(Sub, Index, State);
shared_delete(Sub, Gen, Index, State) ->
    case shared_guard(Sub, Gen, State) of
        ok -> delete_shared_incarnation(Sub, Index, State);
        Error -> {State, Error, []}
    end.

delete_shared_incarnation(Sub, Generation, State) ->
    As = maps:get(shared_assignments, State, #{}),
    Cs = maps:get(shared_consumers, State, #{}),
    Ls = maps:get(shared_lifecycle, State, #{}),
    As1 = maps:filter(fun({S, _P}, _Row) -> S =/= Sub end, As),
    Cs1 = maps:filter(fun({S, _C}, _Node) -> S =/= Sub end, Cs),
    Ls1 = Ls#{Sub => #{status => deleted, generation => Generation}},
    broker_cluster_cache:put_shared_assignments(As1),
    broker_cluster_cache:put_shared_consumers(Cs1),
    {State#{shared_assignments => As1, shared_consumers => Cs1,
            shared_lifecycle => Ls1}, {ok, deleted}, []}.

shared_restore(Sub, new, InitRows, Index, State) ->
    case maps:find(Sub, maps:get(shared_lifecycle, State, #{})) of
        {ok, #{status := live, generation := Gen}} ->
            {State, {ok, Gen}, []};
        _ ->
            restore_shared_incarnation(Sub, Index, InitRows, State)
    end;
shared_restore(Sub, undefined, InitRows, Index, State) ->
    case maps:find(Sub, maps:get(shared_lifecycle, State, #{})) of
        error -> restore_shared_incarnation(Sub, Index, InitRows, State);
        {ok, #{status := live, generation := Gen}} ->
            {State, {ok, Gen}, []};
        {ok, Current} ->
            {State, stale_generation(Current, undefined), []}
    end;
shared_restore(Sub, Expected, _InitRows, _Index, State) ->
    case maps:find(Sub, maps:get(shared_lifecycle, State, #{})) of
        {ok, #{status := live, generation := Expected}} ->
            {State, {ok, Expected}, []};
        {ok, Current} ->
            {State, stale_generation(Current, Expected), []};
        error ->
            {State, {error, {unknown_generation, Sub, Expected}}, []}
    end.

restore_shared_incarnation(Sub, Generation, InitRows, State) ->
    As = maps:get(shared_assignments, State, #{}),
    Cs = maps:get(shared_consumers, State, #{}),
    Ls = maps:get(shared_lifecycle, State, #{}),
    As1 = maps:merge(maps:filter(fun({S, _P}, _Row) -> S =/= Sub end, As),
                     InitRows),
    Cs1 = maps:filter(fun({S, _C}, _Node) -> S =/= Sub end, Cs),
    Ls1 = Ls#{Sub => #{status => live, generation => Generation}},
    broker_cluster_cache:put_shared_assignments(As1),
    broker_cluster_cache:put_shared_consumers(Cs1),
    {State#{shared_assignments => As1, shared_consumers => Cs1,
            shared_lifecycle => Ls1}, {ok, Generation}, []}.

shared_guard(Sub, undefined, State) ->
    case maps:is_key(Sub, maps:get(shared_lifecycle, State, #{})) of
        true -> {error, {generation_required, Sub}};
        false -> ok
    end;
shared_guard(Sub, Gen, State) ->
    case maps:find(Sub, maps:get(shared_lifecycle, State, #{})) of
        {ok, #{status := live, generation := Gen}} -> ok;
        {ok, Current} -> stale_generation(Current, Gen);
        error -> {error, {unknown_generation, Sub, Gen}}
    end.

stale_generation(#{status := Status, generation := Current}, Expected) ->
    {error, {stale_generation, Status, Current, Expected}}.

%% @doc Crash-release: return every offset held by a consumer *hosted on `Node''
%% to the pool, across all subs and partitions, and drop that node's consumer
%% entries. One atomic ra command (the state machine owns both tables), so a node
%% crash mid-release cannot leave a half-released table -- the same
%% monotonic-set-op property the other shared commands rely on (§9 decision 1).
%% Returns `{ok, Released}' (the number of offsets freed).
shared_release_node(Node, State) ->
    As = maps:get(shared_assignments, State, #{}),
    Cs = maps:get(shared_consumers, State, #{}),
    %% {Sub, ClientId} pairs hosted on the crashed node.
    Targets = maps:from_list(
                [{{Sub, C}, true}
                 || {{Sub, C}, Host} <- maps:to_list(Cs),
                    consumer_on(Host, Node, Sub, State)]),
    {As1, Released} =
        maps:fold(
          fun(Key = {Sub, _P}, Row, {Acc, Rel}) ->
                  Assigned = maps:get(assigned, Row, #{}),
                  {Keep, Gone} =
                      maps:fold(
                        fun(O, C, {K, G}) ->
                                case maps:is_key({Sub, C}, Targets) of
                                    true -> {K, G + 1};
                                    false -> {K#{O => C}, G}
                                end
                        end, {#{}, 0}, Assigned),
                  case Gone of
                      0 -> {Acc, Rel};
                      _ -> {Acc#{Key => Row#{assigned := Keep}}, Rel + Gone}
                  end
          end, {#{}, 0}, As),
    Cs1 = maps:filter(fun({_Sub, _C}, Host) ->
                              not consumer_on(Host, Node, undefined, State)
                      end, Cs),
    broker_cluster_cache:put_shared_assignments(As1),
    broker_cluster_cache:put_shared_consumers(Cs1),
    {State#{shared_assignments => As1, shared_consumers => Cs1},
     {ok, Released}, []}.

shared_reclaim(Sub, P, FromId, ToId, Offsets, Gen, State) ->
    case shared_guard(Sub, Gen, State) of
        ok -> shared_reclaim_row(Sub, P, FromId, ToId, Offsets, State);
        Error -> {State, Error, []}
    end.

shared_reclaim_row(Sub, P, FromId, ToId, Offsets, State) ->
    As = maps:get(shared_assignments, State, #{}),
    Key = {Sub, P},
    case maps:find(Key, As) of
        error ->
            {State, {error, not_found}, []};
        {ok, Row} ->
            Row1 = reclaim_offsets(Row, FromId, ToId, Offsets),
            As1 = As#{Key => Row1},
            broker_cluster_cache:put_shared_assignments(As1),
            {State#{shared_assignments => As1}, {ok, Offsets}, []}
    end.

shared_join(Sub, ClientId, Node, Gen, State) ->
    case shared_guard(Sub, Gen, State) of
        ok ->
            Cs = maps:get(shared_consumers, State, #{}),
            Host = case Gen of undefined -> Node; _ -> {Node, Gen} end,
            Cs1 = Cs#{{Sub, ClientId} => Host},
            broker_cluster_cache:put_shared_consumers(Cs1),
            {State#{shared_consumers => Cs1}, {ok, Node}, []};
        Error ->
            {State, Error, []}
    end.

shared_leave(Sub, ClientId, Gen, State) ->
    shared_leave_many([{Sub, Gen}], ClientId, State).

shared_leave_many(Members, ClientId, State) ->
    Errors = [Error || {Sub, Gen} <- Members,
                       {error, _} = Error <- [shared_guard(Sub, Gen, State)]],
    case Errors of
        [] -> leave_shared_members(Members, ClientId, State);
        [Error | _] -> {State, Error, []}
    end.

leave_shared_members(Members, ClientId, State) ->
    As = maps:get(shared_assignments, State, #{}),
    Cs = maps:get(shared_consumers, State, #{}),
    Targets = maps:from_keys([Sub || {Sub, _Gen} <- Members], true),
    As1 = maps:map(
             fun({Sub, _P}, Row) ->
                     case maps:is_key(Sub, Targets) of
                         true -> broker_cursor:release(Row, ClientId);
                         false -> Row
                     end
             end, As),
    Cs1 = maps:fold(fun({Sub, C}, Host, Acc) ->
                            case maps:is_key(Sub, Targets) andalso C =:= ClientId of
                                true -> Acc;
                                false -> Acc#{{Sub, C} => Host}
                            end
                    end, #{}, Cs),
    broker_cluster_cache:put_shared_assignments(As1),
    broker_cluster_cache:put_shared_consumers(Cs1),
    {State#{shared_assignments => As1, shared_consumers => Cs1},
     {ok, removed}, []}.

shared_consumers_on(Node, State) ->
    Cs = maps:get(shared_consumers, State, #{}),
    [ClientId || {{_Sub, ClientId}, Host} <- maps:to_list(Cs),
                 consumer_on(Host, Node, undefined, State)].

consumer_on({Host, Gen}, Node, Sub, State) ->
    Host =:= Node andalso
        case Sub of
            undefined -> true;
            _ -> shared_guard(Sub, Gen, State) =:= ok
        end;
consumer_on(Host, Node, _Sub, _State) ->
    Host =:= Node.

%% Move `Offsets' from FromId to ToId, but only where FromId currently holds them.
reclaim_offsets(Row, FromId, ToId, Offsets) ->
    Assigned = maps:get(assigned, Row, #{}),
    Acked = maps:get(acked, Row, #{}),
    Retries = maps:get(retries, Row, #{}),
    Assigned1 = lists:foldl(
                   fun(O, Acc) ->
                           case maps:get(O, Acc, undefined) of
                               FromId -> Acc#{O => ToId};
                               _ -> Acc
                           end
                   end, Assigned, Offsets),
    Row#{assigned := Assigned1, acked := Acked, retries := Retries}.

count_held(Row, ClientId) ->
    Assigned = maps:get(assigned, Row, #{}),
    length([1 || {_O, C} <- maps:to_list(Assigned), C =:= ClientId]).

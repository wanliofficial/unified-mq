%% @doc Kafka consumer-group coordinator facade and router (S5, K-17).
%%
%% K-17: the coordinator used to be one gen_server holding every tenant's and
%% group's membership, generation, assignment, waiters, rebalance timers and
%% committed offsets. Every JoinGroup/SyncGroup/Heartbeat/LeaveGroup/
%% OffsetCommit for every group queued behind every other group's, so one
%% hot group could stall an unrelated one.
%%
%% This module is now a thin façade and router. The group state machine itself
%% lives in `kafka_group_shard': N shards own disjoint `{Tenant, Group}' key
%% spaces, chosen by `erlang:phash2(Key, N)', and each holds membership,
%% generation, assignment, waiters, sweep timers **and its own slice of the
%% committed offsets** for the keys it owns.
%%
%% Routing rules:
%%   * per-group operations (join/sync/heartbeat/leave/close_member/commit/
%%     fetch_offsets/delete_group) are forwarded to the owning shard as a
%%     `gen_server:cast' that carries the *caller's* `From', so a parked
%%     JoinGroup parks on the shard while the façade stays free to route other
%%     groups. The façade's `handle_call' always answers `{noreply, ...}' and
%%     never blocks; the shard replies to the original caller with
%%     `gen_server:reply/2'.
%%   * `list_groups'/`describe_groups'/'all_committed' fan out with blocking
%%     `gen_server:call' to every shard and merge (these are rare admin reads).
%%
%% The durable offset log is opened **once** by this façade and replayed once;
%% the replayed map is sliced by the same `erlang:phash2' the routing uses and
%% each shard receives its slice. The log's writer is a single process, so
%% concurrent appends from different shards are safe. `close/1' is deliberately
%% *not* callable from a shard (it would close the shared writer for all), so
%% only the façade holds the store and closes it in `terminate/2'.
%%
%% Crash semantics: shards are `start_link'ed inside `init/1' and linked, not
%% trapping. A shard crash therefore takes the façade down and the supervisor
%% restarts it, losing in-memory group state exactly as the pre-K-17 single
%% process did. Committed offsets stay durable in the log.
%%
%% Classic Kafka group protocol, unchanged from the pre-K-17 single process:
%% JoinGroup performs a barrier-based rebalance, SyncGroup distributes the
%% leader's assignment, Heartbeat keeps members alive, LeaveGroup removes them,
%% and committed offsets are durable through `kafka_offset_store'.
%%
%% Deliberate v1 limits (documented in `docs/protocol-compatibility.md' §4.8):
%%   * one coordinator per shard on this node (no cross-node coordination);
%%   * committed offsets are durable, but the log is append-only (uncompacted);
%%   * session timeouts are swept every second; the group protocol is
%%     `consumer' only.
-module(kafka_group).

-behaviour(gen_server).

-export([start_link/0,
         join/9, sync/5, heartbeat/4, leave/3, close_member/3,
         commit/5, fetch_offsets/3, lag/3, all_committed/0,
         list_groups/1, describe_groups/2, delete_group/2,
         shards/0, shard_index/2]).

-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2,
         code_change/3]).

%% Fixed and deterministic so tests can reason about which shard owns a group.
-define(DEFAULT_SHARDS, 4).

-record(st, {store = disabled :: term(),
             shards = #{} :: #{non_neg_integer() => pid()},
             n = 1 :: pos_integer()}).

%%%_* API ----------------------------------------------------------------

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

%% @doc Join (or re-join) a group. `Protocols' is `[{Name, Metadata}]' as the
%% client sent them; `Metadata' is opaque to this module. Returns
%% `{ok, Reply}' with the fields the JoinGroup response needs,
%% `{error, Code, NewMemberId}' for the KIP-394 empty-id handshake, or
%% `{error, Code}' (e.g. INCONSISTENT_GROUP_PROTOCOL 23 when no assignor is
%% supported by every member).
%% The coordinator's internal group key is `{Tenant, Group}'. The same Kafka
%% group name in two tenants therefore has independent members, generations,
%% assignments, waiters, rebalance timers and committed offsets (ADR-036).
%% `ClientInfo' (`#{client_id, client_host}') is what DescribeGroups reports for
%% the member. It is metadata for introspection only; a caller without it (the
%% group tests) passes `#{}'.
%%
%% K-17: this is forwarded to the owning shard and answered there, so a parked
%% join does not block the façade or other groups.
-spec join(binary(), binary(), binary(), binary() | undefined, binary(),
          [{binary(), binary()}], integer(), integer(), map()) ->
          {ok, map()} | {error, integer()} | {error, integer(), binary()}.
join(Tenant, Group, MemberId, InstanceId, ProtocolType, Protocols, SessionMs,
     RebalanceMs, ClientInfo) ->
    gen_server:call(?MODULE, {join, {Tenant, Group}, MemberId, InstanceId,
                              ProtocolType, Protocols, SessionMs, RebalanceMs,
                              self(), ClientInfo},
                    timer:seconds(40)).

%% @doc Register the leader's assignments (non-empty) or wait for one. K-17:
%% forwarded to the owning shard; the shard keeps the client's `Pid' so a later
%% SyncGroup answer is delivered directly to it as `{kafka_sync_result, ...}'.
-spec sync(binary(), binary(), integer(), binary(), list()) ->
          {ok, binary()} | {wait, binary()} | {error, integer()}.
sync(Tenant, Group, Generation, MemberId, Assignments) ->
    gen_server:call(?MODULE, {sync, {Tenant, Group}, Generation, MemberId,
                              Assignments, self()}, timer:seconds(40)).

%% @doc A heartbeat answers `{ok, undefined}' when the member is alive at
%% `Generation', or `{error, Code}' (25 unknown member, 22 illegal generation,
%% 27 rebalance in progress) so the client knows to re-join. K-17: forwarded to
%% the owning shard.
-spec heartbeat(binary(), binary(), integer(), binary()) ->
          {ok, undefined} | {error, integer()}.
heartbeat(Tenant, Group, Generation, MemberId) ->
    gen_server:call(?MODULE, {heartbeat, {Tenant, Group}, Generation, MemberId}).

-spec leave(binary(), binary(), binary()) -> ok.
leave(Tenant, Group, MemberId) ->
    gen_server:call(?MODULE, {leave, {Tenant, Group}, MemberId}).

%% @doc A dropped connection is not a leave for a static member (KIP-394): it
%% keeps its slot so a reconnect resumes it without a rebalance.
-spec close_member(binary(), binary(), binary()) -> ok.
close_member(Tenant, Group, MemberId) ->
    gen_server:call(?MODULE, {close_member, {Tenant, Group}, MemberId}).

-spec commit(binary(), binary(), integer(), binary(),
            [{binary(), [integer()], integer(), binary()}]) -> ok | {error, integer()}.
commit(Tenant, Group, Generation, MemberId, Offsets) ->
    gen_server:call(?MODULE, {commit, {Tenant, Group}, Generation, MemberId,
                              Offsets}).

-spec fetch_offsets(binary(), binary(), all | [{binary(), [integer()]}]) ->
          [{binary(), [integer()], integer(), binary()}].
fetch_offsets(Tenant, Group, Topics) ->
    gen_server:call(?MODULE, {fetch_offsets, {Tenant, Group}, Topics}).

%% @doc Consumer lag for one group, per committed `{Topic, Partition}' (K-14):
%% `[#{topic, partition, committed, high, lag}]', where `lag = high - committed'
%% (clamped at 0) and `high'/`lag' are `undefined' when the log's high watermark
%% cannot be resolved (index warming or down). `Topics' is `all' or the same
%% `[{Topic, [Partition]}]' shape `fetch_offsets/3' takes.
%%
%% The coordinator owns the committed offsets but not the log, so the high
%% watermark (and the periodic node-wide gauge) is computed by `kafka_lag'. This
%% keeps `kafka_group' a pure coordinator: the index calls happen in the caller,
%% never inside the coordinator's message loop. K-17 does not change that: the
%% façade routes `fetch_offsets' and `all_committed' to shards, but `lag/3' is
%% still answered entirely by `kafka_lag' in the caller's process.
-spec lag(binary(), binary(), all | [{binary(), [integer()]}]) -> [map()].
lag(Tenant, Group, Topics) ->
    kafka_lag:lag(Tenant, Group, Topics).

%% @doc Every committed offset on this node,
%% `[{Tenant, Group, Topic, Partition, Offset}]'. Tenant-agnostic by
%% construction: it backs the node-wide `kafka_consumer_lag_max' gauge. K-17:
%% gathered by fanning out to every shard and concatenating.
-spec all_committed() -> [{binary(), binary(), binary(), integer(), integer()}].
all_committed() ->
    gen_server:call(?MODULE, all_committed).

%% @doc Every group of this tenant, as `#{id, protocol_type, protocol, state,
%% members}' (K-11 ListGroups/DescribeGroups). Scoped by tenant for the same
%% reason offsets are (ADR-036): a group name is not unique across tenants.
%% K-17: gathered by fanning out to every shard and concatenating.
-spec list_groups(binary()) -> [map()].
list_groups(Tenant) ->
    gen_server:call(?MODULE, {list_groups, Tenant}).

%% @doc One answer per requested name, `{ok, Group}' or `{error, 69}'. `Group'
%% carries the same fields as `list_groups/1' plus per-member introspection.
%% K-17: each name is routed to the shard that owns it; answers keep the
%% requested order.
-spec describe_groups(binary(), [binary()]) ->
          [{ok, map()} | {error, integer()}].
describe_groups(Tenant, Names) ->
    gen_server:call(?MODULE, {describe_groups, Tenant, Names}).

%% @doc Delete a group: drop its live state and tombstone its committed offsets
%% (K-11 DeleteGroups). A re-join afterwards is a brand-new group with the
%% generation reset, which is Kafka's own semantics. K-17: routed to the owning
%% shard.
-spec delete_group(binary(), binary()) -> ok | {error, integer()}.
delete_group(Tenant, Group) ->
    gen_server:call(?MODULE, {delete_group, Tenant, Group}).

%% @doc The shard pids, ordered by shard index (`0..N-1'). For tests and
%% introspection: `lists:nth(Index + 1, kafka_group:shards())' is the shard that
%% owns a group whose `shard_index/2' is `Index'.
-spec shards() -> [pid()].
shards() ->
    gen_server:call(?MODULE, shards).

%% @doc The shard index that owns `{Tenant, Group}' (`0..N-1'). The same
%% `erlang:phash2' the offset-log slicing and the routing use, so a test can
%% predict which shard holds a group's state.
-spec shard_index(binary(), binary()) -> non_neg_integer().
shard_index(Tenant, Group) ->
    gen_server:call(?MODULE, {shard_index, Tenant, Group}).

%%%_* gen_server ---------------------------------------------------------

init([]) ->
    N = shard_count(),
    case kafka_offset_store:open() of
        {ok, Store} ->
            %% Open and replay the log once, then hand each shard its slice so
            %% boot cost stays O(n) in total rather than O(n) per shard.
            All = kafka_offset_store:replay(Store),
            case start_shards(N, Store, All) of
                {ok, Shards} -> {ok, #st{store = Store, shards = Shards, n = N}};
                {error, Reason} -> {stop, Reason}
            end;
        disabled ->
            case start_shards(N, disabled, #{}) of
                {ok, Shards} -> {ok, #st{store = disabled, shards = Shards, n = N}};
                {error, Reason} -> {stop, Reason}
            end;
        {error, Reason} ->
            %% Refuse to boot on a broken offset log: falling back to memory
            %% would acknowledge commits that the next restart forgets.
            {stop, {offset_store_open_failed, Reason}}
    end.

%% Per-group operations never block the façade: forward with the caller's `From'
%% and let the shard answer. A parked JoinGroup parks on the shard.
handle_call({join, Group, MemberId, InstanceId, ProtocolType, Protocols, Sess,
             Rebal, _Pid, ClientInfo}, From, State) ->
    Shard = shard_for(Group, State),
    gen_server:cast(Shard, {forward, From,
                            {join, Group, MemberId, InstanceId, ProtocolType,
                             Protocols, Sess, Rebal, ClientInfo}}),
    {noreply, State};
handle_call({sync, Group, Generation, MemberId, Assignments, Pid}, From, State) ->
    Shard = shard_for(Group, State),
    gen_server:cast(Shard, {forward, From,
                            {sync, Group, Generation, MemberId, Assignments, Pid}}),
    {noreply, State};
handle_call({heartbeat, Group, Generation, MemberId}, From, State) ->
    Shard = shard_for(Group, State),
    gen_server:cast(Shard, {forward, From,
                            {heartbeat, Group, Generation, MemberId}}),
    {noreply, State};
handle_call({leave, Group, MemberId}, From, State) ->
    Shard = shard_for(Group, State),
    gen_server:cast(Shard, {forward, From, {leave, Group, MemberId}}),
    {noreply, State};
handle_call({close_member, Group, MemberId}, From, State) ->
    Shard = shard_for(Group, State),
    gen_server:cast(Shard, {forward, From, {close_member, Group, MemberId}}),
    {noreply, State};
handle_call({commit, Group, Generation, MemberId, Offsets}, From, State) ->
    Shard = shard_for(Group, State),
    gen_server:cast(Shard, {forward, From,
                            {commit, Group, Generation, MemberId, Offsets}}),
    {noreply, State};
handle_call({fetch_offsets, Group, Topics}, From, State) ->
    Shard = shard_for(Group, State),
    gen_server:cast(Shard, {forward, From, {fetch_offsets, Group, Topics}}),
    {noreply, State};
handle_call({delete_group, Tenant, Group}, From, State) ->
    Key = {Tenant, Group},
    Shard = shard_for(Key, State),
    gen_server:cast(Shard, {forward, From, {delete_group, Key}}),
    {noreply, State};

%% Admin reads fan out to every shard and merge. They block the façade, which is
%% fine: they are rare, they touch no group's state, and the shards answer them
%% with ordinary replies (never a parked `From').
handle_call({list_groups, Tenant}, _From, State) ->
    %% Groups come back sorted within each shard; the merged answer is in shard
    %% concatenation order. Kafka's ListGroups does not promise an order and the
    %% pre-K-17 implementation's sort was incidental, so this is not a contract
    %% change (client-visible set is identical).
    Reply = lists:append([safe_call(S, {list_groups, Tenant})
                          || S <- shard_list(State)]),
    {reply, Reply, State};
handle_call({describe_groups, Tenant, Names}, _From, State) ->
    Shards = State#st.shards,
    Reply = [describe_one(Shards, Tenant, Name) || Name <- Names],
    {reply, Reply, State};
handle_call(all_committed, _From, State) ->
    Reply = lists:append([safe_call(S, all_committed)
                          || S <- shard_list(State)]),
    {reply, Reply, State};
handle_call(shards, _From, State) ->
    {reply, shard_list(State), State};
handle_call({shard_index, Tenant, Group}, _From, State) ->
    {reply, shard_for_index({Tenant, Group}, State), State};
handle_call(_Req, _From, State) ->
    {reply, {error, unsupported}, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info(_Other, State) ->
    {noreply, State}.

%% Only the façade holds the store, so only it closes it. A shard crashing takes
%% the façade down first (linked, not trapping), so a shard never outlives the
%% façade's decision to close the shared writer.
terminate(_Reason, #st{store = Store}) ->
    kafka_offset_store:close(Store).

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

%%%_* Routing ------------------------------------------------------------

%% The shard that owns `GroupKey' (`{Tenant, Group}').
shard_for(GroupKey, #st{shards = Shards}) ->
    maps:get(shard_for_index(GroupKey, Shards), Shards).

shard_for_index(GroupKey, #st{shards = Shards}) ->
    erlang:phash2(GroupKey, maps:size(Shards));
shard_for_index(GroupKey, Shards) when is_map(Shards) ->
    erlang:phash2(GroupKey, maps:size(Shards)).

%% Shard pids ordered by index `0..N-1'.
shard_list(#st{shards = Shards}) ->
    [maps:get(I, Shards) || I <- lists:seq(0, maps:size(Shards) - 1)].

%% Route one DescribeGroups name to its shard and keep the requested order.
describe_one(Shards, Tenant, Name) ->
    I = erlang:phash2({Tenant, Name}, maps:size(Shards)),
    safe_call(maps:get(I, Shards), {describe_group, Tenant, Name}).

%% A shard is linked to the façade and a crash takes the façade down, so under
%% normal operation every shard answers. The guard keeps a fan-out from dying
%% if a shard is somehow already gone.
safe_call(Shard, Req) ->
    try gen_server:call(Shard, Req, timer:seconds(10))
    catch _:_ -> []
    end.

%%%_* Shard startup ------------------------------------------------------

start_shards(N, Store, AllOffsets) ->
    Slices = slice_offsets(AllOffsets, N),
    start_shards(lists:seq(0, N - 1), N, Store, Slices, #{}).

start_shards([], _N, _Store, _Slices, Acc) ->
    {ok, Acc};
start_shards([I | Rest], N, Store, Slices, Acc) ->
    Slice = maps:get(I, Slices),
    case kafka_group_shard:start_link(I, N, Store, Slice) of
        {ok, Pid} -> start_shards(Rest, N, Store, Slices, Acc#{I => Pid});
        {error, Reason} -> {error, {shard_start_failed, I, Reason}}
    end.

%% Slice the replayed offset map by the same `erlang:phash2' the routing uses.
%% The map key is `{{Tenant, Group}, Topic, Partition}'; the group key is its
%% first element, so a group's offsets all land on the shard that owns the group.
slice_offsets(AllOffsets, N) ->
    Initial = maps:from_list([{I, #{}} || I <- lists:seq(0, N - 1)]),
    maps:fold(
      fun(Key, Value, Acc) ->
              I = erlang:phash2(element(1, Key), N),
              Acc#{I := maps:put(Key, Value, maps:get(I, Acc))}
      end, Initial, AllOffsets).

%%%_* Config -------------------------------------------------------------

%% Fixed, deterministic shard count. `group_shards' defaults to 4; a misconfigured
%% value (< 1) degrades to a single shard rather than refusing to boot.
shard_count() ->
    case application:get_env(broker_proto_kafka, group_shards, ?DEFAULT_SHARDS) of
        N when is_integer(N), N >= 1 -> N;
        _ -> 1
    end.

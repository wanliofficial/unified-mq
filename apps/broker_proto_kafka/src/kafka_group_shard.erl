%% @doc One shard of the Kafka consumer-group coordinator (K-17).
%%
%% `kafka_group' is the public facade and router; this module holds the group
%% state machine for the subset of `{Tenant, Group}' keys whose
%% `erlang:phash2(Key, N)' equals its index. Sharding exists because the
%% coordinator used to be a single gen_server: every group's
%% JoinGroup/SyncGroup/Heartbeat/LeaveGroup/OffsetCommit, every rebalance
%% barrier and every offset-log fsync queued behind every other group's.
%%
%% A shard owns, for its keys only:
%%   * membership, generation, assignment, rebalance and waiter state;
%%   * committed offsets;
%%   * the sweep timer and the rebalance timeouts.
%%
%% The durable offset log is opened once by the facade and handed to every
%% shard. The log is append-only and its writer is a single process, so
%% concurrent appends from different shards are safe; `close/1' is not (closing
%% from one shard would close it for all), so only the facade contains it.
%%
%% Protocol with the facade:
%%   * `{forward, From, Op}' arrives as a `gen_server:cast', carrying the
%%     *caller's* `From', so a parked JoinGroup parks here while the facade
%%     stays free to route other groups. Every forwarded op answers its caller
%%     with `gen_server:reply/2' explicitly.
%%   * `{list_groups, _} | {describe_group, _, _} | all_committed' arrive as
%%     calls from the facade's fan-out and are answered with ordinary replies.
%%
%% Classic Kafka group protocol, unchanged from the pre-K-17 single process:
%% JoinGroup performs a barrier-based rebalance, SyncGroup distributes the
%% leader's assignment, Heartbeat keeps members alive, LeaveGroup removes them,
%% and committed offsets are durable through `kafka_offset_store'.
%%
%% Deliberate limits (documented in `docs/protocol-compatibility.md' §4.8):
%%   * one coordinator per shard on this node (no cross-node coordination);
%%   * committed offsets are durable, but the log is append-only;
%%   * session timeouts are swept every second; `consumer' protocol only.
-module(kafka_group_shard).

-behaviour(gen_server).

-export([start_link/4]).

-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2,
         code_change/3]).

-define(SWEEP_MS, 1000).
-define(DEFAULT_SESSION_MS, 10000).
-define(DEFAULT_REBALANCE_MS, 5000).
-define(EMPTY_ASSIGNMENT, <<0:16/signed, 0:32/signed, -1:32/signed>>).

%% Kafka error codes used here.
-define(UNKNOWN_MEMBER_ID, 25).
-define(ILLEGAL_GENERATION, 22).
-define(INCONSISTENT_GROUP_PROTOCOL, 23).
-define(REBALANCE_IN_PROGRESS, 27).
-define(MEMBER_ID_REQUIRED, 79).
-define(UNKNOWN_SERVER_ERROR, -1).
%% K-11: DescribeGroups/DeleteGroups answer GROUP_ID_NOT_FOUND (69) for a group
%% this coordinator has never heard of (NON_EMPTY_GROUP is 68).
-define(GROUP_ID_NOT_FOUND, 69).
-define(NON_EMPTY_GROUP, 68).
%% K-12 (KIP-394): a member id that no longer owns its `group.instance.id' is
%% fenced with this code so the stale connection stops acting on the group.
-define(FENCED_INSTANCE_ID, 73).

%%%_* API ----------------------------------------------------------------

%% @doc Start shard `Index' of `Count'. The facade owns the store and the
%% replayed offset log; it hands this shard its slice of the offsets (the keys
%% whose group routes here) plus the shared, already-opened store handle.
start_link(Index, Count, Store, Slice) ->
    gen_server:start_link(?MODULE, {Index, Count, Store, Slice}, []).

%%%_* gen_server ---------------------------------------------------------

init({_Index, _Count, Store, Slice}) ->
    erlang:send_after(?SWEEP_MS, self(), sweep),
    {ok, #{groups => #{}, offsets => Slice, store => Store}}.

handle_call({list_groups, Tenant}, _From, State) ->
    Groups = maps:get(groups, State),
    Active = [{G, Grp} || {{T, G}, Grp} <- maps:to_list(Groups), T =:= Tenant],
    %% A group with committed offsets but no live members still exists from a
    %% client's point of view (Kafka reports it as Empty). The `groups' map only
    %% holds live groups, so the offset log is what keeps these visible.
    OffsetOnly = [G || {{{T, G}, _Topic, _Partition}, _} <- maps:to_list(
                                                             maps:get(offsets, State)),
                       T =:= Tenant,
                       not lists:keymember(G, 1, Active)],
    Reply = [group_summary(G, Grp) || {G, Grp} <- lists:sort(Active)] ++
            [group_summary(G, new_group()) || G <- lists:usort(OffsetOnly)],
    {reply, Reply, State};
handle_call({describe_group, Tenant, Name}, _From, State) ->
    Reply = case maps:find({Tenant, Name}, maps:get(groups, State)) of
                {ok, Grp} ->
                    {ok, described_group(Name, Grp)};
                error ->
                    case has_committed_offsets(Tenant, Name, State) of
                        true -> {ok, described_group(Name, new_group())};
                        false -> {error, ?GROUP_ID_NOT_FOUND}
                    end
            end,
    {reply, Reply, State};
handle_call(all_committed, _From, State) ->
    Entries = [{Tenant, Group, T, P, O}
               || {{{Tenant, Group}, T, P}, {O, _M}}
                      <- maps:to_list(maps:get(offsets, State))],
    {reply, Entries, State};
handle_call(_Req, _From, State) ->
    {reply, {error, unsupported}, State}.

%% Every per-group operation arrives here as a cast, already routed by the
%% facade. The reply always goes straight to the original caller (`From'), never
%% to the facade, so the facade never waits on a parked barrier.
handle_cast({forward, From, Op}, State) ->
    {noreply, handle_forward(From, Op, State)};
handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info(sweep, State) ->
    Now = now_ms(),
    Groups = maps:map(fun(_G, Grp) -> sweep_group(Grp, Now) end,
                      maps:get(groups, State)),
    erlang:send_after(?SWEEP_MS, self(), sweep),
    {noreply, State#{groups := Groups}};
handle_info({rebalance_timeout, Group, Generation}, State) ->
    Groups = maps:get(groups, State),
    case maps:find(Group, Groups) of
        {ok, #{generation := Generation} = Grp} ->
            {Replies, State1} = complete_rebalance(Group, Grp, State),
            maps:foreach(fun(_Id, {From, Reply}) ->
                                 gen_server:reply(From, Reply)
                         end, Replies),
            {noreply, State1};
        _ ->
            {noreply, State}
    end;
handle_info(_Other, State) ->
    {noreply, State}.

%% The store belongs to the facade: closing it here would close it for the other
%% shards too.
terminate(_Reason, _State) ->
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

%%%_* Forwarded operations -------------------------------------------------

handle_forward(From, {join, Group, MemberId, InstanceId, ProtocolType,
                      Protocols, Sess, Rebal, ClientInfo}, State) ->
    case MemberId of
        <<>> ->
            %% KIP-394: an empty member id gets a generated one and
            %% MEMBER_ID_REQUIRED.
            Id = new_member_id(),
            gen_server:reply(From, {error, ?MEMBER_ID_REQUIRED, Id}),
            State;
        _ ->
            case do_join(Group, MemberId, InstanceId, ProtocolType, Protocols, Sess,
                         Rebal, From, ClientInfo, State) of
                {reply, Reply, State1} ->
                    gen_server:reply(From, Reply),
                    State1;
                {deferred, State1} ->
                    State1
            end
    end;
handle_forward(From, {sync, Group, Generation, MemberId, Assignments, Pid},
               State) ->
    {Reply, State1} = do_sync(Group, Generation, MemberId, Assignments, Pid, State),
    gen_server:reply(From, Reply),
    State1;
handle_forward(From, {heartbeat, Group, Generation, MemberId}, State) ->
    {Reply, State1} = do_heartbeat(Group, Generation, MemberId, State),
    gen_server:reply(From, Reply),
    State1;
handle_forward(From, {leave, Group, MemberId}, State) ->
    %% An explicit LeaveGroup removes the member even when it is static: the
    %% client is deliberately giving up its instance.
    gen_server:reply(From, ok),
    remove_member(Group, MemberId, permanent, State);
handle_forward(From, {close_member, Group, MemberId}, State) ->
    %% K-12: a dropped connection is not a leave for a static member -- it keeps
    %% its slot so a reconnect resumes it without a rebalance (KIP-394).
    gen_server:reply(From, ok),
    remove_member(Group, MemberId, transient, State);
handle_forward(From, {commit, Group, Generation, MemberId, Offsets}, State) ->
    case commit_error(Group, Generation, MemberId, State) of
        ok ->
            Store = maps:get(store, State),
            Entries = [{Group, Topic, Partition, Offset, Meta}
                       || {Topic, Partition, Offset, Meta} <- Offsets],
            case kafka_offset_store:append(Store, Entries) of
                ok ->
                    Persisted = maps:get(offsets, State),
                    New = lists:foldl(
                            fun({Topic, Partition, Offset, Meta}, Acc) ->
                                    Acc#{{Group, Topic, Partition} => {Offset, Meta}}
                            end, Persisted, Offsets),
                    gen_server:reply(From, ok),
                    State#{offsets := New};
                {error, Reason} ->
                    %% The commit was not durable, so the in-memory map must not
                    %% move either: an OffsetFetch of a phantom commit would be
                    %% worse than a retryable error.
                    logger:error("offset commit append failed: ~p", [Reason]),
                    gen_server:reply(From, {error, ?UNKNOWN_SERVER_ERROR}),
                    State
            end;
        {error, _Code} = Error ->
            gen_server:reply(From, Error),
            State
    end;
handle_forward(From, {fetch_offsets, Group, Topics}, State) ->
    Persisted = maps:get(offsets, State),
    Reply =
        case Topics of
            all ->
                [{T, P, O, M} || {{G, T, P}, {O, M}} <- maps:to_list(Persisted),
                                  G =:= Group];
            _ ->
                lists:flatmap(
                  fun({T, Partitions}) ->
                          [{T, P, O, M} || P <- Partitions,
                                           {O, M} <- [maps:get({Group, T, P},
                                                               Persisted,
                                                               {-1, <<>>})]]
                  end, Topics)
        end,
    gen_server:reply(From, Reply),
    State;
handle_forward(From, {delete_group, GroupKey}, State) ->
    {Reply, State1} = do_delete_group(GroupKey, State),
    gen_server:reply(From, Reply),
    State1;
handle_forward(From, _Other, State) ->
    gen_server:reply(From, {error, unsupported}),
    State.

%%%_* Join ---------------------------------------------------------------

%% Returns `{reply, Reply, State}' when this caller can be answered inline, or
%% `{deferred, State}' when its JoinGroup is parked until the barrier completes.
%%
%% K-12 (KIP-394): a join carrying a non-null `group.instance.id' that is
%% already held by a member is a *static rejoin*, not a new member. It is routed
%% away from the barrier so a brief disconnect does not churn the group.
do_join(Group, MemberId, InstanceId, ProtocolType, Protocols, Sess, Rebal, From,
        ClientInfo, State) ->
    Grp0 = maps:get(Group, maps:get(groups, State), new_group()),
    case static_owner(InstanceId, Grp0) of
        none ->
            do_rebalance_join(Group, MemberId, InstanceId, ProtocolType, Protocols,
                              Sess, Rebal, From, ClientInfo, State);
        OwnerId ->
            static_rejoin(Group, MemberId, OwnerId, InstanceId, ProtocolType,
                          Protocols, Sess, Rebal, From, ClientInfo, State)
    end.

%% The member id currently holding `InstanceId', or `none'. Only a non-null
%% instance id participates; a dynamic member (null) never matches.
static_owner(undefined, _Grp) ->
    none;
static_owner(InstanceId, Grp) ->
    case [Id || {Id, M} <- maps:to_list(maps:get(members, Grp)),
                maps:get(instance_id, M, undefined) =:= InstanceId] of
        [Id | _] -> Id;
        [] -> none
    end.

%% The classic barrier join: starts (or joins) a rebalance and parks the caller
%% until every known member has rejoined.
do_rebalance_join(Group, MemberId, InstanceId, ProtocolType, Protocols, Sess,
                  Rebal, From, ClientInfo, State) ->
    Groups = maps:get(groups, State),
    Grp0 = maps:get(Group, Groups, new_group()),
    %% Start the rebalance *before* adding this member: begin_rebalance marks
    %% every known member as "must re-join", and the caller itself has already
    %% joined, so it must not be cleared again.
    Grp1 = case maps:get(rebalancing, Grp0, false) of
               true -> Grp0;
               false -> begin_rebalance(Grp0)
           end,
    Members0 = maps:get(members, Grp1),
    Member0 = maps:get(MemberId, Members0, #{}),
    Member = maps:merge(Member0, ClientInfo#{instance_id => InstanceId,
                                             protocols => Protocols,
                                             session_timeout => Sess,
                                             last_seen => now_ms(),
                                             joined => true}),
    Grp2 = Grp1#{members := Members0#{MemberId => Member},
                 protocol_type := ProtocolType,
                 rebalance_timeout := Rebal},
    %% Register this caller as a waiter *before* checking the barrier:
    %% complete_rebalance/3 answers exactly the waiters it finds.
    Waiters = maps:get(join_waiters, Grp2),
    Grp3 = Grp2#{join_waiters := Waiters#{MemberId => From}},
    Members = maps:get(members, Grp3),
    case lists:all(fun(M) -> maps:get(joined, M) end, maps:values(Members)) of
        true ->
            {Replies, State1} = complete_rebalance(Group, Grp3, State),
            case maps:take(MemberId, Replies) of
                {{_From, Reply}, Rest} ->
                    maps:foreach(fun(_Id, {OtherFrom, OtherReply}) ->
                                         gen_server:reply(OtherFrom, OtherReply)
                                 end, Rest),
                    {reply, Reply, State1};
                error ->
                    {reply, {error, ?UNKNOWN_MEMBER_ID}, State1}
            end;
        false ->
            Generation = maps:get(generation, Grp3),
            _ = erlang:send_after(rebalance_timeout(Grp3), self(),
                                  {rebalance_timeout, Group, Generation}),
            {deferred,
             State#{groups := (maps:get(groups, State))#{Group => Grp3}}}
    end.

%% A static member is rejoining (its instance id is already known). On a stable
%% group this is the whole point of KIP-394: refresh it in place and hand back
%% the current generation and assignment, without opening a rebalance. If a
%% rebalance is already open the member simply takes part in it -- but a stale
%% member id (the same instance under its previous id) is fenced first so the
%% instance is not counted twice.
static_rejoin(Group, MemberId, OwnerId, InstanceId, ProtocolType, Protocols,
              Sess, Rebal, From, ClientInfo, State) ->
    Grp = maps:get(Group, maps:get(groups, State)),
    case maps:get(rebalancing, Grp, false) of
        true ->
            State1 = maybe_fence(Group, MemberId, OwnerId, State),
            do_rebalance_join(Group, MemberId, InstanceId, ProtocolType, Protocols,
                              Sess, Rebal, From, ClientInfo, State1);
        false ->
            Grp1 = adopt_static(Grp, MemberId, OwnerId, InstanceId, ProtocolType,
                                Protocols, Sess, Rebal, ClientInfo),
            State1 = put_group(Group, Grp1, State),
            State2 = maybe_fence_waiters(Group, MemberId, OwnerId, State1),
            Reply = {ok, join_reply(MemberId, maps:get(leader, Grp1),
                                    maps:get(protocol, Grp1, <<"range">>), Grp1,
                                    maps:get(members, Grp1))},
            {reply, Reply, State2}
    end.

%% Move the instance to `MemberId' (which may equal the old owner), keeping the
%% generation, the assignment and the leadership. A member id change transfers
%% the stored assignment and the leader role to the new id.
adopt_static(Grp, MemberId, OwnerId, InstanceId, ProtocolType, Protocols, Sess,
             Rebal, ClientInfo) ->
    Members0 = maps:get(members, Grp),
    Old = maps:get(OwnerId, Members0),
    Member = maps:merge(Old, ClientInfo#{instance_id => InstanceId,
                                         protocols => Protocols,
                                         session_timeout => Sess,
                                         last_seen => now_ms(),
                                         joined => true}),
    Members = (maps:remove(OwnerId, Members0))#{MemberId => Member},
    Assignments0 = maps:get(assignments, Grp),
    Assignments = case maps:take(OwnerId, Assignments0) of
                      {Assignment, Rest} -> Rest#{MemberId => Assignment};
                      error -> Assignments0
                  end,
    Leader = case maps:get(leader, Grp) of
                 OwnerId -> MemberId;
                 L -> L
             end,
    Grp#{members := Members,
         assignments := Assignments,
         leader := Leader,
         protocol_type := ProtocolType,
         rebalance_timeout := Rebal}.

maybe_fence(_Group, MemberId, MemberId, State) ->
    State;
maybe_fence(Group, _MemberId, OwnerId, State) ->
    fence_member(Group, OwnerId, State).

maybe_fence_waiters(_Group, MemberId, MemberId, State) ->
    State;
maybe_fence_waiters(Group, _MemberId, OwnerId, State) ->
    fence_waiters(Group, OwnerId, State).

%% Remove a superseded static member id: the instance now belongs to a newer id,
%% so the old one must not act on the group any more.
fence_member(Group, OwnerId, State) ->
    Grp = maps:get(Group, maps:get(groups, State)),
    Grp1 = Grp#{members := maps:remove(OwnerId, maps:get(members, Grp)),
                assignments := maps:remove(OwnerId,
                                           maps:get(assignments, Grp)),
                leader := case maps:get(leader, Grp) of
                              OwnerId -> undefined;
                              L -> L
                          end},
    fence_waiters(Group, OwnerId, put_group(Group, Grp1, State)).

%% Answer a fenced member's parked JoinGroup/SyncGroup with FENCED_INSTANCE_ID,
%% so its (stale) connection learns it no longer owns the instance.
fence_waiters(Group, OwnerId, State) ->
    Grp = maps:get(Group, maps:get(groups, State)),
    Generation = maps:get(generation, Grp),
    {JoinWaiters, SyncWaiters} =
        case maps:take(OwnerId, maps:get(join_waiters, Grp)) of
            {From, Rest} ->
                gen_server:reply(From, {error, ?FENCED_INSTANCE_ID}),
                {Rest, maps:get(sync_waiters, Grp)};
            error ->
                {maps:get(join_waiters, Grp), maps:get(sync_waiters, Grp)}
        end,
    SyncWaiters1 =
        case maps:take(OwnerId, SyncWaiters) of
            {{Pid, _}, Rest2} ->
                Pid ! {kafka_sync_result, Group, Generation, OwnerId,
                       {error, ?FENCED_INSTANCE_ID}},
                Rest2;
            error ->
                SyncWaiters
        end,
    put_group(Group, Grp#{join_waiters := JoinWaiters,
                          sync_waiters := SyncWaiters1}, State).

put_group(Group, Grp, State) ->
    State#{groups := (maps:get(groups, State))#{Group => Grp}}.

begin_rebalance(Grp) ->
    Generation = maps:get(generation, Grp) + 1,
    Members = maps:map(fun(_Id, M) -> M#{joined => false} end,
                       maps:get(members, Grp)),
    Grp#{generation := Generation,
         members := Members,
         assignments := #{},
         rebalancing := true,
         join_waiters := #{}}.

%% Answers every waiting join with the same member list; members that did not
%% re-join in time are dropped (their session is over). Returns
%% `#{MemberId => {From, Reply}}' plus the new state, so the inline caller can
%% take its own reply instead of having it sent twice.
%%
%% When no assignor is supported by every member the generation still closes,
%% but every waiter gets INCONSISTENT_GROUP_PROTOCOL and the chosen protocol is
%% cleared so the next rebalance votes again.
complete_rebalance(Group, Grp, State) ->
    Waiters = maps:get(join_waiters, Grp),
    Members0 = maps:get(members, Grp),
    Members = maps:filter(fun(_Id, M) -> maps:get(joined, M) end, Members0),
    Members1 = maps:map(fun(_Id, M) -> M#{joined => true} end, Members),
    case choose_protocol(Grp, Members) of
        {ok, Protocol} ->
            Leader = leader(Grp, Members),
            Replies =
                maps:from_list(
                  [{MemberId,
                    {From,
                     case maps:is_key(MemberId, Members) of
                         true ->
                             {ok, join_reply(MemberId, Leader, Protocol, Grp,
                                             Members)};
                         false ->
                             {error, ?UNKNOWN_MEMBER_ID}
                     end}}
                   || {MemberId, From} <- maps:to_list(Waiters)]),
            Grp1 = Grp#{join_waiters := #{},
                        members := Members1,
                        leader := Leader,
                        protocol := Protocol,
                        rebalancing := false},
            {Replies, State#{groups := (maps:get(groups, State))#{Group => Grp1}}};
        error ->
            Replies =
                maps:from_list(
                  [{MemberId,
                    {From, {error, ?INCONSISTENT_GROUP_PROTOCOL}}}
                   || {MemberId, From} <- maps:to_list(Waiters)]),
            Grp1 = Grp#{join_waiters := #{},
                        members := Members1,
                        protocol := undefined,
                        rebalancing := false},
            {Replies, State#{groups := (maps:get(groups, State))#{Group => Grp1}}}
    end.

join_reply(MemberId, Leader, Protocol, Grp, Members) ->
    #{generation => maps:get(generation, Grp),
      protocol => Protocol,
      leader => Leader,
      member_id => MemberId,
      members =>
          case MemberId =:= Leader of
              true ->
                  [{Id, maps:get(instance_id, M, undefined),
                    metadata_for(Protocol, M)}
                   || {Id, M} <- lists:sort(maps:to_list(Members))];
              false ->
                  []
          end}.

%% Pick the assignor for the new generation. Kafka requires the chosen protocol
%% to be understood by *every* member, so this intersects the members' lists
%% rather than taking the first member's first entry: a member that only speaks
%% `roundrobin' must never be handed a `range' assignment (or vice versa).
%%
%% A member that sent no protocols is a wildcard (the test harness opens groups
%% with `[]'); it constrains nothing. When no common protocol exists the join
%% fails with INCONSISTENT_GROUP_PROTOCOL, which is what kafka-clients expects
%% when members have no assignor in common.
choose_protocol(Grp, Members) ->
    %% Sorted member ids keep the choice deterministic regardless of map order.
    Lists = [protocol_names(M)
             || {_Id, M} <- lists:sort(maps:to_list(Members)),
                protocol_names(M) =/= []],
    case dedup(lists:append(Lists)) of
        [] ->
            %% Nobody sent a list: keep the historical fallback.
            {ok, <<"range">>};
        Candidates ->
            case [P || P <- Candidates, supported_by_all(P, Lists)] of
                [] -> error;
                Eligible -> {ok, prefer(maps:get(protocol, Grp, undefined), Eligible)}
            end
    end.

protocol_names(Member) ->
    [Name || {Name, _} <- maps:get(protocols, Member, [])].

supported_by_all(Protocol, Lists) ->
    lists:all(fun(Names) -> lists:member(Protocol, Names) end, Lists).

%% Stay on the protocol already in use when it is still supported, so an
%% unrelated rebalance does not churn the assignor (and its sticky assignment
%% metadata). Otherwise take the first common protocol in member preference
%% order.
prefer(undefined, [Protocol | _]) ->
    Protocol;
prefer(Current, Eligible) ->
    case lists:member(Current, Eligible) of
        true -> Current;
        false -> hd(Eligible)
    end.

dedup(List) ->
    dedup(List, []).

dedup([], Acc) ->
    lists:reverse(Acc);
dedup([H | T], Acc) ->
    case lists:member(H, Acc) of
        true -> dedup(T, Acc);
        false -> dedup(T, [H | Acc])
    end.

metadata_for(Protocol, Member) ->
    case lists:keyfind(Protocol, 1, maps:get(protocols, Member, [])) of
        {_, Meta} -> Meta;
        false -> <<>>
    end.

leader(Grp, Members) ->
    case maps:get(leader, Grp) of
        undefined ->
            first_member(Members);
        L ->
            case maps:is_key(L, Members) of
                true -> L;
                false -> first_member(Members)
            end
    end.

first_member(Members) ->
    case lists:sort(maps:keys(Members)) of
        [First | _] -> First;
        [] -> undefined
    end.

%%%_* Sync ---------------------------------------------------------------

do_sync(Group, Generation, MemberId, [], Pid, State) ->
    case maps:find(Group, maps:get(groups, State)) of
        error ->
            {{error, ?UNKNOWN_MEMBER_ID}, State};
        {ok, Grp} ->
            case maps:get(generation, Grp) of
                Generation ->
                    case maps:find(MemberId, maps:get(assignments, Grp)) of
                        {ok, Assignment} ->
                            {{ok, Assignment}, State};
                        error ->
                            Waiters = maps:get(sync_waiters, Grp),
                            Grp1 = Grp#{sync_waiters :=
                                            Waiters#{MemberId => {Pid, self()}}},
                            {{wait, MemberId},
                             State#{groups := (maps:get(groups, State))#{Group => Grp1}}}
                    end;
                _ ->
                    {{error, ?ILLEGAL_GENERATION}, State}
            end
    end;
do_sync(Group, Generation, MemberId, Assignments, _Pid, State) ->
    %% The leader's SyncGroup carries the full assignment map.
    case maps:find(Group, maps:get(groups, State)) of
        error ->
            {{error, ?UNKNOWN_MEMBER_ID}, State};
        {ok, Grp} ->
            case maps:get(generation, Grp) of
                Generation ->
                    Map = maps:from_list(Assignments),
                    AllMembers = maps:keys(maps:get(members, Grp)),
                    Complete = maps:merge(
                                 maps:from_list([{Id, ?EMPTY_ASSIGNMENT}
                                                 || Id <- AllMembers]), Map),
                    lists:foreach(
                      fun({Id, {P, _}}) ->
                              P ! {kafka_sync_result, Group, Generation, Id,
                                   maps:get(Id, Complete, ?EMPTY_ASSIGNMENT)}
                      end, maps:to_list(maps:get(sync_waiters, Grp))),
                    Grp1 = Grp#{assignments := Complete, sync_waiters := #{}},
                    State1 = State#{groups :=
                                        (maps:get(groups, State))#{Group => Grp1}},
                    {{ok, maps:get(MemberId, Complete, ?EMPTY_ASSIGNMENT)}, State1};
                _ ->
                    {{error, ?ILLEGAL_GENERATION}, State}
            end
    end.

%%%_* Heartbeat / membership --------------------------------------------

do_heartbeat(Group, Generation, MemberId, State) ->
    case maps:find(Group, maps:get(groups, State)) of
        error ->
            {{error, ?UNKNOWN_MEMBER_ID}, State};
        {ok, Grp} ->
            Members = maps:get(members, Grp),
            %% `maps:find/2' returns `error' | {ok, Member}, so both halves of
            %% the tuple have to be destructured explicitly.
            case {maps:find(MemberId, Members), maps:get(generation, Grp)} of
                {error, _} ->
                    {{error, ?UNKNOWN_MEMBER_ID}, State};
                {{ok, _}, G} when G =/= Generation ->
                    {{error, ?ILLEGAL_GENERATION}, State};
                {{ok, M}, _} ->
                    Members1 = Members#{MemberId => M#{last_seen => now_ms()}},
                    Grp1 = Grp#{members := Members1},
                    State1 = State#{groups :=
                                        (maps:get(groups, State))#{Group => Grp1}},
                    case maps:get(rebalancing, Grp1, false) orelse
                         map_size(maps:get(assignments, Grp1)) =:= 0 of
                        true -> {{error, ?REBALANCE_IN_PROGRESS}, State1};
                        false -> {{ok, undefined}, State1}
                    end
            end
    end.

%% `Mode' is `permanent' for an explicit LeaveGroup and `transient' for a
%% connection closing. KIP-394: a static member's session is not ended by a
%% dropped connection -- it stays a member (and keeps its assignment) so a
%% reconnect resumes it without a rebalance. Only an explicit leave removes it.
remove_member(Group, MemberId, Mode, State) ->
    case maps:find(Group, maps:get(groups, State)) of
        error ->
            State;
        {ok, Grp} ->
            case Mode =:= transient andalso is_static_member(MemberId, Grp) of
                true -> State;
                false -> do_remove_member(Group, MemberId, Grp, State)
            end
    end.

is_static_member(MemberId, Grp) ->
    case maps:find(MemberId, maps:get(members, Grp)) of
        {ok, M} -> maps:get(instance_id, M, undefined) =/= undefined;
        error -> false
    end.

do_remove_member(Group, MemberId, Grp, State) ->
    Members = maps:remove(MemberId, maps:get(members, Grp)),
    Grp1 = Grp#{members := Members,
                assignments := maps:remove(MemberId,
                                           maps:get(assignments, Grp)),
                leader := case maps:get(leader, Grp) of
                              MemberId -> undefined;
                              L -> L
                          end},
    case map_size(Members) of
        0 ->
            %% Last member gone: keep committed offsets, drop the group.
            State#{groups := maps:remove(Group, maps:get(groups, State))};
        _ ->
            Grp2 = begin_rebalance(Grp1),
            Generation = maps:get(generation, Grp2),
            _ = erlang:send_after(rebalance_timeout(Grp2), self(),
                                  {rebalance_timeout, Group, Generation}),
            put_group(Group, Grp2, State)
    end.

%% Drop members whose session lapsed. A change forces a rebalance so the
%% remaining members re-derive their assignment.
sweep_group(Grp, Now) ->
    Members = maps:get(members, Grp),
    Alive = maps:filter(fun(_Id, M) -> member_alive(M, Now) end, Members),
    case map_size(Alive) =:= map_size(Members) of
        true ->
            Grp;
        false when map_size(Alive) =:= 0 ->
            Grp#{members := #{}, assignments := #{}};
        false ->
            Grp1 = Grp#{members := Alive,
                        assignments := maps:with(maps:keys(Alive),
                                                 maps:get(assignments, Grp))},
            begin_rebalance(Grp1)
    end.

%% A static member never times out: its identity is the instance id, and Kafka
%% leaves it to the application to fence or remove it. This is the documented
%% KIP-394 tradeoff -- a dead static member pins its assignment until a newer
%% join for the same instance fences it, or LeaveGroup removes it.
member_alive(M, Now) ->
    case maps:get(instance_id, M, undefined) of
        undefined ->
            Timeout = maps:get(session_timeout, M, ?DEFAULT_SESSION_MS),
            Now - maps:get(last_seen, M) =< Timeout;
        _Instance ->
            true
    end.

rebalance_timeout(Grp) ->
    maps:get(rebalance_timeout, Grp, ?DEFAULT_REBALANCE_MS).

%%%_* DeleteGroups (K-11) ------------------------------------------------

%% Delete is refused with NON_EMPTY_GROUP (68) while any member is alive: Kafka
%% will not throw away a group someone is still heartbeating into. The offsets
%% are tombstoned *before* the live state is dropped, so a crash between the two
%% leaves the group deleted-but-still-listed (a harmless extra Empty entry)
%% rather than alive-without-its-history.
do_delete_group(GroupKey = {Tenant, Group}, State) ->
    case group_alive(State, GroupKey) of
        true ->
            {{error, ?NON_EMPTY_GROUP}, State};
        false ->
            Store = maps:get(store, State),
            case kafka_offset_store:delete_group(Store, {Tenant, Group}) of
                ok ->
                    {ok, drop_group(GroupKey, State)};
                {error, Reason} ->
                    logger:error("offset delete append failed: ~p", [Reason]),
                    {{error, ?UNKNOWN_SERVER_ERROR}, State}
            end
    end.

group_alive(State, GroupKey) ->
    maps:is_key(GroupKey, maps:get(groups, State)).

%% The coordinator keeps `groups' for live members and `offsets' for committed
%% history; deletion removes both keys for this group.
drop_group(GroupKey, State) ->
    State#{groups => maps:remove(GroupKey, maps:get(groups, State)),
           offsets =>
               maps:filter(fun({{T, G}, _Topic, _Partition}, _V) ->
                                   {T, G} =/= GroupKey
                           end, maps:get(offsets, State))}.

%%%_* Introspection (K-11) ------------------------------------------------

has_committed_offsets(Tenant, Group, State) ->
    lists:any(fun({{{T, G}, _Topic, _Partition}, _}) ->
                      T =:= Tenant andalso G =:= Group
              end, maps:to_list(maps:get(offsets, State))).

%% ListGroups answers id + protocol type only (v2 has no state field), but the
%% summary carries state anyway so DescribeGroups and the tests share one shape.
group_summary(Group, Grp) ->
    #{id => Group,
      protocol_type => maps:get(protocol_type, Grp, <<"consumer">>),
      protocol => maps:get(protocol, Grp, undefined),
      state => group_state(Grp),
      members => []}.

described_group(Group, Grp) ->
    Assignments = maps:get(assignments, Grp, #{}),
    Protocol = maps:get(protocol, Grp, undefined),
    Summary = group_summary(Group, Grp),
    Members = [member_summary(Id, M, Protocol,
                              maps:get(Id, Assignments, undefined))
               || {Id, M} <- lists:sort(maps:to_list(maps:get(members, Grp)))],
    Summary#{members := Members}.

member_summary(MemberId, Member, Protocol, Assignment) ->
    #{id => MemberId,
      instance_id => maps:get(instance_id, Member, undefined),
      client_id => maps:get(client_id, Member, <<>>),
      client_host => maps:get(client_host, Member, <<>>),
      metadata => metadata_for(Protocol, Member),
      assignment => Assignment}.

%% Kafka's group states are a richer machine (PreparingRebalance/Completing
%% Rebalance/Dead); this coordinator's join is synchronous, so only the two
%% terminal states it can honestly report are produced here.
group_state(Grp) ->
    case map_size(maps:get(members, Grp)) of
        0 -> <<"Empty">>;
        _ -> <<"Stable">>
    end.

%%%_* Helpers ------------------------------------------------------------

commit_error(_Group, -1, <<>>, _State) ->
    ok;
commit_error(Group, Generation, MemberId, State) ->
    case maps:find(Group, maps:get(groups, State)) of
        error ->
            {error, ?UNKNOWN_MEMBER_ID};
        {ok, Grp} ->
            case maps:is_key(MemberId, maps:get(members, Grp)) of
                false -> {error, ?UNKNOWN_MEMBER_ID};
                true ->
                    case maps:get(generation, Grp) of
                        Generation -> ok;
                        _ -> {error, ?ILLEGAL_GENERATION}
                    end
            end
    end.

new_group() ->
    #{generation => 0,
      leader => undefined,
      protocol => undefined,
      protocol_type => <<"consumer">>,
      members => #{},
      assignments => #{},
      join_waiters => #{},
      sync_waiters => #{},
      rebalancing => false,
      session_timeout => ?DEFAULT_SESSION_MS,
      rebalance_timeout => ?DEFAULT_REBALANCE_MS}.

new_member_id() ->
    <<"member-", (integer_to_binary(erlang:unique_integer([positive])))/binary,
      "-", (integer_to_binary(rand:uniform(1000000)))/binary>>.

now_ms() ->
    erlang:monotonic_time(millisecond).

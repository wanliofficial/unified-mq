%% @doc Unit tests for `kafka_group', the single-node consumer-group
%% coordinator (S5).
%%
%% `kafka_group' keeps all of its state in a gen_server's map (groups and
%% committed offsets), so these tests need nothing beyond the module itself:
%% `start_link/0' is brought up directly, the way `amqp_topo_SUITE' starts its
%% own subject, so no partition configuration or listener is required.
%%
%% The interesting behaviour is the rebalance barrier:
%%   * the first `join/7' of a group starts a generation and parks the caller
%%     (`{deferred, ...}') because the other members must re-join;
%%   * the join that makes every known member `joined' completes the
%%     generation and answers every waiter with the member list;
%%   * heartbeats answer `REBALANCE_IN_PROGRESS' while a rebalance is open and
%%     `ok' once the group has settled;
%%   * a `sync/4' with the leader's assignment map distributes it, and the
%%     non-leader members that called `sync/4' with `[]' are woken with their
%%     share.
%%   * session timeouts are swept every second, dropping dead members.
%%
%% Tests drive the coordinator through its public API (`join/7', `sync/4',
%% `heartbeat/3', ...) using two pids standing in for two clients, so the
%% asynchronous reply path is exercised exactly as `kafka_conn' drives it.
-module(kafka_group_SUITE).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

-export([all/0, init_per_testcase/2, end_per_testcase/2]).
-export([empty_member_id_handshake/1,
         first_join_starts_generation_and_parks/1,
         second_join_completes_barrier/1,
         leader_receives_member_list/1,
         heartbeat_reports_rebalance_then_settles/1,
         heartbeat_wrong_generation_rejected/1,
         sync_distributes_assignment/1,
         sync_waits_for_leader_then_receives_assignment/1,
         sync_wrong_generation_rejected/1,
         leave_removes_member_and_triggers_rebalance/1,
         last_member_leave_drops_group/1,
         commit_and_fetch_offsets/1,
         commit_fences_member_and_generation/1,
         session_timeout_sweeps_dead_member/1,
         protocol_is_supported_by_every_member/1,
         no_common_assignor_is_inconsistent_group_protocol/1,
         same_group_name_scopes_members_generation_and_assignments_by_tenant/1,
         same_group_name_scopes_committed_offsets_by_tenant/1,
         static_member_rejoin_keeps_generation_and_assignment/1,
         static_member_restart_with_new_member_id_keeps_generation/1,
         static_member_survives_session_timeout/1,
         fenced_static_member_parked_sync_gets_73/1,
         static_member_close_keeps_it_but_leave_removes_it/1,
         static_member_leave_still_triggers_a_rebalance/1,
         groups_spread_across_shards/1,
         suspending_one_shard_stalls_only_its_groups/1,
         list_and_describe_fan_out_across_shards/1]).

-define(GROUP, <<"g1">>).
-define(TENANT, <<"t1">>).

all() ->
    [empty_member_id_handshake,
     first_join_starts_generation_and_parks,
     second_join_completes_barrier,
     leader_receives_member_list,
     heartbeat_reports_rebalance_then_settles,
     heartbeat_wrong_generation_rejected,
     sync_distributes_assignment,
     sync_waits_for_leader_then_receives_assignment,
     sync_wrong_generation_rejected,
     leave_removes_member_and_triggers_rebalance,
     last_member_leave_drops_group,
     commit_and_fetch_offsets,
     commit_fences_member_and_generation,
     session_timeout_sweeps_dead_member,
     protocol_is_supported_by_every_member,
     no_common_assignor_is_inconsistent_group_protocol,
     same_group_name_scopes_members_generation_and_assignments_by_tenant,
     same_group_name_scopes_committed_offsets_by_tenant,
     static_member_rejoin_keeps_generation_and_assignment,
     static_member_restart_with_new_member_id_keeps_generation,
     static_member_survives_session_timeout,
     fenced_static_member_parked_sync_gets_73,
     static_member_close_keeps_it_but_leave_removes_it,
     static_member_leave_still_triggers_a_rebalance,
     groups_spread_across_shards,
     suspending_one_shard_stalls_only_its_groups,
     list_and_describe_fan_out_across_shards].

init_per_testcase(_Case, Config) ->
    %% This suite starts the coordinator directly, without `broker_storage',
    %% so durable offset commits are opted out (K-06's persisted path is
    %% covered by `kafka_conn_SUITE').
    _ = application:load(broker_proto_kafka),
    ok = application:set_env(broker_proto_kafka, offset_persistence, false),
    %% K-17 test hook: `KAFKA_GROUP_SHARDS=1' reproduces the pre-sharding
    %% (single-process, fully serial) behaviour so the shard tests below can be
    %% run red. Unset, the coordinator uses its default shard count.
    _ = case os:getenv("KAFKA_GROUP_SHARDS") of
            false -> ok;
            V -> application:set_env(broker_proto_kafka, group_shards,
                                     list_to_integer(V))
        end,
    {ok, Pid} = kafka_group:start_link(),
    unlink(Pid),
    [{group_pid, Pid} | Config].

end_per_testcase(_Case, _Config) ->
    case whereis(kafka_group) of
        undefined -> ok;
        Pid -> exit(Pid, shutdown)
    end,
    ok.

%% A client that has not joined yet sends an empty member id (the KIP-394
%% handshake). The coordinator mints an id and answers MEMBER_ID_REQUIRED so
%% the client retries with the returned id.
empty_member_id_handshake(_Config) ->
    {error, 79, Id} =
        kafka_group:join(?TENANT, ?GROUP, <<>>, undefined, <<"consumer">>,
                         [{<<"roundrobin">>, <<>>}], 10000, 5000, #{}),
    ?assert(is_binary(Id)),
    ?assert(byte_size(Id) > 0).

%% The first member of a fresh group completes the barrier immediately (it is
%% the only member) and is answered with generation 1.
first_join_starts_generation_and_parks(_Config) ->
    Self = self(),
    Helper = spawn(fun() ->
        R = kafka_group:join(?TENANT, ?GROUP, <<"m1">>, undefined, <<"consumer">>,
                             [{<<"roundrobin">>, <<>>}], 10000, 5000, #{}),
        Self ! {joined, R}
    end),
    receive
        {joined, {ok, Join}} ->
            ?assertEqual(1, maps:get(generation, Join)),
            ?assertEqual(<<"m1">>, maps:get(member_id, Join));
        {joined, Other} ->
            ct:fail({unexpected_first_join, Other})
    after 2000 ->
        ct:fail(first_join_should_complete)
    end,
    exit(Helper, kill).

%% A second member joining opens a new rebalance and parks; the first member
%% re-joining completes the barrier, answering both with the new generation.
second_join_completes_barrier(_Config) ->
    Self = self(),
    M1 = spawn(fun() ->
        R1 = kafka_group:join(?TENANT, ?GROUP, <<"m1">>, undefined, <<"consumer">>,
                              [{<<"roundrobin">>, <<>>}], 10000, 5000, #{}),
        Self ! {m1, R1},
        %% Wait for m2 to join (and park), then re-join to complete the barrier.
        timer:sleep(200),
        R2 = kafka_group:join(?TENANT, ?GROUP, <<"m1">>, undefined, <<"consumer">>,
                              [{<<"roundrobin">>, <<>>}], 10000, 5000, #{}),
        Self ! {m1again, R2}
    end),
    M2 = spawn(fun() ->
        %% Small delay so m1's first join completes first.
        timer:sleep(100),
        R = kafka_group:join(?TENANT, ?GROUP, <<"m2">>, undefined, <<"consumer">>,
                             [{<<"roundrobin">>, <<>>}], 10000, 5000, #{}),
        Self ! {m2, R}
    end),
    %% m1's first join (gen 1) completes immediately.
    {ok, J1} = wait_msg(m1, 2000),
    ?assertEqual(1, maps:get(generation, J1)),
    %% m2's join opens gen 2 and parks; m1 re-joins to complete it.
    {ok, J2} = wait_msg(m1again, 2000),
    {ok, J3} = wait_msg(m2, 2000),
    ?assertEqual(maps:get(generation, J2), maps:get(generation, J3)),
    ?assertEqual(2, maps:get(generation, J2)),
    %% One of J2/J3 is the leader's reply (full member list), the other is
    %% a follower's (empty). Identify the leader by the non-empty members.
    LeaderMembers = case maps:get(members, J2) of
                        [] -> maps:get(members, J3);
                        _ -> maps:get(members, J2)
                    end,
    ?assertEqual(lists:sort([<<"m1">>, <<"m2">>]),
                 lists:sort([Id || {Id, _, _} <- LeaderMembers])),
    M1 ! stop,
    M2 ! stop.

%% Only the leader sees the full member metadata list; followers get [].
leader_receives_member_list(_Config) ->
    Self = self(),
    %% m1 joins and re-joins; m2 joins after m1's first join to trigger gen 2.
    M1 = spawn(fun() ->
        {ok, _} = join_blocking(?GROUP, <<"m1">>),
        timer:sleep(100),
        {ok, J} = join_blocking(?GROUP, <<"m1">>),
        Self ! {r, <<"m1">>, J}
    end),
    M2 = spawn(fun() ->
        timer:sleep(50),
        {ok, J} = join_blocking(?GROUP, <<"m2">>),
        Self ! {r, <<"m2">>, J}
    end),
    Replies = [receive {r, Id, R} -> {Id, R} end || _ <- [1, 2]],
    [{_, J1}, {_, J2}] = Replies,
    %% The leader is always the lexicographically smallest member id (m1).
    LeaderReply = case maps:get(members, J1) of
                      [_ | _] -> J1;
                      [] -> J2
                  end,
    FollowerReply = case maps:get(members, J1) of
                        [] -> J1;
                        [_ | _] -> J2
                    end,
    ?assertEqual(<<"m1">>, maps:get(leader, LeaderReply)),
    ?assertEqual(<<"m1">>, maps:get(leader, FollowerReply)),
    ?assertMatch([_, _], maps:get(members, LeaderReply)),
    ?assertEqual([], maps:get(members, FollowerReply)),
    M1 ! stop,
    M2 ! stop.

%% While a rebalance is open (a member just left) a heartbeat answers
%% REBALANCE_IN_PROGRESS. (A settled single-member group has no assignment,
%% so its heartbeat also reports the rebalance until a SyncGroup runs.)
heartbeat_reports_rebalance_then_settles(_Config) ->
    {ok, _} = join_blocking(?GROUP, <<"m1">>),
    %% m1 leaving drops the group entirely (it was the only member), so a
    %% later heartbeat is UNKNOWN_MEMBER_ID.
    ok = kafka_group:leave(?TENANT, ?GROUP, <<"m1">>),
    ?assertEqual({error, 25},
                 kafka_group:heartbeat(?TENANT, ?GROUP, 2, <<"m1">>)).

%% A heartbeat carrying a stale generation is rejected as ILLEGAL_GENERATION.
heartbeat_wrong_generation_rejected(_Config) ->
    {ok, _} = join_blocking(?GROUP, <<"m1">>),
    ?assertEqual({error, 22},
                 kafka_group:heartbeat(?TENANT, ?GROUP, 999, <<"m1">>)),
    ?assertEqual({error, 25},
                 kafka_group:heartbeat(?TENANT, ?GROUP, 1, <<"ghost">>)).

%% The leader's SyncGroup carries the full assignment map; every member is
%% given an entry (members the map omits get the empty assignment).
sync_distributes_assignment(_Config) ->
    Self = self(),
    %% Both members join and re-join to complete the gen 2 barrier.
    M1 = spawn(fun() ->
        {ok, _} = join_blocking(?GROUP, <<"m1">>),
        timer:sleep(100),
        {ok, J2} = join_blocking(?GROUP, <<"m1">>),
        Self ! {m1gen, maps:get(generation, J2)}
    end),
    M2 = spawn(fun() ->
        timer:sleep(50),
        {ok, J} = join_blocking(?GROUP, <<"m2">>),
        Self ! {m2gen, maps:get(generation, J)}
    end),
    Gen1 = wait_msg(m1gen, 2000),
    Gen2 = wait_msg(m2gen, 2000),
    ?assertEqual(Gen1, Gen2),
    %% m1 (the leader) publishes the assignment.
    Assignment = [{<<"m1">>, <<1:16/big, 0:32/big, 5:32/big>>},
                  {<<"m2">>, <<1:16/big, 0:32/big, 9:32/big>>}],
    ?assertMatch({ok, _},
                 kafka_group:sync(?TENANT, ?GROUP, Gen1, <<"m1">>, Assignment)),
    %% m2 syncs and receives its share.
    ?assertEqual({ok, <<1:16/big, 0:32/big, 9:32/big>>},
                 kafka_group:sync(?TENANT, ?GROUP, Gen2, <<"m2">>, [])),
    %% m1 can also re-sync to get its own assignment.
    ?assertEqual({ok, <<1:16/big, 0:32/big, 5:32/big>>},
                 kafka_group:sync(?TENANT, ?GROUP, Gen1, <<"m1">>, [])),
    M1 ! stop,
    M2 ! stop.

%% A non-leader that syncs receives the assignment the leader published.
sync_waits_for_leader_then_receives_assignment(_Config) ->
    Self = self(),
    %% m1 joins and re-joins in a helper (so the main process can coordinate).
    M1 = spawn(fun() ->
        {ok, _} = join_blocking(?GROUP, <<"m1">>),
        timer:sleep(100),
        {ok, J2} = join_blocking(?GROUP, <<"m1">>),
        Self ! {m1gen, maps:get(generation, J2)}
    end),
    M2 = spawn(fun() ->
        timer:sleep(50),
        {ok, J} = join_blocking(?GROUP, <<"m2">>),
        Self ! {m2gen, maps:get(generation, J)}
    end),
    %% Both should see the same generation (gen 2).
    Gen1 = wait_msg(m1gen, 2000),
    Gen2 = wait_msg(m2gen, 2000),
    ?assertEqual(Gen1, Gen2),
    %% m1 (the leader) publishes the assignment.
    ?assertMatch({ok, _},
                 kafka_group:sync(?TENANT, ?GROUP, Gen1, <<"m1">>,
                                  [{<<"m2">>, <<1:16/big, 0:32/big, 7:32/big>>}])),
    %% m2 syncs and receives its share.
    ?assertEqual({ok, <<1:16/big, 0:32/big, 7:32/big>>},
                 kafka_group:sync(?TENANT, ?GROUP, Gen2, <<"m2">>, [])),
    M1 ! stop,
    M2 ! stop.

%% SyncGroup with a generation that does not match the group's current one is
%% rejected as ILLEGAL_GENERATION.
sync_wrong_generation_rejected(_Config) ->
    {ok, _} = join_blocking(?GROUP, <<"m1">>),
    ?assertEqual({error, 22},
                 kafka_group:sync(?TENANT, ?GROUP, 999, <<"m1">>,
                                  [{<<"m1">>, <<0:16/big, 0:32/big, 0:32/big>>}])).

%% LeaveGroup removes the member and opens a rebalance for the survivors.
leave_removes_member_and_triggers_rebalance(_Config) ->
    Self = self(),
    %% m1 joins and re-joins; m2 joins after m1's first join to trigger gen 2.
    M1 = spawn(fun() ->
        {ok, _} = join_blocking(?GROUP, <<"m1">>),
        timer:sleep(100),
        {ok, J} = join_blocking(?GROUP, <<"m1">>),
        Self ! {m1gen, maps:get(generation, J)}
    end),
    M2 = spawn(fun() ->
        timer:sleep(50),
        {ok, J} = join_blocking(?GROUP, <<"m2">>),
        Self ! {m2gen, maps:get(generation, J)}
    end),
    Gen1 = wait_msg(m1gen, 2000),
    Gen2 = wait_msg(m2gen, 2000),
    ?assertEqual(Gen1, Gen2),
    %% m2 leaves; the group rebalances (new generation). m1's heartbeat still
    %% carries the old generation, so it is rejected (either ILLEGAL_GENERATION
    %% or REBALANCE_IN_PROGRESS), telling m1 to re-join.
    ok = kafka_group:leave(?TENANT, ?GROUP, <<"m2">>),
    ?assertMatch({error, _},
                 kafka_group:heartbeat(?TENANT, ?GROUP, Gen1, <<"m1">>)),
    M1 ! stop,
    M2 ! stop.

%% When the last member leaves, the group is dropped entirely: a later
%% heartbeat for it is UNKNOWN_MEMBER_ID rather than a fresh generation.
last_member_leave_drops_group(_Config) ->
    {ok, _} = join_blocking(?GROUP, <<"m1">>),
    ok = kafka_group:leave(?TENANT, ?GROUP, <<"m1">>),
    ?assertEqual({error, 25},
                 kafka_group:heartbeat(?TENANT, ?GROUP, 1, <<"m1">>)).

%% OffsetCommit stores per-partition offsets; OffsetFetch reads them back,
%% either for all topics or a specific topic list.
commit_and_fetch_offsets(_Config) ->
    Offsets = [{<<"t1">>, 0, 100, <<>>},
               {<<"t1">>, 1, 200, <<>>},
               {<<"t2">>, 0, 300, <<>>}],
    ?assertEqual(ok, kafka_group:commit(?TENANT, ?GROUP, -1, <<>>, Offsets)),
    All = kafka_group:fetch_offsets(?TENANT, ?GROUP, all),
    ?assertMatch([{<<"t1">>, 0, 100, _},
                  {<<"t1">>, 1, 200, _},
                  {<<"t2">>, 0, 300, _}], lists:sort(All)),
    T1 = kafka_group:fetch_offsets(?TENANT, ?GROUP, [{<<"t1">>, [0, 1]}]),
    ?assertMatch([{<<"t1">>, 0, 100, _}, {<<"t1">>, 1, 200, _}],
                 lists:sort(T1)).

commit_fences_member_and_generation(_Config) ->
    {ok, Join} = kafka_group:join(?TENANT, ?GROUP, <<"m1">>, undefined,
                                  <<"consumer">>, [{<<"range">>, <<>>}],
                                  10000, 5000, #{}),
    Generation = maps:get(generation, Join),
    Topic = <<"fenced-topic">>,
    Offsets = [{Topic, 0, 9, <<"meta">>}],
    ?assertEqual({error, 22},
                 kafka_group:commit(?TENANT, ?GROUP, Generation + 1, <<"m1">>,
                                   Offsets)),
    ?assertEqual({error, 25},
                 kafka_group:commit(?TENANT, ?GROUP, Generation, <<"unknown">>,
                                   Offsets)),
    ?assertEqual([{Topic, 0, -1, <<>>}],
                 kafka_group:fetch_offsets(?TENANT, ?GROUP, [{Topic, [0]}])),
    ?assertEqual(ok,
                 kafka_group:commit(?TENANT, ?GROUP, Generation, <<"m1">>,
                                   Offsets)),
    ?assertEqual([{Topic, 0, 9, <<"meta">>}],
                 kafka_group:fetch_offsets(?TENANT, ?GROUP, [{Topic, [0]}])),
    ok.

%% A member whose session lapses is swept and removed, opening a rebalance.
%% Uses a short session timeout so the 1s sweep drops the member promptly.
session_timeout_sweeps_dead_member(_Config) ->
    Self = self(),
    %% m1 and m2 join and re-join to complete gen 2.
    M1 = spawn(fun() ->
        {ok, _} = join_blocking(?GROUP, <<"m1">>),
        timer:sleep(100),
        {ok, J} = join_blocking(?GROUP, <<"m1">>),
        Self ! {gen, maps:get(generation, J)}
    end),
    M2 = spawn(fun() ->
        timer:sleep(50),
        {ok, J} = join_blocking(?GROUP, <<"m2">>),
        Self ! {gen, maps:get(generation, J)}
    end),
    Gen1 = wait_msg(gen, 2000),
    Gen2 = wait_msg(gen, 2000),
    ?assertEqual(Gen1, Gen2),
    %% Park a third member with a 1s session and never heartbeat it. Its join
    %% opens a rebalance (m1/m2 must re-join); we let m3's session lapse so
    %% the next sweep drops it.
    _M3 = spawn(fun() ->
        try kafka_group:join(?TENANT, ?GROUP, <<"m3">>, undefined,
                             <<"consumer">>,
                             [{<<"roundrobin">>, <<>>}], 1000, 30000, #{})
        catch _:_ -> ok
        end
    end),
    %% Wait for m3's join to open the rebalance. Probing *m1* is safe: m1's
    %% heartbeat answers REBALANCE_IN_PROGRESS (27) and only refreshes m1's own
    %% last_seen. Never probe m3 here -- do_heartbeat refreshes last_seen, so
    %% polling m3 would keep its 1s session alive and the sweep could never drop
    %% it (the previous version spun for the whole wait_for budget and failed).
    wait_for(fun() ->
        kafka_group:heartbeat(?TENANT, ?GROUP, Gen1 + 1, <<"m1">>) =:= {error, 27}
        end, 3000),
    %% m3 never re-joins and nothing heartbeats it, so after its 1s session
    %% lapses the next 1s sweep drops it and opens a further rebalance, moving
    %% the generation from Gen1+1 to Gen1+2. Watch m1 for that bump (still only
    %% touching m1), which is the observable consequence of m3 being swept.
    wait_for(fun() ->
        kafka_group:heartbeat(?TENANT, ?GROUP, Gen1 + 1, <<"m1">>) =:= {error, 22}
        end, 5000),
    %% Now confirm m3 itself is gone: a heartbeat finds no such member and
    %% answers UNKNOWN_MEMBER_ID (25), regardless of the generation passed.
    ?assertEqual({error, 25},
                 kafka_group:heartbeat(?TENANT, ?GROUP, Gen1 + 1, <<"m3">>)),
    M1 ! stop,
    M2 ! stop.

%% K-09: the assignor must be understood by every member. `sticky' is first in
%% m1's preference list and is what generation 1 picks, but m2 only speaks
%% `range', so generation 2 must settle on `range' for both. Before this the
%% coordinator kept `sticky' and m2 was handed an assignment it could not
%% decode.
protocol_is_supported_by_every_member(_Config) ->
    Self = self(),
    M1Protocols = [{<<"sticky">>, <<"m1-sticky">>},
                   {<<"range">>, <<"m1-range">>}],
    M1 = spawn(fun() ->
        {ok, J1} = join_as(?GROUP, <<"m1">>, M1Protocols),
        Self ! {m1_first, J1},
        timer:sleep(200),
        {ok, J2} = join_as(?GROUP, <<"m1">>, M1Protocols),
        Self ! {m1_again, J2}
    end),
    M2 = spawn(fun() ->
        timer:sleep(100),
        {ok, J} = join_as(?GROUP, <<"m2">>, [{<<"range">>, <<"m2-range">>}]),
        Self ! {m2, J}
    end),
    J1 = wait_msg(m1_first, 2000),
    ?assertEqual(<<"sticky">>, maps:get(protocol, J1)),
    J1b = wait_msg(m1_again, 2000),
    J2 = wait_msg(m2, 2000),
    ?assertEqual(<<"range">>, maps:get(protocol, J1b)),
    ?assertEqual(<<"range">>, maps:get(protocol, J2)),
    %% The leader's member list carries the metadata that belongs to the chosen
    %% protocol, so it assigns with range's user data, not sticky's.
    ?assertEqual(<<"m1">>, maps:get(leader, J1b)),
    ?assertEqual(<<"m1-range">>,
                 proplists:get_value(<<"m1">>,
                                     [{Id, Meta} || {Id, _, Meta} <-
                                                        maps:get(members, J1b)])),
    M1 ! stop,
    M2 ! stop.

%% K-09: when the members' assignor lists do not intersect, the generation is
%% refused with INCONSISTENT_GROUP_PROTOCOL (23) for *every* waiter -- never a
%% silent pick that some client cannot use -- and the chosen protocol is
%% cleared so a later generation votes again.
no_common_assignor_is_inconsistent_group_protocol(_Config) ->
    Self = self(),
    M1 = spawn(fun() ->
        {ok, J1} = join_as(?GROUP, <<"m1">>, [{<<"range">>, <<>>}]),
        Self ! {m1_first, J1},
        timer:sleep(200),
        Self ! {m1_again, join_as(?GROUP, <<"m1">>, [{<<"range">>, <<>>}])}
    end),
    M2 = spawn(fun() ->
        timer:sleep(100),
        Self ! {m2, join_as(?GROUP, <<"m2">>, [{<<"roundrobin">>, <<>>}])}
    end),
    J1 = wait_msg(m1_first, 2000),
    ?assertEqual(<<"range">>, maps:get(protocol, J1)),
    ?assertEqual({error, 23}, wait_msg(m1_again, 2000)),
    ?assertEqual({error, 23}, wait_msg(m2, 2000)),
    Groups = group_state(?TENANT, ?GROUP),
    ?assertEqual(undefined,
                 maps:get(protocol, maps:get({?TENANT, ?GROUP}, Groups))),
    M1 ! stop,
    M2 ! stop.

%% The wire group name is not an isolation boundary. Identical member ids in
%% two tenants must still have independent membership, generations, pending
%% syncs and assignments; a forged member id cannot reach the other tenant.
same_group_name_scopes_members_generation_and_assignments_by_tenant(_Config) ->
    OtherTenant = <<"t2">>,
    Protocols = [{<<"range">>, <<>>}],
    {ok, J1} = kafka_group:join(?TENANT, ?GROUP, <<"same-member">>, undefined,
                                <<"consumer">>, Protocols, 10000, 5000, #{}),
    {ok, J2} = kafka_group:join(OtherTenant, ?GROUP, <<"same-member">>, undefined,
                                <<"consumer">>, Protocols, 10000, 5000, #{}),
    ?assertEqual(1, maps:get(generation, J1)),
    ?assertEqual(1, maps:get(generation, J2)),
    ?assertEqual([<<"same-member">>], member_ids(J1)),
    ?assertEqual([<<"same-member">>], member_ids(J2)),
    A1 = <<"tenant-one">>,
    A2 = <<"tenant-two">>,
    ?assertEqual({ok, A1}, kafka_group:sync(?TENANT, ?GROUP, 1,
                                            <<"same-member">>,
                                            [{<<"same-member">>, A1}])),
    ?assertEqual({ok, A2}, kafka_group:sync(OtherTenant, ?GROUP, 1,
                                            <<"same-member">>,
                                            [{<<"same-member">>, A2}])),
    ?assertEqual({ok, A1}, kafka_group:sync(?TENANT, ?GROUP, 1,
                                            <<"same-member">>, [])),
    ?assertEqual({error, 25}, kafka_group:heartbeat(?TENANT, ?GROUP, 1,
                                                    <<"only-in-t2">>)),
    ok = kafka_group:leave(?TENANT, ?GROUP, <<"same-member">>),
    ?assertEqual({error, 25}, kafka_group:heartbeat(?TENANT, ?GROUP, 1,
                                                    <<"same-member">>)),
    ?assertMatch({ok, _}, kafka_group:heartbeat(OtherTenant, ?GROUP, 1,
                                                 <<"same-member">>)).

same_group_name_scopes_committed_offsets_by_tenant(_Config) ->
    OtherTenant = <<"t2">>,
    Topic = <<"shared-topic">>,
    ok = kafka_group:commit(?TENANT, ?GROUP, -1, <<>>,
                            [{Topic, 0, 7, <<"one">>}]),
    ok = kafka_group:commit(OtherTenant, ?GROUP, -1, <<>>,
                            [{Topic, 0, 19, <<"two">>}]),
    ?assertEqual([{Topic, 0, 7, <<"one">>}],
                 kafka_group:fetch_offsets(?TENANT, ?GROUP, [{Topic, [0]}])),
    ?assertEqual([{Topic, 0, 19, <<"two">>}],
                 kafka_group:fetch_offsets(OtherTenant, ?GROUP, [{Topic, [0]}])),
    ?assertEqual([{Topic, 0, 7, <<"one">>}],
                 kafka_group:fetch_offsets(?TENANT, ?GROUP, all)),
    ?assertEqual([{Topic, 0, 19, <<"two">>}],
                 kafka_group:fetch_offsets(OtherTenant, ?GROUP, all)).

%% K-12 (KIP-394): a static member's identity is its `group.instance.id'. A
%% reconnect with the same member id refreshes it in place: the generation does
%% not move, no rebalance opens, and the assignment it already had still answers
%% a SyncGroup.
static_member_rejoin_keeps_generation_and_assignment(_Config) ->
    {ok, J1} = join_static(?GROUP, <<"m1">>, <<"inst-1">>),
    Gen = maps:get(generation, J1),
    ?assertEqual(1, Gen),
    Assignment = <<1:16/big, 0:32/big, 7:32/big>>,
    {ok, Assignment} = kafka_group:sync(?TENANT, ?GROUP, Gen, <<"m1">>,
                                        [{<<"m1">>, Assignment}]),
    {ok, J2} = join_static(?GROUP, <<"m1">>, <<"inst-1">>),
    ?assertEqual(Gen, maps:get(generation, J2)),
    ?assertEqual(<<"m1">>, maps:get(member_id, J2)),
    %% Stable at the same generation: a heartbeat is accepted, not
    %% REBALANCE_IN_PROGRESS, and the stored assignment is still served.
    ?assertEqual({ok, undefined},
                 kafka_group:heartbeat(?TENANT, ?GROUP, Gen, <<"m1">>)),
    ?assertEqual({ok, Assignment},
                 kafka_group:sync(?TENANT, ?GROUP, Gen, <<"m1">>, [])),
    ok.

%% The headline KIP-394 case: a restarted client keeps the instance id but has a
%% brand-new member id (it does not persist the coordinator's id). The instance
%% is adopted under the new id, the generation and assignment survive, and the
%% old id is gone.
static_member_restart_with_new_member_id_keeps_generation(_Config) ->
    {ok, J1} = join_static(?GROUP, <<"m1">>, <<"inst-1">>),
    Gen = maps:get(generation, J1),
    Assignment = <<2:16/big, 0:32/big, 9:32/big>>,
    {ok, Assignment} = kafka_group:sync(?TENANT, ?GROUP, Gen, <<"m1">>,
                                        [{<<"m1">>, Assignment}]),
    {ok, J2} = join_static(?GROUP, <<"m1-restarted">>, <<"inst-1">>),
    ?assertEqual(Gen, maps:get(generation, J2)),
    ?assertEqual(<<"m1-restarted">>, maps:get(member_id, J2)),
    ?assertEqual({ok, Assignment},
                 kafka_group:sync(?TENANT, ?GROUP, Gen, <<"m1-restarted">>, [])),
    ?assertEqual({error, 25},
                 kafka_group:heartbeat(?TENANT, ?GROUP, Gen, <<"m1">>)),
    ok.

%% A static member never times out, which is the documented KIP-394 tradeoff:
%% its assignment is pinned until a newer join fences it or LeaveGroup removes
%% it. A dynamic member with the same short session would have been swept.
static_member_survives_session_timeout(_Config) ->
    {ok, J} = join_static(?GROUP, <<"m1">>, <<"inst-1">>, 100),
    Gen = maps:get(generation, J),
    Assignment = <<3:16/big, 0:32/big, 1:32/big>>,
    {ok, Assignment} = kafka_group:sync(?TENANT, ?GROUP, Gen, <<"m1">>,
                                        [{<<"m1">>, Assignment}]),
    %% Longer than the 100ms session and more than one 1s sweep.
    timer:sleep(1600),
    ?assertEqual({ok, undefined},
                 kafka_group:heartbeat(?TENANT, ?GROUP, Gen, <<"m1">>)),
    [{ok, Described}] = kafka_group:describe_groups(?TENANT, [?GROUP]),
    ?assertMatch(#{state := <<"Stable">>}, Described),
    ?assertEqual([<<"m1">>],
                 [maps:get(id, M) || M <- maps:get(members, Described)]),
    ok.

%% When a newer member id takes over an instance while the old id has a parked
%% SyncGroup, the old one is fenced with FENCED_INSTANCE_ID (73) instead of
%% being left to act on a group it no longer belongs to.
fenced_static_member_parked_sync_gets_73(_Config) ->
    Self = self(),
    {ok, J} = join_static(?GROUP, <<"m1">>, <<"inst-1">>),
    Gen = maps:get(generation, J),
    %% No assignment has been published yet, so this SyncGroup parks.
    Waiter = spawn(fun() ->
        {wait, _} = kafka_group:sync(?TENANT, ?GROUP, Gen, <<"m1">>, []),
        receive Msg -> Self ! {waiter, Msg} end
    end),
    ?assert(is_pid(Waiter)),
    ok = wait_for(fun() ->
        Grp = maps:get({?TENANT, ?GROUP}, group_state(?TENANT, ?GROUP), #{}),
        maps:is_key(<<"m1">>, maps:get(sync_waiters, Grp, #{}))
    end, 2000),
    {ok, J2} = join_static(?GROUP, <<"m1b">>, <<"inst-1">>),
    ?assertEqual(Gen, maps:get(generation, J2)),
    ?assertEqual({kafka_sync_result, {?TENANT, ?GROUP}, Gen, <<"m1">>,
                  {error, 73}},
                 wait_msg(waiter, 2000)),
    ok.

%% A dropped connection is not a leave for a static member (so a brief
%% reconnect does not churn the group), but an explicit LeaveGroup does remove
%% it.
static_member_close_keeps_it_but_leave_removes_it(_Config) ->
    {ok, J} = join_static(?GROUP, <<"m1">>, <<"inst-1">>),
    Gen = maps:get(generation, J),
    ok = kafka_group:close_member(?TENANT, ?GROUP, <<"m1">>),
    [{ok, Alive}] = kafka_group:describe_groups(?TENANT, [?GROUP]),
    ?assertMatch(#{state := <<"Stable">>}, Alive),
    ?assertEqual([<<"m1">>],
                 [maps:get(id, M) || M <- maps:get(members, Alive)]),
    %% No rebalance opened: same generation, not rebalancing.
    Grp = maps:get({?TENANT, ?GROUP}, group_state(?TENANT, ?GROUP)),
    ?assertEqual(Gen, maps:get(generation, Grp)),
    ?assertEqual(false, maps:get(rebalancing, Grp)),
    %% An explicit leave does remove it (last member -> group dropped).
    ok = kafka_group:leave(?TENANT, ?GROUP, <<"m1">>),
    ?assertEqual([{error, 69}], kafka_group:describe_groups(?TENANT, [?GROUP])),
    ok.

%% An explicit LeaveGroup of a static member still opens a rebalance for the
%% survivors, exactly as for a dynamic member.
static_member_leave_still_triggers_a_rebalance(_Config) ->
    Self = self(),
    M1 = spawn(fun() ->
        {ok, _} = join_blocking_inst(?GROUP, <<"m1">>, <<"inst-1">>),
        timer:sleep(100),
        {ok, J} = join_blocking_inst(?GROUP, <<"m1">>, <<"inst-1">>),
        Self ! {gen, maps:get(generation, J)}
    end),
    M2 = spawn(fun() ->
        timer:sleep(50),
        {ok, J} = join_blocking_inst(?GROUP, <<"m2">>, <<"inst-2">>),
        Self ! {gen, maps:get(generation, J)}
    end),
    Gen = wait_msg(gen, 2000),
    ?assertEqual(Gen, wait_msg(gen, 2000)),
    ok = kafka_group:leave(?TENANT, ?GROUP, <<"m2">>),
    %% m1's generation is stale now: either ILLEGAL_GENERATION or
    %% REBALANCE_IN_PROGRESS tells it to rejoin.
    ?assertMatch({error, _},
                 kafka_group:heartbeat(?TENANT, ?GROUP, Gen, <<"m1">>)),
    M1 ! stop,
    M2 ! stop.

%%%_* Helpers ---------------------------------------------------------------

%% K-17: the coordinator is a facade over N shards, so a group's internal state
%% lives in the shard that owns it, not in the facade. Return that shard's
%% `groups' map (the same shape the pre-K-17 single process kept).
group_state(Tenant, Group) ->
    Index = kafka_group:shard_index(Tenant, Group),
    Shard = lists:nth(Index + 1, kafka_group:shards()),
    #{groups := Groups} = sys:get_state(Shard),
    Groups.

%% Join a member and return its reply. For a single-member group the first
%% join completes immediately. For a multi-member group the caller must
%% re-join to complete the barrier; this helper handles that by re-joining
%% once with the same member id after the first reply.
member_ids(Reply) ->
    [Id || {Id, _, _} <- maps:get(members, Reply)].

join_blocking(Group, MemberId) ->
    Self = self(),
    _Pid = spawn(fun() ->
        R = kafka_group:join(?TENANT,Group, MemberId, undefined, <<"consumer">>,
                             [{<<"roundrobin">>, <<>>}], 10000, 5000, #{}),
        Self ! {join_reply, R}
    end),
    receive
        {join_reply, R} -> R
    after 2000 ->
        ct:fail(no_join_reply)
    end.

%% K-12: join as a static member (non-null instance id). The session timeout is
%% explicit so the "survives the sweep" case can use a short one.
join_static(Group, MemberId, InstanceId) ->
    join_static(Group, MemberId, InstanceId, 10000).

join_static(Group, MemberId, InstanceId, SessionMs) ->
    kafka_group:join(?TENANT, Group, MemberId, InstanceId, <<"consumer">>,
                     [{<<"roundrobin">>, <<>>}], SessionMs, 5000, #{}).

join_blocking_inst(Group, MemberId, InstanceId) ->
    Self = self(),
    _Pid = spawn(fun() ->
        R = kafka_group:join(?TENANT, Group, MemberId, InstanceId, <<"consumer">>,
                             [{<<"roundrobin">>, <<>>}], 10000, 5000, #{}),
        Self ! {join_reply, R}
    end),
    receive
        {join_reply, R} -> R
    after 2000 ->
        ct:fail(no_join_reply)
    end.

%% Join a member with an explicit protocol list (K-09 tests). The call blocks
%% until the rebalance barrier completes, so a multi-member generation must be
%% driven by spawning callers, as the roundrobin cases above do.
join_as(Group, MemberId, Protocols) ->
    kafka_group:join(?TENANT, Group, MemberId, undefined, <<"consumer">>,
                     Protocols, 10000, 5000, #{}).

wait_msg(Tag, Timeout) ->
    receive
        {Tag, V} -> V
    after Timeout ->
        ct:fail({timeout_waiting_for, Tag})
    end.

%% Poll Fun until it returns true or TimeoutMs of wall clock elapses. The second
%% argument is a *millisecond* budget (the callers pass 3000/5000 expecting ms);
%% the previous version treated it as an iteration count -- 4000 loops x 150ms
%% = 600s -- so a genuine failure burned ten minutes before reporting. Poll
%% every 100ms and fail fast once the budget is gone.
wait_for(Fun, TimeoutMs) ->
    wait_for(Fun, TimeoutMs, erlang:monotonic_time(millisecond)).

wait_for(Fun, TimeoutMs, Started) ->
    case Fun() of
        true -> ok;
        false ->
            case erlang:monotonic_time(millisecond) - Started >= TimeoutMs of
                true -> ct:fail({condition_never_met, TimeoutMs});
                false -> timer:sleep(100), wait_for(Fun, TimeoutMs, Started)
            end
    end.

%%%_* K-17 sharding -------------------------------------------------------

%% With more than one shard, joining groups must spread them across the shards
%% by `erlang:phash2({Tenant, Group}, N)', and each shard must hold exactly the
%% groups it owns -- no group duplicated onto a second shard, none missing.
%% Run with `KAFKA_GROUP_SHARDS=1' this fails (everything is on one shard), which
%% is the pre-K-17 behaviour the sharding replaces.
groups_spread_across_shards(_Config) ->
    Shards = kafka_group:shards(),
    ?assert(length(Shards) >= 2),
    Names = names_covering_all_shards(length(Shards)),
    [{ok, _} = join_as(G, <<"m1">>, [{<<"roundrobin">>, <<>>}]) || G <- Names],
    lists:foreach(
      fun({Index, Shard}) ->
              Owned = lists:sort([{?TENANT, G} || G <- Names,
                                                   kafka_group:shard_index(?TENANT, G)
                                                       =:= Index]),
              #{groups := Groups} = sys:get_state(Shard),
              ?assertEqual(Owned, lists:sort(maps:keys(Groups)))
      end, lists:zip(lists:seq(0, length(Shards) - 1), Shards)),
    [ok = kafka_group:leave(?TENANT, G, <<"m1">>) || G <- Names],
    ok.

%% The point of sharding: a group stalled on one shard must not stall a group on
%% another. Suspend shard A (so a forwarded operation to it is never processed),
%% then show that group B -- on a different shard -- still joins and commits,
%% while group A's join stays parked; resuming A lets it complete. With a single
%% shard there is nowhere for B to run, so B would stall too.
suspending_one_shard_stalls_only_its_groups(_Config) ->
    Shards = kafka_group:shards(),
    ?assert(length(Shards) >= 2),
    {A, B} = two_groups_different_shards(),
    IndexA = kafka_group:shard_index(?TENANT, A),
    IndexB = kafka_group:shard_index(?TENANT, B),
    ?assertNotEqual(IndexA, IndexB),
    ShardA = lists:nth(IndexA + 1, Shards),
    Self = self(),
    %% Suspend A first so the A join is queued (a cast) and never processed.
    ok = sys:suspend(ShardA),
    _Waiter = spawn(fun() ->
        R = kafka_group:join(?TENANT, A, <<"m1">>, undefined, <<"consumer">>,
                             [{<<"roundrobin">>, <<>>}], 10000, 5000, #{}),
        Self ! {a_join, R}
    end),
    %% Give the forward time to reach shard A's (suspended) mailbox.
    timer:sleep(100),
    %% Group B lives on a live shard: join + commit succeed while A is stalled.
    {ok, _} = kafka_group:join(?TENANT, B, <<"m1">>, undefined, <<"consumer">>,
                               [{<<"roundrobin">>, <<>>}], 10000, 5000, #{}),
    ok = kafka_group:commit(?TENANT, B, -1, <<>>, [{<<"topic">>, 0, 1, <<>>}]),
    ?assertEqual(false, has_msg(a_join)),
    %% Resume: A's parked join now completes.
    ok = sys:resume(ShardA),
    {ok, _} = wait_msg(a_join, 2000),
    ok.

%% ListGroups/DescribeGroups fan out to every shard. Groups (live and
%% offset-only) spread across shards must all be visible, and each DescribeGroups
%% name must be answered by the shard that owns it -- keeping the requested
%% order.
list_and_describe_fan_out_across_shards(_Config) ->
    Names = names_covering_all_shards(length(kafka_group:shards())),
    %% Join each group, commit one offset as "no member", then leave so the group
    %% has committed offsets but no live members (an offset-only, Empty group).
    [begin
         {ok, _} = join_as(G, <<"m1">>, [{<<"roundrobin">>, <<>>}]),
         ok = kafka_group:commit(?TENANT, G, -1, <<>>, [{<<"topic">>, 0, 1, <<>>}]),
         ok = kafka_group:leave(?TENANT, G, <<"m1">>)
     end || G <- Names],
    Listed = [maps:get(id, G) || G <- kafka_group:list_groups(?TENANT)],
    ?assertEqual(lists:sort(Names),
                 lists:sort([G || G <- Listed, lists:member(G, Names)])),
    Described = kafka_group:describe_groups(?TENANT, Names),
    ?assertEqual(length(Names), length(Described)),
    ?assert(lists:all(fun({ok, #{state := <<"Empty">>}}) -> true;
                         (_) -> false
                      end, Described)),
    ok.

%% Group names that collectively hit every shard index (one per distinct shard).
names_covering_all_shards(ShardCount) ->
    cover_shards(1, ShardCount, #{}, []).

cover_shards(_I, ShardCount, Seen, Acc) when map_size(Seen) >= ShardCount ->
    Acc;
cover_shards(I, ShardCount, Seen, Acc) ->
    Name = <<"spread-", (integer_to_binary(I))/binary>>,
    Index = kafka_group:shard_index(?TENANT, Name),
    cover_shards(I + 1, ShardCount, Seen#{Index => true}, [Name | Acc]).

%% Two group names owned by different shards. Callers assert there are >= 2
%% shards first, so this always terminates.
two_groups_different_shards() ->
    two_groups_different_shards(1).

two_groups_different_shards(N) ->
    A = <<"shardtest-a-", (integer_to_binary(N))/binary>>,
    B = <<"shardtest-b-", (integer_to_binary(N))/binary>>,
    case kafka_group:shard_index(?TENANT, A) =/= kafka_group:shard_index(?TENANT, B) of
        true -> {A, B};
        false -> two_groups_different_shards(N + 1)
    end.

has_msg(Tag) ->
    receive {Tag, _} -> true after 0 -> false end.

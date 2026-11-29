%% @doc 元数据 Raft 状态机 claim 命令（Plan 2 Task 3）。
%% 单元驱动 broker_cluster_meta_machine:apply/3：epoch 单调 + 持副本守卫（ADR-034 D7）。
-module(broker_cluster_meta_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() -> [claim_moves_owner_when_holding_replica,
          claim_rejects_node_without_replica,
          claim_rejects_stale_epoch,
          claim_rejects_non_integer_epoch,
          set_count_commits_and_mirrors,
          set_count_rejects_stale_epoch,
          set_count_rejects_bad_count,
          old_snapshot_without_count_fields_is_tolerated,
          set_count_twice_advances_epoch,
          %% MQ-15: shared assignment algebra through the ra state machine.
          shared_claim_assigns_without_duplicate_across_calls,
          shared_ack_advances_the_read_point,
          shared_release_returns_all_of_a_consumer,
          shared_consumers_table_tracks_join_leave,
          shared_reclaim_moves_only_the_named_offsets,
          shared_release_node_frees_every_offset_the_node_hosted,
          shared_purge_serializes_with_claim_and_preserves_assignments,
         shared_purge_includes_offsets_released_after_scan,
          shared_purge_excludes_unrelated_scan_offsets_from_count,
          shared_purge_overflow_leaves_state_unchanged,
          shared_delete_drops_only_the_queue_owned_group,
          shared_lifecycle_fences_deleted_and_recreated_queues,
          shared_lifecycle_fences_every_scoped_mutation,
          shared_leave_many_is_atomic_across_queue_generations,
          shared_lifecycle_survives_snapshot_install,
          shared_assignments_survive_snapshot_install].

%% 同 broker_cluster_session_owner_SUITE 的约定：apply/3 会镜像到本地 cache，
%% 起一个 cache 让侧写落地（put/2 在无表时也只是 no-op，起进程只是保持
%% 测试环境与其它套件一致、并在用例间清干净）。
init_per_testcase(_C, Config) ->
    _ = application:load(broker_cluster),
    _ = application:load(broker_subscription),
    ok = application:set_env(broker_subscription, shared_state_max, 4096),
    ok = application:set_env(broker_subscription, shared_per_consumer_max, 0),
    case broker_cluster_cache:start_link() of
        {ok, Cache} ->
            unlink(Cache),
            ok;
        {error, {already_started, _}} ->
            ok
    end,
    %% 起点干净：Fix 2 断言 claim 失败后 cache 未被写（not_found）。
    _ = broker_cluster_cache:clear(),
    Config.
end_per_testcase(_C, _Config) ->
    _ = try broker_cluster_cache:clear() catch _:_ -> ok end,
    _ = try gen_server:stop(broker_cluster_cache) catch _:_ -> ok end,
    ok.

claim_moves_owner_when_holding_replica(_Config) ->
    %% 迁移中（state=migrating）的分区被 claim 抢占：owner 迁到 n2，epoch=2，
    %% state 强制回 active，index 更新；replicas 保留；cache 镜像同步。
    S0 = #{partitions => #{0 => #{owner => n1, epoch => 1,
                                  replicas => [n1, n2], state => migrating,
                                  index => 0}}},
    {S1, {ok, 2}, []} = broker_cluster_meta_machine:apply(
                         #{index => 5}, {claim, 0, n2, 2}, S0),
    M1 = maps:get(0, maps:get(partitions, S1)),
    ?assertMatch(#{owner := n2, epoch := 2, state := active, index := 5,
                   replicas := [n1, n2]}, M1),
    %% cache 镜像同步：authorize_append/2 读 cache，必须随之更新。
    ?assertEqual({ok, n2}, broker_cluster_cache:owner(0)),
    ?assertEqual({ok, 2}, broker_cluster_cache:epoch(0)),
    ok.

claim_rejects_node_without_replica(_Config) ->
    S0 = #{partitions => #{0 => #{owner => n1, epoch => 1,
                                  replicas => [n1], state => active, index => 0}}},
    {S1, {error, {not_a_replica, n2}}, []} = broker_cluster_meta_machine:apply(
                                              #{index => 6}, {claim, 0, n2, 2}, S0),
    ?assertEqual(n1, maps:get(owner, maps:get(0, maps:get(partitions, S1)))),
    ok.

claim_rejects_stale_epoch(_Config) ->
    S0 = #{partitions => #{0 => #{owner => n1, epoch => 5,
                                  replicas => [n1, n2], state => active, index => 0}}},
    {S1, {error, {stale_epoch, 5, 2}}, []} = broker_cluster_meta_machine:apply(
                                                #{index => 7}, {claim, 0, n2, 2}, S0),
    %% 无副作用：状态逐字不变，cache 未被写。
    ?assertEqual(S0, S1),
    ?assertEqual(not_found, broker_cluster_cache:get(0)),
    ok.

%% 非整数 epoch 不得把分区「卡死」（否则合法 claim 永久失败）。
claim_rejects_non_integer_epoch(_Config) ->
    S0 = #{partitions => #{0 => #{owner => n1, epoch => 1,
                                  replicas => [n1, n2], state => active, index => 0}}},
    {S1, {error, {stale_epoch, 1, bogus}}, []} =
        broker_cluster_meta_machine:apply(#{index => 8}, {claim, 0, n2, bogus}, S0),
    ?assertEqual(S0, S1),
    %% 未被 wedge：随后一个合法 claim 仍能成功。
    {_S2, {ok, 2}, []} = broker_cluster_meta_machine:apply(
                          #{index => 9}, {claim, 0, n2, 2}, S1),
    ok.

%% C 与 epoch 写入 state 并镜像进 cache。
set_count_commits_and_mirrors(_Config) ->
    S0 = #{partitions => #{}},
    {S1, {ok, 1}, []} = broker_cluster_meta_machine:apply(
                          #{index => 10}, {set_session_partition_count, 16, 1}, S0),
    ?assertEqual(16, maps:get(session_partition_count, S1)),
    ?assertEqual(1, maps:get(session_partition_epoch, S1)),
    ?assertEqual({ok, 16, 1}, broker_cluster_cache:session_partition_config()),
    ok.

%% epoch 单调：不更大的 epoch 被拒且无副作用（state 与 cache 都不动）。
set_count_rejects_stale_epoch(_Config) ->
    %% 先落一个已知配置到 cache，再用被拒的 set 验证它没被覆盖。
    ok = broker_cluster_cache:put_session_partition_config(8, 5),
    S0 = #{partitions => #{}, session_partition_count => 8,
           session_partition_epoch => 5},
    {S1, {error, {stale_epoch, 5, 3}}, []} = broker_cluster_meta_machine:apply(
                                               #{index => 11},
                                               {set_session_partition_count, 16, 3}, S0),
    ?assertEqual(S0, S1),
    %% 拒绝路径不得镜像：cache 仍是最初的 {ok, 8, 5}，不是被拒的 16/3。
    ?assertEqual({ok, 8, 5}, broker_cluster_cache:session_partition_config()),
    ok.

%% 非正整数被拒。
set_count_rejects_bad_count(_Config) ->
    S0 = #{partitions => #{}, session_partition_count => 8,
           session_partition_epoch => 2},
    {S1, {error, {bad_count, 0}}, []} = broker_cluster_meta_machine:apply(
                                          #{index => 12},
                                          {set_session_partition_count, 0, 3}, S0),
    ?assertEqual(S0, S1),
    {S2, {error, {bad_count, -4}}, []} = broker_cluster_meta_machine:apply(
                                           #{index => 13},
                                           {set_session_partition_count, -4, 3}, S0),
    ?assertEqual(S0, S2),
    ok.

%% 旧快照（无新字段）能容忍：缺字段时 epoch 按 0，命令仍可执行。
old_snapshot_without_count_fields_is_tolerated(_Config) ->
    %% 模拟旧 machine state：只有 partitions，没有 session_partition_* 字段。
    S0 = #{partitions => #{}},
    {S1, {ok, 1}, []} = broker_cluster_meta_machine:apply(
                          #{index => 14}, {set_session_partition_count, 8, 1}, S0),
    ?assertEqual(8, maps:get(session_partition_count, S1)),
    ?assertEqual(1, maps:get(session_partition_epoch, S1)),
    ok.

%% 连续两次成功 set：state 与 cache 都更新到最新值（覆盖既有镜像）。
set_count_twice_advances_epoch(_Config) ->
    S0 = #{partitions => #{}},
    {S1, {ok, 1}, []} = broker_cluster_meta_machine:apply(
                          #{index => 20}, {set_session_partition_count, 16, 1}, S0),
    ?assertEqual({ok, 16, 1}, broker_cluster_cache:session_partition_config()),
    {S2, {ok, 2}, []} = broker_cluster_meta_machine:apply(
                          #{index => 21}, {set_session_partition_count, 32, 2}, S1),
    ?assertEqual(32, maps:get(session_partition_count, S2)),
    ?assertEqual(2, maps:get(session_partition_epoch, S2)),
    ?assertEqual({ok, 32, 2}, broker_cluster_cache:session_partition_config()),
    ok.

%%%_* MQ-15 shared assignment -------------------------------------------------

%% These cases exercise the pure assignment algebra through `apply/3' and assert
%% on the RETURNED state, not the shared cache mirror: the cache is a
%% node-global singleton that a sibling suite's async ra apply can pollute, but
%% the returned state is the authoritative, private result of each command.
%% Only `shared_assignments_survive_snapshot_install' reads the cache, since the
%% cache mirror is precisely what a snapshot restore must rebuild.

%% The `assigned' map for `{Sub, P}' out of a state's `shared_assignments'.
assigned_in(State, Sub, P) ->
    As = maps:get(shared_assignments, State, #{}),
    case maps:find({Sub, P}, As) of
        {ok, Row} -> maps:get(assigned, Row, #{});
        error -> not_found
    end.

%% The ClientIds hosted on `Node' out of a state's `shared_consumers'.
consumers_on(State, Node) ->
    Cs = maps:get(shared_consumers, State, #{}),
    [ClientId || {{_Sub, ClientId}, Host} <- maps:to_list(Cs),
                 consumer_on(Host, Node)].

consumer_on(Node, Node) ->
    true;
consumer_on({Node, _Generation}, Node) ->
    true;
consumer_on(_Host, _Node) ->
    false.

shared_claim_assigns_without_duplicate_across_calls(_Config) ->
    S0 = #{partitions => #{}},
    Sub = {shared, <<"g">>, <<"s/#">>},
    %% Max=2: an empty window fills exactly 2, so the second claim must skip the
    %% two already assigned and take the next two -- never an overlap.
    {S1, {ok, [1, 2]}, []} = broker_cluster_meta_machine:apply(
                                   #{index => 1},
                                   {shared_claim, Sub, 0, <<"c1">>, 2, 100, #{}, 0},
                                   S0),
    ?assertEqual(#{1 => <<"c1">>, 2 => <<"c1">>}, assigned_in(S1, Sub, 0)),
    %% A second claim on the same window continues past the first and never hands
    %% out an offset the first one already owns -- mutual exclusion.
    {S2, {ok, [3, 4]}, []} = broker_cluster_meta_machine:apply(
                                   #{index => 2},
                                   {shared_claim, Sub, 0, <<"c2">>, 2, 100, #{}, 0},
                                   S1),
    %% c2's claim did not disturb c1's offsets, and added its own: the full
    %% assigned set is the union, with no offset owned by two consumers.
    ?assertEqual(#{1 => <<"c1">>, 2 => <<"c1">>, 3 => <<"c2">>, 4 => <<"c2">>},
                 assigned_in(S2, Sub, 0)),
    ok.

shared_ack_advances_the_read_point(_Config) ->
    S0 = #{partitions => #{}},
    Sub = {shared, <<"g">>, <<"s/#">>},
    {S1, {ok, [1, 2]}, []} = broker_cluster_meta_machine:apply(
                                   #{index => 1},
                                   {shared_claim, Sub, 0, <<"c1">>, 2, 100, #{}, 0},
                                   S0),
    %% c1 acks offset 1: the read point advances to 2.
    {S2, {ok, 2}, []} = broker_cluster_meta_machine:apply(
                          #{index => 2}, {shared_ack, Sub, 0, 1, <<"c1">>}, S1),
    %% c1 acked offset 1: the row's read point advances to 2 and offset 1 leaves
    %% the assigned set.
    #{assigned := #{2 := <<"c1">>}, low := 2} = maps:get({Sub, 0},
                                                        maps:get(shared_assignments, S2)),
    %% An ack from a consumer that does not own the offset is refused, no-op: the
    %% state after the failed ack (S3) equals the state after the good ack (S2).
    {S3, {error, unowned}, []} = broker_cluster_meta_machine:apply(
                                   #{index => 3}, {shared_ack, Sub, 0, 2, <<"c2">>}, S2),
    ?assertEqual(maps:get(shared_assignments, S2),
                 maps:get(shared_assignments, S3)),
    ok.

shared_release_returns_all_of_a_consumer(_Config) ->
    S0 = #{partitions => #{}},
    Sub = {shared, <<"g">>, <<"s/#">>},
    {S1, _, []} = broker_cluster_meta_machine:apply(
                    #{index => 1},
                    {shared_claim, Sub, 0, <<"c1">>, 2, 100, #{}, 0}, S0),
    {S2, {ok, 2}, []} = broker_cluster_meta_machine:apply(
                          #{index => 2}, {shared_release, Sub, 0, <<"c1">>}, S1),
    %% Release returns everything c1 held and empties its assigned set.
    ?assertEqual(#{}, assigned_in(S2, Sub, 0)),
    %% RQ-12: once the last member leaves, those offsets are ready and purge must
    %% remove them rather than treating the departed member as a live assignment.
    {S3, {ok, 2}, []} = broker_cluster_meta_machine:apply(
                          #{index => 3}, {shared_purge, Sub, 0, [1, 2], [], 4096}, S2),
    ?assertEqual(3, broker_cursor:next_read(
      maps:get({Sub, 0}, maps:get(shared_assignments, S3)))),
    {S4, {ok, [3]}, []} = broker_cluster_meta_machine:apply(
                          #{index => 4},
                          {shared_claim, Sub, 0, <<"c2">>, 1, 100, #{}, 0}, S3),
    ?assertEqual(#{3 => <<"c2">>}, assigned_in(S4, Sub, 0)),
    ok.

shared_consumers_table_tracks_join_leave(_Config) ->
    S0 = #{partitions => #{}},
    Sub = {shared, <<"g">>, <<"s/#">>},
    {S1, {ok, _Node}, []} = broker_cluster_meta_machine:apply(
                               #{index => 1}, {shared_join, Sub, <<"c1">>, node()}, S0),
    ?assertEqual([<<"c1">>], consumers_on(S1, node())),
    {S2, {ok, removed}, []} = broker_cluster_meta_machine:apply(
                                #{index => 2}, {shared_leave, Sub, <<"c1">>}, S1),
    ?assertEqual([], consumers_on(S2, node())),
    ok.

shared_reclaim_moves_only_the_named_offsets(_Config) ->
    S0 = #{partitions => #{}},
    Sub = {shared, <<"g">>, <<"s/#">>},
    {S1, _, []} = broker_cluster_meta_machine:apply(
                    #{index => 1},
                    {shared_claim, Sub, 0, <<"c1">>, 2, 100, #{}, 0}, S0),
    {S2, {ok, [2]}, []} = broker_cluster_meta_machine:apply(
                           #{index => 2},
                           {shared_reclaim, Sub, 0, <<"c1">>, <<"c2">>, [2]}, S1),
    Assigned = assigned_in(S2, Sub, 0),
    ?assertEqual(<<"c2">>, maps:get(2, Assigned)),
    ?assertEqual(<<"c1">>, maps:get(1, Assigned)),
    ok.

shared_release_node_frees_every_offset_the_node_hosted(_Config) ->
    S0 = #{partitions => #{}},
    SubA = {shared, <<"ga">>, <<"s/#">>},
    SubB = {shared, <<"gb">>, <<"t/#">>},
    %% c1 lives on N1, c2 on N2 -- across two different shared groups.
    {S1, {ok, _}, []} =
        broker_cluster_meta_machine:apply(
          #{index => 1}, {shared_join, SubA, <<"c1">>, 'n1@host'}, S0),
    {S2, {ok, _}, []} =
        broker_cluster_meta_machine:apply(
          #{index => 2}, {shared_join, SubA, <<"c2">>, 'n2@host'}, S1),
    {S3, {ok, _}, []} =
        broker_cluster_meta_machine:apply(
          #{index => 3}, {shared_join, SubB, <<"c1">>, 'n1@host'}, S2),
    %% c1 on N1 claims on both partitions; c2 on N2 claims one on SubA.
    {S4, _, []} = broker_cluster_meta_machine:apply(
                    #{index => 4},
                    {shared_claim, SubA, 0, <<"c1">>, 3, 100, #{}, 0}, S3),
    {S5, {ok, _}, []} = broker_cluster_meta_machine:apply(
                          #{index => 5},
                          {shared_claim, SubA, 0, <<"c2">>, 3, 100, #{}, 0}, S4),
    {S6, {ok, _}, []} = broker_cluster_meta_machine:apply(
                          #{index => 6},
                          {shared_claim, SubB, 0, <<"c1">>, 2, 100, #{}, 0}, S5),
    %% N1 crashes: every offset its consumers (c1 on both groups) held is freed.
    {S7, {ok, Released}, []} =
        broker_cluster_meta_machine:apply(
          #{index => 7}, {shared_release_node, 'n1@host'}, S6),
    %% 3 on SubA (c1) + 2 on SubB (c1) = 5 offsets returned to the pool.
    ?assertEqual(5, Released),
    %% SubA still holds the survivor c2's offsets; only c1's are gone.
    ?assertEqual(#{4 => <<"c2">>, 5 => <<"c2">>, 6 => <<"c2">>},
                 assigned_in(S7, SubA, 0)),
    %% SubB had only c1, now emptied.
    ?assertEqual(#{}, assigned_in(S7, SubB, 0)),
    %% c2 on SubA is untouched: the survivor keeps its offsets (claimed 4,5,6).
    ?assertEqual(#{4 => <<"c2">>, 5 => <<"c2">>, 6 => <<"c2">>},
                 assigned_in(S7, SubA, 0)),
    %% The crashed node's consumer entries are dropped; c2's (on n2) remains.
    ?assertEqual([<<"c2">>], consumers_on(S7, 'n2@host')),
    ?assertEqual([], consumers_on(S7, 'n1@host')),
    ok.

shared_purge_serializes_with_claim_and_preserves_assignments(_Config) ->
    S0 = #{partitions => #{}},
    Sub = {shared, term_to_binary({<<"t">>, <<"q">>}), <<"amqp/q">>},
    {S1, {ok, [1, 2]}, []} = broker_cluster_meta_machine:apply(
      #{index => 1}, {shared_claim, Sub, 0, <<"c1">>, 2, 100, #{}, 0}, S0),
    %% This list was scanned while 2 was ready, but a claim wins before apply.
    {S2, {ok, 1}, []} = broker_cluster_meta_machine:apply(
      #{index => 2}, {shared_purge, Sub, 0, [1, 2, 3], [], 4096}, S1),
    Row = maps:get({Sub, 0}, maps:get(shared_assignments, S2)),
    ?assertEqual(#{1 => <<"c1">>, 2 => <<"c1">>}, maps:get(assigned, Row)),
    ?assertEqual(#{3 => true}, maps:get(acked, Row)),
    %% A later claim sees offset 3 as acked and continues at 4; it cannot revive
    %% the purged record. The original delivery tags (1 and 2) remain ACKable.
    {S3, {ok, [4]}, []} = broker_cluster_meta_machine:apply(
      #{index => 3}, {shared_claim, Sub, 0, <<"c2">>, 1, 100, #{}, 0}, S2),
    ?assertEqual(#{1 => <<"c1">>, 2 => <<"c1">>, 4 => <<"c2">>},
                 maps:get(assigned, maps:get({Sub, 0},
                                             maps:get(shared_assignments, S3)))),
    {S4, {ok, _}, []} = broker_cluster_meta_machine:apply(
      #{index => 4}, {shared_ack, Sub, 0, 1, <<"c1">>}, S3),
    {S5, {ok, _}, []} = broker_cluster_meta_machine:apply(
      #{index => 5}, {shared_ack, Sub, 0, 2, <<"c1">>}, S4),
    ?assertEqual(4, broker_cursor:next_read(
      maps:get({Sub, 0}, maps:get(shared_assignments, S5)))),
    ok.

shared_purge_includes_offsets_released_after_scan(_Config) ->
    S0 = #{partitions => #{}},
    Sub = {shared, term_to_binary({<<"t">>, <<"q">>}), <<"amqp/q">>},
    {S1, {ok, [1, 2]}, []} = broker_cluster_meta_machine:apply(
      #{index => 1}, {shared_claim, Sub, 0, <<"c1">>, 2, 100, #{}, 0}, S0),
    %% The preliminary worker scan saw only 3 as ready; c1 releases 1 and 2
    %% before the purge command reaches the serial apply point.
    {S2, {ok, 2}, []} = broker_cluster_meta_machine:apply(
      #{index => 2}, {shared_release, Sub, 0, <<"c1">>}, S1),
    {S3, {ok, 3}, []} = broker_cluster_meta_machine:apply(
      #{index => 3}, {shared_purge, Sub, 0, [3, 1, 2], [], 4096}, S2),
    ?assertEqual(4, broker_cursor:next_read(
      maps:get({Sub, 0}, maps:get(shared_assignments, S3)))),
    ok.

shared_purge_excludes_unrelated_scan_offsets_from_count(_Config) ->
    S0 = #{partitions => #{}},
    SubA = {shared, <<"a">>, <<"amqp/a">>},
    SubB = {shared, <<"b">>, <<"amqp/b">>},
    {S1, {ok, [1, 2]}, []} = broker_cluster_meta_machine:apply(
      #{index => 1}, {shared_claim, SubB, 0, <<"cb">>, 2, 100, #{}, 0}, S0),
    %% Queue A skips offset 2 (Queue B's record) while purging only offset 1.
    {S2, {ok, 1}, []} = broker_cluster_meta_machine:apply(
      #{index => 2}, {shared_purge, SubA, 0, [1], [2], 4096}, S1),
    RowA = maps:get({SubA, 0}, maps:get(shared_assignments, S2)),
    ?assertEqual(#{}, maps:get(acked, RowA)),
    RowB = maps:get({SubB, 0}, maps:get(shared_assignments, S2)),
    ?assertEqual(#{1 => <<"cb">>, 2 => <<"cb">>}, maps:get(assigned, RowB)),
    #{} = maps:get(acked, RowB),
    ok.

shared_purge_overflow_leaves_state_unchanged(_Config) ->
    S0 = #{partitions => #{}},
    Sub = {shared, <<"budget">>, <<"amqp/budget">>},
    {S1, {ok, [1, 2]}, []} = broker_cluster_meta_machine:apply(
      #{index => 1}, {shared_claim, Sub, 0, <<"held">>, 2, 100, #{}, 0}, S0),
    {S2, {error, overflow}, []} = broker_cluster_meta_machine:apply(
      #{index => 2}, {shared_purge, Sub, 0, [2, 3, 4], [], 2}, S1),
    ?assertEqual(maps:get(shared_assignments, S1),
                 maps:get(shared_assignments, S2)),
    {S3, {ok, 2}, []} = broker_cluster_meta_machine:apply(
      #{index => 3}, {shared_purge, Sub, 0, [2, 3, 4], [], 5}, S2),
    ?assertEqual(#{1 => <<"held">>, 2 => <<"held">>},
                 assigned_in(S3, Sub, 0)),
    ok.

shared_delete_drops_only_the_queue_owned_group(_Config) ->
    S0 = #{partitions => #{}},
    SubA = {shared, <<"a">>, <<"amqp/a">>},
    SubB = {shared, <<"b">>, <<"amqp/b">>},
    {S1, {ok, _}, []} = broker_cluster_meta_machine:apply(
      #{index => 1}, {shared_join, SubA, <<"ca">>, node()}, S0),
    {S2, {ok, _}, []} = broker_cluster_meta_machine:apply(
      #{index => 2}, {shared_join, SubB, <<"cb">>, node()}, S1),
    {S3, {ok, [1]}, []} = broker_cluster_meta_machine:apply(
      #{index => 3}, {shared_claim, SubA, 0, <<"ca">>, 1, 100, #{}, 0}, S2),
    {S4, {ok, [1]}, []} = broker_cluster_meta_machine:apply(
      #{index => 4}, {shared_claim, SubB, 0, <<"cb">>, 1, 100, #{}, 0}, S3),
    {S5, {ok, deleted}, []} = broker_cluster_meta_machine:apply(
      #{index => 5}, {shared_delete, SubA}, S4),
    ?assertEqual(not_found, assigned_in(S5, SubA, 0)),
    %% SubB's rows/consumer registration are intact.
    ?assertEqual(#{1 => <<"cb">>}, assigned_in(S5, SubB, 0)),
    ?assertEqual([<<"cb">>], consumers_on(S5, node())),
    ok.

shared_lifecycle_fences_deleted_and_recreated_queues(_Config) ->
    S0 = #{partitions => #{}},
    Sub = {shared, term_to_binary({<<"t">>, <<"q">>}), <<"amqp/q">>},
    {S1, {ok, G1}, []} = broker_cluster_meta_machine:apply(
      #{index => 1}, {shared_restore, Sub, new, #{}}, S0),
    {S2, {ok, _}, []} = broker_cluster_meta_machine:apply(
      #{index => 2}, {shared_join, Sub, <<"old">>, node(), G1}, S1),
    {S3, {ok, [1, 2]}, []} = broker_cluster_meta_machine:apply(
      #{index => 3},
      {shared_claim, Sub, 0, <<"old">>, 2, 100, #{}, 0, G1}, S2),
    {S4, {ok, deleted}, []} = broker_cluster_meta_machine:apply(
      #{index => 4}, {shared_delete, Sub, G1}, S3),
    {S5, {error, {stale_generation, deleted, _, G1}}, []} =
      broker_cluster_meta_machine:apply(
        #{index => 5}, {shared_purge, Sub, 0, [1, 2], [], 4096, G1}, S4),
    {S6, {error, {stale_generation, deleted, _, G1}}, []} =
      broker_cluster_meta_machine:apply(
        #{index => 6},
        {shared_claim, Sub, 0, <<"old">>, 2, 100, #{}, 0, G1}, S5),
    ?assertEqual(S4, S6),
    {S7, {error, {stale_generation, deleted, _, G1}}, []} =
      broker_cluster_meta_machine:apply(
        #{index => 7}, {shared_restore, Sub, G1, #{}}, S6),
    {S8, {ok, G2}, []} = broker_cluster_meta_machine:apply(
      #{index => 8}, {shared_restore, Sub, new, #{}}, S7),
    ?assert(G2 > G1),
    {S9, {error, {stale_generation, live, G2, G1}}, []} =
      broker_cluster_meta_machine:apply(
        #{index => 9},
        {shared_claim, Sub, 0, <<"old">>, 2, 100, #{}, 0, G1}, S8),
    ?assertEqual(S8, S9),
    {S10, {ok, _}, []} = broker_cluster_meta_machine:apply(
      #{index => 10}, {shared_join, Sub, <<"new">>, node(), G2}, S9),
    {S11, {ok, [1]}, []} = broker_cluster_meta_machine:apply(
      #{index => 11},
      {shared_claim, Sub, 0, <<"new">>, 1, 100, #{}, 0, G2}, S10),
    ?assertEqual(#{1 => <<"new">>}, assigned_in(S11, Sub, 0)),
    ok.

shared_lifecycle_fences_every_scoped_mutation(_Config) ->
    S0 = #{partitions => #{}},
    Sub = {shared, term_to_binary({<<"t">>, <<"q">>}), <<"amqp/q">>},
    {S1, {ok, G}, []} = broker_cluster_meta_machine:apply(
      #{index => 1}, {shared_restore, Sub, new, #{}}, S0),
    {S2, {ok, Node}, []} = broker_cluster_meta_machine:apply(
      #{index => 2}, {shared_join, Sub, <<"c">>, node(), G}, S1),
    {S3, {ok, [1]}, []} = broker_cluster_meta_machine:apply(
      #{index => 3},
      {shared_claim, Sub, 0, <<"c">>, 1, 100, #{}, 0, G}, S2),
    {S4, {ok, deleted}, []} = broker_cluster_meta_machine:apply(
      #{index => 4}, {shared_delete, Sub, G}, S3),
    Commands = [
      {shared_ack, Sub, 0, 1, <<"c">>, G},
      {shared_release, Sub, 0, <<"c">>, G},
      {shared_reclaim, Sub, 0, <<"c">>, <<"d">>, [1], G},
      {shared_join, Sub, <<"c">>, Node, G},
      {shared_leave, Sub, <<"c">>, G},
      {shared_delete, Sub, G}
    ],
    lists:foreach(
      fun({Command, Index}) ->
              {S5, {error, {stale_generation, deleted, _, G}}, []} =
                broker_cluster_meta_machine:apply(#{index => Index},
                                                  Command, S4),
              ?assertEqual(S4, S5)
      end, lists:zip(Commands, lists:seq(5, 10))),
    ok.

shared_leave_many_is_atomic_across_queue_generations(_Config) ->
    S0 = #{partitions => #{}},
    A = {shared, <<"a">>, <<"amqp/a">>},
    B = {shared, <<"b">>, <<"amqp/b">>},
    {S1, {ok, GA}, []} = broker_cluster_meta_machine:apply(
      #{index => 1}, {shared_restore, A, new, #{}}, S0),
    {S2, {ok, GB}, []} = broker_cluster_meta_machine:apply(
      #{index => 2}, {shared_restore, B, new, #{}}, S1),
    {S3, {ok, _}, []} = broker_cluster_meta_machine:apply(
      #{index => 3}, {shared_join, A, <<"c">>, node(), GA}, S2),
    {S4, {ok, _}, []} = broker_cluster_meta_machine:apply(
      #{index => 4}, {shared_join, B, <<"c">>, node(), GB}, S3),
    {S5, {ok, [1]}, []} = broker_cluster_meta_machine:apply(
      #{index => 5}, {shared_claim, A, 0, <<"c">>, 1, 10, #{}, 0, GA}, S4),
    {S6, {ok, [1]}, []} = broker_cluster_meta_machine:apply(
      #{index => 6}, {shared_claim, B, 0, <<"c">>, 1, 10, #{}, 0, GB}, S5),
    {S7, {error, {stale_generation, live, GB, _}}, []} =
      broker_cluster_meta_machine:apply(
        #{index => 7}, {shared_leave_many, [{A, GA}, {B, GB + 1}], <<"c">>}, S6),
    ?assertEqual(S6, S7),
    {S8, {ok, removed}, []} = broker_cluster_meta_machine:apply(
      #{index => 8}, {shared_leave_many, [{A, GA}, {B, GB}], <<"c">>}, S7),
    ?assertEqual(#{}, assigned_in(S8, A, 0)),
    ?assertEqual(#{}, assigned_in(S8, B, 0)),
    ?assertEqual([], consumers_on(S8, node())),
    ok.

shared_lifecycle_survives_snapshot_install(_Config) ->
    S0 = #{partitions => #{}},
    Sub = {shared, term_to_binary({<<"t">>, <<"q">>}), <<"amqp/q">>},
    {S1, {ok, G1}, []} = broker_cluster_meta_machine:apply(
      #{index => 1}, {shared_restore, Sub, new, #{}}, S0),
    {S2, {ok, deleted}, []} = broker_cluster_meta_machine:apply(
      #{index => 2}, {shared_delete, Sub, G1}, S1),
    ok = broker_cluster_meta_machine:snapshot_installed(
           #{}, {ok, ignored}, S2, undefined, undefined),
    {S3, {error, {stale_generation, deleted, _, G1}}, []} =
      broker_cluster_meta_machine:apply(
        #{index => 3}, {shared_restore, Sub, G1, #{}}, S2),
    {S4, {ok, G2}, []} = broker_cluster_meta_machine:apply(
      #{index => 4}, {shared_restore, Sub, new, #{}}, S3),
    ?assert(G2 > G1),
    {S5, {ok, G2}, []} = broker_cluster_meta_machine:apply(
      #{index => 5}, {shared_restore, Sub, G2, #{}}, S4),
    ?assertEqual(S4, S5),
    ok.

shared_assignments_survive_snapshot_install(_Config) ->
    S0 = #{partitions => #{}},
    Sub = {shared, <<"g">>, <<"s/#">>},
    {S1, _, []} = broker_cluster_meta_machine:apply(
                    #{index => 1}, {shared_join, Sub, <<"c1">>, node()}, S0),
    {S2, _, []} = broker_cluster_meta_machine:apply(
                    #{index => 2},
                    {shared_claim, Sub, 0, <<"c1">>, 2, 100, #{}, 0}, S1),
    %% `snapshot_installed/5' rebuilds the cache from the live state (3rd arg):
    %% the shared mirror must come back too, or a restarted node serves an empty
    %% assignment cache until the next claim.
    ok = broker_cluster_meta_machine:snapshot_installed(
           #{}, {ok, ignored}, S2, undefined, undefined),
    {ok, Row} = broker_cluster_cache:shared_assignment(Sub, 0),
    ?assertEqual(#{1 => <<"c1">>, 2 => <<"c1">>}, maps:get(assigned, Row)),
    ok.

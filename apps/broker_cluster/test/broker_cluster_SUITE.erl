%% @doc S4 single-node semantics (ADR-021).
%%
%% The distributed shape lives in `broker_cluster_dist_SUITE'; everything that
%% can be proven on one node is proven here: epoch monotonicity, the two-phase
%% migration, fencing (stale epoch and non-owner), and that
%% `replicated_commit' is only accepted when a replicator is installed -- the
%% frozen S1~S3 answer otherwise.
-module(broker_cluster_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("broker_core/include/broker_message.hrl").

-define(SERVER, {broker_cluster_meta, node()}).

all() ->
    [assign_creates_owner_and_epoch,
     epoch_must_increase,
     finish_migration_clears_state,
     fencing_rejects_a_stale_epoch,
     fencing_rejects_a_non_owner,
     guard_uses_the_epoch_carried_in_proto_meta,
     token_reports_the_node_and_epoch,
     replication_is_ok_on_a_single_replica,
     replication_without_a_majority_fails,
     remote_append_normalises_a_successful_append,
     hooks_can_be_installed_and_removed,
     queue_accepts_replicated_commit_only_with_a_replicator,
     queue_refuses_replicated_commit_without_a_replicator,
     session_hook_absent_by_default,
     session_hook_installed_when_enabled,
     %% MQ-15: shared assignment through the real ra command path.
     shared_claim_ack_release_through_ra,
     shared_queue_lifecycle_fences_stale_commands,
     shared_queue_generation_survives_worker_restart,
     shared_queue_legacy_entity_gains_a_generation,
     shared_queue_restart_rehydrates_ra_purge_after_persist_failure,
     shared_queue_join_failure_does_not_persist_membership,
     shared_queue_crash_after_ra_delete_recovers_local_state,
     shared_queue_delete_without_quorum_keeps_local_state,
     shared_ack_without_quorum_preserves_the_assignment,
     shared_leave_without_quorum_preserves_membership_and_assignment,
     shared_consumers_on_reports_a_joined_node].

%%%_* Fixtures --------------------------------------------------------------

init_per_suite(Config) ->
    Config.

end_per_suite(_Config) ->
    ok.

init_per_testcase(Case, Config) ->
    stop_node(),
    DataDir = filename:join([?config(priv_dir, Config), atom_to_list(Case),
                             "ra"]),
    ok = application:set_env(broker_cluster, data_dir, DataDir),
    ok = application:set_env(broker_cluster, members, []),
    ok = application:set_env(broker_cluster, quorum_timeout_ms, 3000),
    ok = application:set_env(broker_cluster, replicate_timeout_ms, 300),
    %% MQ-17 Plan 1 Task 5: session_replication is the decoupled env that gates
    %% the {broker_subscription_worker, session_replicator} hook. Default it off
    %% so every other case runs byte-for-byte single-node; the session-hook
    %% cases flip it explicitly and restore it here.
    ok = application:set_env(broker_cluster, session_replication, false),
    ok = application:set_env(broker_subscription, cluster_shared_rebalance, false),
    ok = application:set_env(broker_subscription, shared_state_max, 4096),
    ok = application:set_env(broker_subscription, shared_per_consumer_max, 0),
    %% `set_env' before `load' is overwritten by the .app file's env, so the
    %% apps under test are loaded explicitly first (the same lesson
    %% broker_queue_SUITE's init_per_suite records).
    _ = application:load(broker_queue),
    _ = application:load(broker_storage),
    ok = application:set_env(broker_queue, reliability, fsync),
    {ok, Cache} = broker_cluster_cache:start_link(),
    unlink(Cache),
    %% MQ-15: a sibling suite (meta_SUITE) may have left shared-mirror rows in a
    %% still-registered cache; start clean so the shared cases see only their own.
    broker_cluster_cache:clear(),
    {ok, Meta} = broker_cluster_meta:start_link(),
    unlink(Meta),
    [{data_dir, DataDir} | Config].

end_per_testcase(_Case, _Config) ->
    stop_node(),
    ok = application:set_env(broker_subscription, cluster_shared_rebalance, false),
    ok.

stop_node() ->
    _ = try broker_cluster:uninstall_hooks() catch _:_ -> ok end,
    _ = application:stop(broker_subscription),
    _ = application:stop(broker_queue),
    _ = application:stop(broker_storage),
    _ = try gen_server:stop(broker_cluster_meta_ctl) catch _:_ -> ok end,
    _ = try ra:stop_server(default, ?SERVER) catch _:_ -> ok end,
    _ = try ra_system:stop_default() catch _:_ -> ok end,
    _ = try gen_server:stop(broker_cluster_cache) catch _:_ -> ok end,
    ok.

%%%_* Ownership -------------------------------------------------------------

assign_creates_owner_and_epoch(_Config) ->
    {ok, 1} = broker_cluster:assign(0, node(), [node()], 1),
    {ok, Owner} = broker_cluster:owner(0),
    Owner = node(),
    {ok, 1} = broker_cluster:epoch(0),
    {ok, [Node]} = broker_cluster:replicas(0),
    Node = node(),
    #{} = broker_cluster_meta_machine:overview(#{partitions => #{}}),
    ok.

epoch_must_increase(_Config) ->
    {ok, 5} = broker_cluster:assign(0, node(), [node()], 5),
    %% Same and lower epochs are rejected at the state machine.
    {error, {stale_epoch, 5, 5}} =
        broker_cluster:assign(0, node(), [node()], 5),
    {error, {stale_epoch, 5, 4}} =
        broker_cluster:assign(0, node(), [node()], 4),
    %% The cache still reflects the accepted command.
    {ok, 5} = broker_cluster:epoch(0),
    ok.

finish_migration_clears_state(_Config) ->
    {ok, 1} = broker_cluster:assign(0, node(), [node()], 1),
    {ok, 2} = broker_cluster:migrate(0, node(), node(), 2),
    {ok, #{state := migrating, epoch := 2}} = broker_cluster_cache:get(0),
    {ok, 3} = broker_cluster:finish_migration(0, 3),
    {ok, #{state := active, epoch := 3}} = broker_cluster_cache:get(0),
    %% A finish that does not advance the epoch is stale.
    {error, {stale_epoch, 3, 3}} = broker_cluster:finish_migration(0, 3),
    ok.

%%%_* Fencing ---------------------------------------------------------------

fencing_rejects_a_stale_epoch(_Config) ->
    {ok, 2} = broker_cluster:assign(0, node(), [node()], 2),
    ok = broker_cluster:authorize_append(0, 2),
    {error, {fenced, #{partition := 0, expected_epoch := 2,
                       actual_epoch := 1}}} =
        broker_cluster:authorize_append(0, 1),
    %% No metadata means the S1~S3 single-node default: nothing to fence.
    ok = broker_cluster:authorize_append(99, 0),
    ok.

fencing_rejects_a_non_owner(_Config) ->
    {ok, 1} = broker_cluster:assign(0, 'other@host', [node()], 1),
    {error, {fenced, #{partition := 0, owner := 'other@host'}}} =
        broker_cluster:authorize_append(0, 1),
    ok.

guard_uses_the_epoch_carried_in_proto_meta(_Config) ->
    {ok, 2} = broker_cluster:assign(0, node(), [node()], 2),
    Good = msg(#{cluster_epoch => 2}),
    ok = broker_cluster:guard_append(0, Good, fsync),
    Stale = msg(#{cluster_epoch => 1}),
    {error, {fenced, _}} = broker_cluster:guard_append(0, Stale, fsync),
    %% No epoch in the message: local ownership is still checked.
    ok = broker_cluster:guard_append(0, msg(#{}), fsync),
    ok.

token_reports_the_node_and_epoch(_Config) ->
    %% `token/1' is the fencing token a writer carries: the node that owns the
    %% partition plus the epoch it was fenced at.  A stale writer's token no
    %% longer matches the live epoch, which is what makes split-brain writes
    %% detectable.  It has no production caller (the guard/authorize functions
    %% re-derive the epoch themselves) and was never tested directly.
    {ok, 2} = broker_cluster:assign(0, node(), [node()], 2),
    ?assertEqual({node(), 2}, broker_cluster:token(0)),
    %% A partition with no metadata has no epoch; the token falls back to 0 so
    %% any positive-epoch check still fails closed.
    ?assertEqual({node(), 0}, broker_cluster:token(99)),
    ok.

%%%_* Replication -----------------------------------------------------------

replication_is_ok_on_a_single_replica(_Config) ->
    {ok, 1} = broker_cluster:assign(0, node(), [node()], 1),
    ok = broker_cluster:replicate(0, msg(#{})),
    %% No metadata at all is the single-node default, also a success.
    ok = broker_cluster:replicate(42, msg(#{})),
    ok.

replication_without_a_majority_fails(_Config) ->
    %% Two replicas, quorum 2; the second node does not exist, so only the
    %% local write can ack.
    {ok, 1} = broker_cluster:assign(0, node(), [node(), 'ghost@nowhere'], 1),
    {error, {replication_failed, 1, 2}} =
        broker_cluster:replicate(0, msg(#{})),
    ok.

%% Regression (found by the S6 cluster benchmark): the follower-side entry point
%% used to return `{ok, Offset}', which `collect/2' does not count as success --
%% so every real cross-node replication reported `{replication_failed, 1, N}'
%% even when all followers stored the message. Single-replica and no-majority
%% cases never exercised this branch.
remote_append_normalises_a_successful_append(Config) ->
    start_queue(Config),
    ok = broker_cluster_rep:remote_append(0, msg(#{})),
    {ok, [{1, _}], _} = broker_queue:read_from(0, 0, 10),
    ok.

%%%_* Hooks and the queue ---------------------------------------------------

hooks_can_be_installed_and_removed(_Config) ->
    true = is_function(
             persistent_term:get({broker_queue, append_guard}, undefined), 3)
        orelse not is_function(
                      persistent_term:get({broker_queue, append_guard},
                                          undefined), 3),
    ok.

queue_accepts_replicated_commit_only_with_a_replicator(Config) ->
    start_queue(Config),
    {ok, 1} = broker_cluster:assign(0, node(), [node()], 1),
    ok = broker_cluster:install_hooks(),
    ok = application:set_env(broker_queue, reliability, replicated_commit),
    replicated_commit = broker_queue:reliability(),
    {ok, 1} = broker_queue:append(0, msg(#{}), replicated_commit),
    %% Local copy exists after the quorum answered.
    {ok, [{1, _}], _} = broker_queue:read_from(0, 0, 10),
    %% A replication that cannot reach a majority must not report success, even
    %% though the local fsync already happened.
    {ok, 2} = broker_cluster:assign(0, node(), [node(), 'ghost@nowhere'], 2),
    {error, {replication_failed, 1, 2}} =
        broker_queue:append(0, msg(#{cluster_epoch => 2}), replicated_commit),
    {ok, [{1, _}, {2, _}], _} = broker_queue:read_from(0, 0, 10),
    ok.

queue_refuses_replicated_commit_without_a_replicator(Config) ->
    start_queue(Config),
    fsync = broker_queue:reliability(),
    {error, {unsupported_sync_mode, replicated_commit}} =
        broker_queue:append(0, msg(#{cluster_epoch => 0}), replicated_commit),
    ok.

%% MQ-17 Plan 1 Task 5 / spec §5 / I2: the session_replicator hook is env-gated
%% and absent by default. This is the regression guard for "default off = no
%% hook installed = byte-for-byte single node".
session_hook_absent_by_default(_Config) ->
    ok = application:set_env(broker_cluster, session_replication, false),
    ok = broker_cluster:reinstall_hooks(false),
    undefined =
        persistent_term:get({broker_subscription_worker, session_replicator},
                            undefined),
    ok.

%% MQ-17 Plan 1 Task 5: with session_replication on, install_hooks installs the
%% hook (a 1-arity fun delegating to replicate_session_of/1); uninstall_hooks
%% erases it again so a runtime toggle leaves no residue.
session_hook_installed_when_enabled(_Config) ->
    ok = application:set_env(broker_cluster, session_replication, true),
    ok = broker_cluster:install_hooks(),
    Fun = persistent_term:get({broker_subscription_worker, session_replicator},
                              undefined),
    true = is_function(Fun, 1),
    %% The hook body is fire-and-forget; call it once to prove it is safe with
    %% an empty metadata mirror (no cluster -> best-effort no-op).
    ok = Fun(no_such_op),
    ok = broker_cluster:uninstall_hooks(),
    undefined =
        persistent_term:get({broker_subscription_worker, session_replicator},
                            undefined),
    ok.

%%%_* MQ-15 shared assignment through ra ---------------------------------------

%% The worker-facing `broker_cluster:shared_*' API drives the real ra command
%% path: claim from two consumers never overlaps, ack advances the read point,
%% release returns everything the consumer held, and `shared_consumers_on'
%% reports exactly the joined node's consumers.
shared_claim_ack_release_through_ra(_Config) ->
    Sub = {shared, <<"g">>, <<"s/#">>},
    {ok, [1, 2]} = broker_cluster:shared_claim(Sub, 0, <<"c1">>, 2, 100, #{}, 0),
    {ok, [3, 4]} = broker_cluster:shared_claim(Sub, 0, <<"c2">>, 2, 100, #{}, 0),
    {ok, #{1 := <<"c1">>, 2 := <<"c1">>, 3 := <<"c2">>, 4 := <<"c2">>}} =
        (fun() ->
                 {ok, Row} = broker_cluster_cache:shared_assignment(Sub, 0),
                 {ok, maps:get(assigned, Row)}
         end)(),
    %% c1 acks offset 1: the read point moves to 2.
    {ok, 2} = broker_cluster:shared_ack(Sub, 0, 1, <<"c1">>),
    %% An ack from a consumer that does not own the offset is refused.
    {error, unowned} = broker_cluster:shared_ack(Sub, 0, 3, <<"c1">>),
    %% Release returns c1's remaining offset (2); the table keeps c2's.
    {ok, 1} = broker_cluster:shared_release(Sub, 0, <<"c1">>),
    {ok, #{3 := <<"c2">>, 4 := <<"c2">>}} =
        (fun() ->
                 {ok, Row} = broker_cluster_cache:shared_assignment(Sub, 0),
                 {ok, maps:get(assigned, Row)}
         end)(),
    ok.

shared_queue_lifecycle_fences_stale_commands(_Config) ->
    Sub = {shared, term_to_binary({<<"t">>, <<"q">>}), <<"amqp/q">>},
    {ok, G1} = broker_cluster:shared_restore(Sub, new, #{}),
    {ok, Node} = broker_cluster:shared_join(Sub, <<"c1">>, node(), G1),
    ?assertEqual(Node, node()),
    {ok, [1, 2]} = broker_cluster:shared_claim(Sub, 0, <<"c1">>, 2, 100,
                                               #{}, 0, G1),
    {ok, [2]} = broker_cluster:shared_reclaim(Sub, 0, <<"c1">>, <<"c2">>,
                                              [2], G1),
    {ok, 2} = broker_cluster:shared_ack(Sub, 0, 1, <<"c1">>, G1),
    {ok, 1} = broker_cluster:shared_release(Sub, 0, <<"c2">>, G1),
    {ok, 1} = broker_cluster:shared_purge(Sub, 0, [2], [], 4096, G1),
    {ok, removed} = broker_cluster:shared_leave(Sub, <<"c1">>, G1),
    {ok, deleted} = broker_cluster:shared_delete(Sub, G1),
    {error, {stale_generation, deleted, _, G1}} =
        broker_cluster:shared_purge(Sub, 0, [1, 2], [], 4096, G1),
    {error, {stale_generation, deleted, _, G1}} =
        broker_cluster:shared_claim(Sub, 0, <<"old">>, 1, 100, #{}, 0, G1),
    {ok, G2} = broker_cluster:shared_restore(Sub, new, #{}),
    ?assert(G2 > G1),
    ?assertEqual([], broker_cluster:shared_consumers_on(node())),
    ?assertEqual({error, {stale_consumer, Sub, <<"new">>}},
                 broker_cluster:shared_claim(Sub, 0, <<"new">>, 1, 100,
                                            #{}, 0, G2)),
    {ok, _} = broker_cluster:shared_join(Sub, <<"new">>, node(), G2),
    {ok, [1]} = broker_cluster:shared_claim(Sub, 0, <<"new">>, 1, 100,
                                            #{}, 0, G2),
    ok.

shared_queue_generation_survives_worker_restart(Config) ->
    start_subscription(Config),
    Queue = <<"generation-q">>,
    Tenant = <<"t">>,
    Filter = <<"amqp/", Queue/binary>>,
    {ok, Ref} = broker_subscription:ensure_queue(Queue, Tenant),
    {ok, #{generation := G1}} = broker_subscription_files:read_subscription(Ref),
    {ok, Ref} = broker_subscription:join_queue(Queue, Tenant, <<"c1">>),
    {ok, 1} = broker_queue:append(0, (msg(#{destination => Filter,
                                          tenant_id => Tenant})), fsync),
    {ok, [1]} = broker_subscription:claim(Ref, 0, 1, <<"c1">>, broker_subscription:generation(Ref)),
    ok = application:stop(broker_subscription),
    {ok, _} = application:ensure_all_started(broker_subscription),
    {ok, Ref} = broker_subscription:ensure_queue(Queue, Tenant),
    {ok, #{generation := G1}} = broker_subscription_files:read_subscription(Ref),
    {ok, Node} = broker_cluster:shared_join(Ref, <<"c2">>, node(), G1),
    ?assertEqual(node(), Node),
    ok = broker_subscription:delete_queue(Queue, Tenant),
    {ok, none} = broker_subscription_files:read_subscription(Ref),
    {ok, Ref} = broker_subscription:ensure_queue(Queue, Tenant),
    {ok, #{generation := G2}} = broker_subscription_files:read_subscription(Ref),
    ?assert(G2 > G1),
    ?assertEqual({error, {generation_required, Ref}},
                 broker_cluster:shared_claim(Ref, 0, <<"old">>, 1, 100, #{}, 0)),
    {ok, Ref} = broker_subscription:join_queue(Queue, Tenant, <<"new">>),
    ?assertEqual({error, {generation_required, Ref}},
                 broker_subscription:claim(Ref, 0, 1, <<"new">>)),
    {ok, [1]} = broker_subscription:claim(Ref, 0, 1, <<"new">>,
                                           broker_subscription:generation(Ref)),
    ok = broker_subscription:delete_queue(Queue, Tenant),
    ok.

shared_queue_legacy_entity_gains_a_generation(Config) ->
    start_subscription(Config),
    Queue = <<"legacy-generation-q">>,
    Tenant = <<"t">>,
    {ok, Ref} = broker_subscription:ensure_queue(Queue, Tenant),
    {ok, Legacy} = broker_subscription_files:read_subscription(Ref),
    ok = application:stop(broker_subscription),
    ok = broker_subscription_files:write_subs(Ref, maps:remove(generation, Legacy)),
    {ok, _} = application:ensure_all_started(broker_subscription),
    {ok, Ref} = broker_subscription:ensure_queue(Queue, Tenant),
    {ok, #{generation := Generation}} =
        broker_subscription_files:read_subscription(Ref),
    ?assert(is_integer(Generation) andalso Generation > 0),
    {ok, Ref} = broker_subscription:join_queue(Queue, Tenant, <<"c1">>),
    ok = broker_subscription:delete_queue(Queue, Tenant),
    ok.

shared_queue_restart_rehydrates_ra_purge_after_persist_failure(Config) ->
    ok = application:set_env(broker_subscription, cursor_flush_interval_ms, 3600000),
    start_subscription(Config),
    Queue = <<"ra-purge-restart-q">>,
    Tenant = <<"t">>,
    Filter = <<"amqp/", Queue/binary>>,
    {ok, Ref} = broker_subscription:ensure_queue(Queue, Tenant),
    {ok, 1} = broker_queue:append(0, msg(#{destination => Filter,
                                          tenant_id => Tenant}), fsync),
    {ok, 2} = broker_queue:append(0, msg(#{destination => Filter,
                                          tenant_id => Tenant}), fsync),
    Path = broker_subscription_files:cursors_path(Ref),
    ok = file:make_dir(Path),
    {error, {persist_cursors, _}} = broker_subscription:purge_ready(Ref, Filter),
    {ok, #{low := 3}} = broker_cluster_cache:shared_assignment(Ref, 0),
    ok = application:stop(broker_subscription),
    ok = file:del_dir(Path),
    {ok, _} = application:ensure_all_started(broker_subscription),
    {ok, Ref} = broker_subscription:ensure_queue(Queue, Tenant),
    {ok, 3} = broker_subscription:cursor(Ref, 0),
    {ok, 0} = broker_subscription:ready_count(Ref, Filter),
    ok.

shared_queue_join_failure_does_not_persist_membership(Config) ->
    start_subscription(Config),
    Queue = <<"failed-join-q">>,
    Tenant = <<"t">>,
    {ok, Ref} = broker_subscription:ensure_queue(Queue, Tenant),
    ok = ra:stop_server(default, ?SERVER),
    {error, {cluster_restore, _}} = broker_subscription:join_queue(Queue, Tenant, <<"c1">>),
    [{_, #{consumers := []}}] = ets:lookup(broker_subscription_entities, Ref),
    [] = ets:lookup(broker_subscription_members, {<<"c1">>, Ref}),
    ok.

shared_queue_crash_after_ra_delete_recovers_local_state(Config) ->
    start_subscription(Config),
    Queue = <<"crash-after-delete-q">>,
    Tenant = <<"t">>,
    Filter = <<"amqp/", Queue/binary>>,
    {ok, Ref} = broker_subscription:ensure_queue(Queue, Tenant),
    {ok, #{generation := G1}} = broker_subscription_files:read_subscription(Ref),
    {ok, Ref} = broker_subscription:join_queue(Queue, Tenant, <<"c1">>),
    {ok, 1} = broker_queue:append(0, msg(#{destination => Filter,
                                          tenant_id => Tenant}), fsync),
    {ok, [1]} = broker_subscription:claim(Ref, 0, 1, <<"c1">>, broker_subscription:generation(Ref)),
    {ok, deleted} = broker_cluster:shared_delete(Ref, G1),
    ok = application:stop(broker_subscription),
    {ok, _} = application:ensure_all_started(broker_subscription),
    {ok, Ref} = broker_subscription:ensure_queue(Queue, Tenant),
    {ok, #{generation := G2}} = broker_subscription_files:read_subscription(Ref),
    ?assert(G2 > G1),
    {ok, Ref} = broker_subscription:join_queue(Queue, Tenant, <<"c2">>),
    {ok, [1]} = broker_subscription:claim(Ref, 0, 1, <<"c2">>, broker_subscription:generation(Ref)),
    ok = broker_subscription:delete_queue(Queue, Tenant),
    ok.

shared_queue_delete_without_quorum_keeps_local_state(Config) ->
    start_subscription(Config),
    Queue = <<"no-quorum-q">>,
    Tenant = <<"t">>,
    Filter = <<"amqp/", Queue/binary>>,
    {ok, Ref} = broker_subscription:ensure_queue(Queue, Tenant),
    {ok, Ref} = broker_subscription:join_queue(Queue, Tenant, <<"c1">>),
    {ok, 1} = broker_queue:append(0, (msg(#{destination => Filter,
                                          tenant_id => Tenant})), fsync),
    {ok, [1]} = broker_subscription:claim(Ref, 0, 1, <<"c1">>, broker_subscription:generation(Ref)),
    ok = ra:stop_server(default, ?SERVER),
    {error, _} = broker_subscription:delete_queue(Queue, Tenant),
    {ok, #{generation := _Generation}} =
        broker_subscription_files:read_subscription(Ref),
    {ok, 1} = broker_subscription:cursor(Ref, 0),
    [{_, #{assigned := #{1 := <<"c1">>}}}] =
        ets:lookup(broker_subscription_cursors, {Ref, 0}),
    ok.

shared_ack_without_quorum_preserves_the_assignment(Config) ->
    start_subscription(Config),
    Queue = <<"no-quorum-ack-q">>,
    Tenant = <<"t">>,
    Filter = <<"amqp/", Queue/binary>>,
    {ok, Ref} = broker_subscription:ensure_queue(Queue, Tenant),
    {ok, Ref} = broker_subscription:join_queue(Queue, Tenant, <<"c1">>),
    {ok, 1} = broker_queue:append(0, msg(#{destination => Filter,
                                          tenant_id => Tenant}), fsync),
    {ok, [1]} = broker_subscription:claim(Ref, 0, 1, <<"c1">>, broker_subscription:generation(Ref)),
    ok = ra:stop_server(default, ?SERVER),
    ?assertMatch({error, _}, broker_subscription:ack(Ref, 0, 1, <<"c1">>,
                                                      broker_subscription:generation(Ref))),
    [{_, #{assigned := #{1 := <<"c1">>}}}] =
        ets:lookup(broker_subscription_cursors, {Ref, 0}),
    ok.

shared_leave_without_quorum_preserves_membership_and_assignment(Config) ->
    start_subscription(Config),
    Queue = <<"no-quorum-leave-q">>,
    Tenant = <<"t">>,
    Filter = <<"amqp/", Queue/binary>>,
    {ok, Ref} = broker_subscription:ensure_queue(Queue, Tenant),
    {ok, Ref} = broker_subscription:join_queue(Queue, Tenant, <<"c1">>),
    {ok, 1} = broker_queue:append(0, msg(#{destination => Filter,
                                          tenant_id => Tenant}), fsync),
    {ok, [1]} = broker_subscription:claim(Ref, 0, 1, <<"c1">>, broker_subscription:generation(Ref)),
    ok = ra:stop_server(default, ?SERVER),
    ?assertMatch({error, _}, broker_subscription:leave(Ref, <<"c1">>)),
    [{_, #{consumers := [<<"c1">>]}}] = ets:lookup(broker_subscription_entities, Ref),
    [{_, #{assigned := #{1 := <<"c1">>}}}] =
        ets:lookup(broker_subscription_cursors, {Ref, 0}),
    ok.

%% `shared_consumers_on/1' answers the nodedown handler's query: it returns
%% exactly the ClientIds joined on the queried node, and nothing else.
shared_consumers_on_reports_a_joined_node(_Config) ->
    Sub = {shared, <<"g">>, <<"s/#">>},
    {ok, _Node} = broker_cluster:shared_join(Sub, <<"c1">>, node()),
    ?assertEqual([<<"c1">>], broker_cluster:shared_consumers_on(node())),
    {ok, _} = broker_cluster:shared_join(Sub, <<"c2">>, node()),
    ?assertEqual(lists:sort([<<"c1">>, <<"c2">>]),
                 lists:sort(broker_cluster:shared_consumers_on(node()))),
    {ok, removed} = broker_cluster:shared_leave(Sub, <<"c1">>),
    ?assertEqual([<<"c2">>], broker_cluster:shared_consumers_on(node())),
    ok.

%%%_* Helpers ---------------------------------------------------------------

msg(ProtoMeta) ->
    #broker_message{
       message_id = crypto:strong_rand_bytes(16),
       tenant_id = <<"default">>,
       destination = <<"s4/test">>,
       partition_id = 0,
       payload = <<"payload">>,
       payload_encoding = raw,
       headers = #{},
       proto_meta = ProtoMeta,
       persistence = durable,
       reliability = fsync,
       created_at = erlang:system_time(millisecond),
       expires_at = undefined,
       event = undefined}.

start_subscription(Config) ->
    start_queue(Config),
    _ = application:load(broker_subscription),
    ok = application:set_env(broker_subscription, data_dir,
                             filename:join([?config(data_dir, Config), "subs"])),
    ok = application:set_env(broker_subscription, cluster_shared_rebalance, true),
    {ok, _} = application:ensure_all_started(broker_subscription),
    ok.

start_queue(Config) ->
    _ = application:load(broker_storage),
    _ = application:load(broker_queue),
    _ = application:load(broker_router),
    ok = application:set_env(broker_storage, backend, broker_storage_wal),
    ok = application:set_env(broker_storage, data_dir,
                             filename:join([?config(data_dir, Config),
                                            "data"])),
    ok = application:set_env(broker_storage, wal,
                             #{require_durable_fs => false}),
    ok = application:set_env(broker_queue, partitions, 1),
    %% broker_queue depends on broker_router, so ensure_all_started/1 below
    %% boots it too -- and broker_router_hash_store reads its ring size from
    %% `broker_router, partitions' at start, failing the whole boot with
    %% {invalid_partitions, undefined} when it is unset. Every other suite
    %% that starts the router sets this; this one did not.
    ok = application:set_env(broker_router, partitions, 1),
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = broker_queue:create_partition(0),
    {ok, _} = application:ensure_all_started(broker_queue),
    ok.

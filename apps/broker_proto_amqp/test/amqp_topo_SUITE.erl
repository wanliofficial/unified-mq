%% @doc Unit tests for `amqp_topo': exchange/queue declaration, bindings,
%% and the topic matching logic.
%%
%% The module is pure ETS state (no processes, no sockets), so these tests
%% start/stop the gen_server around each test case to get a clean ETS table.
-module(amqp_topo_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() ->
    [default_exchange_routes_by_queue_name,
     default_exchange_cannot_be_deleted,
     declare_exchange_is_idempotent,
     declare_exchange_type_mismatch_fails,
     declare_queue_auto_generates_name,
     declare_queue_durable_mismatch_fails,
     declare_queue_records_its_tenant,
     declare_queue_rejects_a_foreign_tenant,
     legacy_queue_declaration_is_adopted_by_first_tenant,
     bind_requires_existing_queue_and_exchange,
     unbind_removes_routing,
     direct_exchange_exact_match_only,
     fanout_exchange_ignores_routing_key,
     topic_exchange_star_matches_one_word,
     topic_exchange_hash_matches_zero_or_more,
     headers_exchange_matches_all_any_and_default,
     headers_exchange_distinguishes_binding_arguments,
     delete_exchange_cascades_bindings,
     delete_queue_cascades_bindings,
     delete_queue_requires_the_declaring_tenant,
     delete_queue_if_unused_checks_tenant_before_consumers,
     guarded_queue_delete_serializes_consumer_registration,
     guarded_queue_delete_preserves_topology_on_backend_failure,
     guarded_queue_delete_rejects_a_stale_incarnation,
     guarded_queue_delete_rechecks_exclusive_ownership,
     guarded_queue_operation_fences_purge_across_recreation,
     guarded_queue_operation_fences_get_join_across_recreation,
     guarded_queue_declare_serializes_backend_creation,
     guarded_queue_declare_rolls_back_only_its_own_queue,
     queue_delete_notification_carries_the_registration,
     consumer_info_tracks_the_current_registration,
     consumer_registration_rechecks_the_queue_tenant,
     exchange_flags_are_part_of_equivalence,
     exchange_delete_if_unused_requires_no_bindings,
     auto_delete_exchange_is_removed_after_its_final_unbind,
     auto_delete_exchange_survives_remaining_binding_arguments,
     auto_delete_exchange_is_removed_after_its_last_queue_is_deleted,
     queue_flags_are_part_of_equivalence,
     exclusive_queue_is_owned_by_its_connection,
     consumer_registry_counts_across_connections,
     exclusive_consumer_rejects_an_existing_consumer,
     auto_delete_queue_is_removed_with_its_last_consumer,
     exchange_type_query,
     queue_exists_query].

suite() -> [{timetrap, {seconds, 10}}].

init_per_suite(Config) ->
    Config.

end_per_suite(_Config) ->
    ok.

init_per_testcase(_TestCase, Config) ->
    %% `amqp_topo' is pure ETS state. It only needs `broker_core' for
    %% `broker_core_encoding:base64url/1' in the auto-generated name path.
    %% No need for the full broker stack.
    ok = ensure_started(broker_core),
    {ok, Pid} = amqp_topo:start_link(),
    unlink(Pid),
    [{topo_pid, Pid} | Config].

end_per_testcase(_TestCase, _Config) ->
    case whereis(amqp_topo) of
        undefined -> ok;
        Pid -> exit(Pid, shutdown)
    end,
    ok.

ensure_started(App) ->
    case application:ensure_all_started(App) of
        {ok, _} -> ok;
        {error, {already_started, App}} -> ok;
        {error, Reason} -> error({cannot_start, App, Reason})
    end.

%% Default exchange (empty name) routes by queue name
default_exchange_routes_by_queue_name(_Config) ->
    {ok, _} = amqp_topo:declare_queue(<<"test.q">>, true, false),
    ?assertEqual([<<"test.q">>], amqp_topo:queues_for(<<>>, <<"test.q">>)),
    ?assertEqual([], amqp_topo:queues_for(<<>>, <<"other">>)).

default_exchange_cannot_be_deleted(_Config) ->
    ?assertEqual({error, default_exchange}, amqp_topo:delete_exchange(<<>>, false)),
    ?assertEqual({ok, direct}, amqp_topo:exchange_type(<<>>)).

%% Declaring the same exchange twice with the same type is idempotent
declare_exchange_is_idempotent(_Config) ->
    ok = amqp_topo:declare_exchange(<<"myex">>, <<"topic">>, true),
    ?assertMatch({ok, topic}, amqp_topo:declare_exchange(<<"myex">>, <<"topic">>, true)).

%% Declaring with a different type fails
declare_exchange_type_mismatch_fails(_Config) ->
    ok = amqp_topo:declare_exchange(<<"myex">>, <<"topic">>, true),
    ?assertMatch({error, {type_mismatch, topic, direct}},
                 amqp_topo:declare_exchange(<<"myex">>, <<"direct">>, true)).

%% Auto-generated queue names. The name must be usable as a router subject
%% level: plain base64 can emit `+' or `#', which the router rejects at
%% register time (this is what broke the official Java client's
%% `queueDeclare()').
declare_queue_auto_generates_name(_Config) ->
    {ok, Name1} = amqp_topo:declare_queue(<<>>, true, false),
    {ok, Name2} = amqp_topo:declare_queue(<<>>, true, false),
    ?assertMatch({0, 8}, binary:match(Name1, <<"amq.gen-">>)),
    ?assertMatch({0, 8}, binary:match(Name2, <<"amq.gen-">>)),
    ?assertNotEqual(Name1, Name2),
    ?assertEqual(match, re:run(Name1, "^amq\\.gen-[A-Za-z0-9_-]+$",
                               [{capture, none}])),
    ?assertEqual(match, re:run(Name2, "^amq\\.gen-[A-Za-z0-9_-]+$",
                               [{capture, none}])).

%% Declaring with a different durable flag fails
declare_queue_durable_mismatch_fails(_Config) ->
    {ok, _} = amqp_topo:declare_queue(<<"myq">>, true, false),
    ?assertMatch({error, {precondition_failed, durable_mismatch}},
                 amqp_topo:declare_queue(<<"myq">>, false, false)).

declare_queue_records_its_tenant(_Config) ->
    {ok, _} = amqp_topo:declare_queue(<<"owned">>, true, false, <<"t0">>),
    ?assertEqual({ok, <<"t0">>}, amqp_topo:queue_tenant(<<"owned">>)),
    ?assertEqual({error, not_found}, amqp_topo:queue_tenant(<<"missing">>)).

declare_queue_rejects_a_foreign_tenant(_Config) ->
    {ok, _} = amqp_topo:declare_queue(<<"owned">>, true, false, <<"t0">>),
    ?assertEqual({error, {tenant_conflict, <<"t0">>}},
                 amqp_topo:declare_queue(<<"owned">>, true, false, <<"t1">>)),
    ?assertEqual({ok, <<"t0">>}, amqp_topo:queue_tenant(<<"owned">>)).

legacy_queue_declaration_is_adopted_by_first_tenant(_Config) ->
    {ok, _} = amqp_topo:declare_queue(<<"legacy">>, true, false),
    {ok, _} = amqp_topo:declare_queue(<<"legacy">>, true, false, <<"t0">>),
    ?assertEqual({ok, <<"t0">>}, amqp_topo:queue_tenant(<<"legacy">>)),
    ?assertEqual({error, {tenant_conflict, <<"t0">>}},
                 amqp_topo:declare_queue(<<"legacy">>, true, false, <<"t1">>)).

%% Binding requires both queue and exchange to exist
bind_requires_existing_queue_and_exchange(_Config) ->
    ?assertMatch({error, no_queue},
                 amqp_topo:bind(<<"ex">>, <<"noqueue">>, <<"key">>, #{})),
    ok = amqp_topo:declare_exchange(<<"ex">>, <<"direct">>, true),
    {ok, _} = amqp_topo:declare_queue(<<"q1">>, true, false),
    ?assertMatch({error, no_exchange},
                 amqp_topo:bind(<<"noex">>, <<"q1">>, <<"key">>, #{})),
    ?assertEqual(ok, amqp_topo:bind(<<"ex">>, <<"q1">>, <<"key">>, #{})).

%% Unbind removes routing
unbind_removes_routing(_Config) ->
    ok = amqp_topo:declare_exchange(<<"ex">>, <<"direct">>, true),
    {ok, _} = amqp_topo:declare_queue(<<"q1">>, true, false),
    ok = amqp_topo:bind(<<"ex">>, <<"q1">>, <<"key">>, #{}),
    ?assertEqual([<<"q1">>], amqp_topo:queues_for(<<"ex">>, <<"key">>)),
    ok = amqp_topo:unbind(<<"ex">>, <<"q1">>, <<"key">>, #{}),
    ?assertEqual([], amqp_topo:queues_for(<<"ex">>, <<"key">>)).

%% Direct exchange: exact routing key match only
direct_exchange_exact_match_only(_Config) ->
    ok = amqp_topo:declare_exchange(<<"dex">>, <<"direct">>, true),
    {ok, _} = amqp_topo:declare_queue(<<"q1">>, true, false),
    ok = amqp_topo:bind(<<"dex">>, <<"q1">>, <<"exact.key">>, #{}),
    ?assertEqual([<<"q1">>], amqp_topo:queues_for(<<"dex">>, <<"exact.key">>)),
    ?assertEqual([], amqp_topo:queues_for(<<"dex">>, <<"different">>)).

%% Fanout exchange: all bound queues get the message regardless of routing key
fanout_exchange_ignores_routing_key(_Config) ->
    ok = amqp_topo:declare_exchange(<<"fex">>, <<"fanout">>, true),
    {ok, _} = amqp_topo:declare_queue(<<"q1">>, true, false),
    {ok, _} = amqp_topo:declare_queue(<<"q2">>, true, false),
    ok = amqp_topo:bind(<<"fex">>, <<"q1">>, <<"anykey">>, #{}),
    ok = amqp_topo:bind(<<"fex">>, <<"q2">>, <<"anotherkey">>, #{}),
    ?assertEqual([<<"q1">>, <<"q2">>],
                 amqp_topo:queues_for(<<"fex">>, <<"anykey">>)),
    ?assertEqual([<<"q1">>, <<"q2">>],
                 amqp_topo:queues_for(<<"fex">>, <<"completely.different">>)).

%% Topic exchange: * matches exactly one word
topic_exchange_star_matches_one_word(_Config) ->
    ok = amqp_topo:declare_exchange(<<"tex">>, <<"topic">>, true),
    {ok, _} = amqp_topo:declare_queue(<<"q1">>, true, false),
    ok = amqp_topo:bind(<<"tex">>, <<"q1">>, <<"logs.*.error">>, #{}),
    ?assertEqual([<<"q1">>], amqp_topo:queues_for(<<"tex">>, <<"logs.api.error">>)),
    ?assertEqual([<<"q1">>], amqp_topo:queues_for(<<"tex">>, <<"logs.db.error">>)),
    ?assertEqual([], amqp_topo:queues_for(<<"tex">>, <<"logs.api.warning">>)).

%% Topic exchange: # matches zero or more words
topic_exchange_hash_matches_zero_or_more(_Config) ->
    ok = amqp_topo:declare_exchange(<<"tex">>, <<"topic">>, true),
    {ok, _} = amqp_topo:declare_queue(<<"q1">>, true, false),
    ok = amqp_topo:bind(<<"tex">>, <<"q1">>, <<"logs.#">>, #{}),
    ?assertEqual([<<"q1">>], amqp_topo:queues_for(<<"tex">>, <<"logs">>)),
    ?assertEqual([<<"q1">>], amqp_topo:queues_for(<<"tex">>, <<"logs.api">>)),
    ?assertEqual([<<"q1">>], amqp_topo:queues_for(<<"tex">>, <<"logs.api.error">>)).

headers_exchange_matches_all_any_and_default(_Config) ->
    ok = amqp_topo:declare_exchange(<<"hex">>, <<"headers">>, true),
    lists:foreach(
      fun({Queue, Args}) ->
              {ok, _} = amqp_topo:declare_queue(Queue, true, false),
              ok = amqp_topo:bind(<<"hex">>, Queue, <<>>, Args)
      end,
      [{<<"all">>, #{<<"x-match">> => <<"all">>,
                     <<"color">> => <<"red">>, <<"shape">> => <<"round">>}},
       {<<"any">>, #{<<"x-match">> => <<"any">>,
                     <<"color">> => <<"red">>, <<"shape">> => <<"square">>}},
       {<<"default">>, #{<<"color">> => <<"red">>}},
       {<<"empty">>, #{}},
       {<<"wrong">>, #{<<"x-match">> => <<"all">>, <<"color">> => <<"blue">>}}]),
    Both = #{<<"color">> => <<"red">>, <<"shape">> => <<"round">>},
    ?assertEqual([<<"all">>, <<"any">>, <<"default">>, <<"empty">>],
                 amqp_topo:queues_for(<<"hex">>, <<>>, Both)),
    OnlyColor = #{<<"color">> => <<"red">>},
    ?assertEqual([<<"any">>, <<"default">>, <<"empty">>],
                 amqp_topo:queues_for(<<"hex">>, <<"ignored">>, OnlyColor)),
    ?assertEqual([<<"empty">>], amqp_topo:queues_for(<<"hex">>, <<>>, #{})).

headers_exchange_distinguishes_binding_arguments(_Config) ->
    ok = amqp_topo:declare_exchange(<<"hex">>, <<"headers">>, true),
    {ok, _} = amqp_topo:declare_queue(<<"q">>, true, false),
    All = #{<<"x-match">> => <<"all">>, <<"color">> => <<"red">>},
    Any = #{<<"x-match">> => <<"any">>, <<"color">> => <<"blue">>},
    ok = amqp_topo:bind(<<"hex">>, <<"q">>, <<>>, All),
    ok = amqp_topo:bind(<<"hex">>, <<"q">>, <<>>, All),
    ok = amqp_topo:bind(<<"hex">>, <<"q">>, <<>>, Any),
    Headers = #{<<"color">> => <<"red">>},
    ?assertEqual([<<"q">>], amqp_topo:queues_for(<<"hex">>, <<>>, Headers)),
    ok = amqp_topo:unbind(<<"hex">>, <<"q">>, <<>>, All),
    ?assertEqual([], amqp_topo:queues_for(<<"hex">>, <<>>, Headers)),
    ?assertEqual([<<"q">>],
                 amqp_topo:queues_for(<<"hex">>, <<>>, #{<<"color">> => <<"blue">>})),
    ok = amqp_topo:unbind(<<"hex">>, <<"q">>, <<>>, Any),
    ?assertEqual([], amqp_topo:queues_for(<<"hex">>, <<>>,
                                         #{<<"color">> => <<"blue">>})).

%% Deleting an exchange also deletes its bindings
delete_exchange_cascades_bindings(_Config) ->
    ok = amqp_topo:declare_exchange(<<"ex">>, <<"direct">>, true),
    {ok, _} = amqp_topo:declare_queue(<<"q1">>, true, false),
    ok = amqp_topo:bind(<<"ex">>, <<"q1">>, <<"key">>, #{}),
    ?assertEqual([<<"q1">>], amqp_topo:queues_for(<<"ex">>, <<"key">>)),
    ok = amqp_topo:delete_exchange(<<"ex">>),
    ?assertEqual([], amqp_topo:queues_for(<<"ex">>, <<"key">>)).

%% Deleting a queue also deletes its bindings
delete_queue_cascades_bindings(_Config) ->
    ok = amqp_topo:declare_exchange(<<"ex">>, <<"direct">>, true),
    {ok, _} = amqp_topo:declare_queue(<<"q1">>, true, false),
    ok = amqp_topo:bind(<<"ex">>, <<"q1">>, <<"key">>, #{}),
    ?assertEqual([<<"q1">>], amqp_topo:queues_for(<<"ex">>, <<"key">>)),
    ok = amqp_topo:delete_queue(<<"q1">>),
    ?assertEqual([], amqp_topo:queues_for(<<"ex">>, <<"key">>)).

%% Query exchange type
delete_queue_requires_the_declaring_tenant(_Config) ->
    {ok, _} = amqp_topo:declare_queue(<<"owned">>, true, false, <<"t0">>),
    ok = amqp_topo:declare_exchange(<<"ex">>, <<"direct">>, true),
    ok = amqp_topo:bind(<<"ex">>, <<"owned">>, <<"key">>, #{}),
    ?assertEqual({error, {tenant_conflict, <<"t0">>}},
                 amqp_topo:delete_queue(<<"owned">>, <<"t1">>)),
    ?assertEqual(true, amqp_topo:queue_exists(<<"owned">>)),
    ok = amqp_topo:delete_queue(<<"owned">>, <<"t0">>),
    ?assertEqual(false, amqp_topo:queue_exists(<<"owned">>)),
    ok.

delete_queue_if_unused_checks_tenant_before_consumers(_Config) ->
    {ok, _} = amqp_topo:declare_queue(<<"guarded">>, true, false, <<"t0">>),
    ok = amqp_topo:register_consumer(<<"guarded">>, self(), 1, <<"ctag">>,
                                     false, <<"t0">>, 1),
    ?assertEqual({error, {tenant_conflict, <<"t0">>}},
                 amqp_topo:delete_queue(<<"guarded">>, <<"t1">>, true)),
    ?assertEqual({error, in_use}, amqp_topo:delete_queue(<<"guarded">>, <<"t0">>, true)),
    ok = amqp_topo:unregister_consumer(self(), 1, <<"ctag">>),
    ok = amqp_topo:delete_queue(<<"guarded">>, <<"t0">>, true).

guarded_queue_delete_serializes_consumer_registration([{topo_pid, Topo} | _]) ->
    Queue = <<"guarded.atomic">>,
    {ok, _} = amqp_topo:declare_queue(Queue, true, false, <<"t0">>),
    {ok, #{generation := Generation}} = amqp_topo:queue_info(Queue),
    Parent = self(),
    _Deleter = spawn(fun() ->
                             Delete = fun() ->
                                             Parent ! {delete_started, self()},
                                             receive continue_delete -> ok end
                                     end,
                             Parent ! {delete_result,
                                       amqp_topo:delete_queue_guarded(
                                         Queue, <<"t0">>, self(), Generation, true, Delete)}
                     end),
    receive {delete_started, TopoFromCallback} -> ?assertEqual(Topo, TopoFromCallback) end,
    Registrar = spawn(fun() ->
                              Parent ! {register_result,
                                        amqp_topo:register_consumer(
                                          Queue, self(), 1, <<"ctag">>, false,
                                          <<"t0">>, 1)}
                      end),
    wait_topo_call(Topo, fun
                              ({register_consumer, Q, Pid, 1, <<"ctag">>, false,
                                <<"t0">>, 1, <<"/">>}) ->
                                  Q =:= Queue andalso Pid =:= Registrar;
                              (_) -> false
                          end),
    Topo ! continue_delete,
    receive {delete_result, ok} -> ok end,
    receive {register_result, {error, no_queue}} -> ok end,
    ?assertNot(amqp_topo:queue_exists(Queue)).

guarded_queue_delete_preserves_topology_on_backend_failure(_Config) ->
    Queue = <<"guarded.failed">>,
    {ok, _} = amqp_topo:declare_queue(Queue, true, false, <<"t0">>),
    {ok, #{generation := Generation}} = amqp_topo:queue_info(Queue),
    ?assertEqual({error, backend_busy},
                 amqp_topo:delete_queue_guarded(
                   Queue, <<"t0">>, self(), Generation, false,
                   fun() -> {error, backend_busy} end)),
    ?assertEqual({error, {delete_crashed, error, backend_crash}},
                 amqp_topo:delete_queue_guarded(
                   Queue, <<"t0">>, self(), Generation, false,
                   fun() -> erlang:error(backend_crash) end)),
    ?assert(amqp_topo:queue_exists(Queue)),
    ok = amqp_topo:delete_queue_guarded(Queue, <<"t0">>, self(), Generation,
                                        false, fun() -> ok end),
    ?assertNot(amqp_topo:queue_exists(Queue)).

guarded_queue_delete_rejects_a_stale_incarnation([{topo_pid, Topo} | _]) ->
    Queue = <<"guarded.stale-delete">>,
    {ok, _} = amqp_topo:declare_queue(Queue, true, false, <<"t0">>),
    {ok, #{generation := OldGeneration}} = amqp_topo:queue_info(Queue),
    ok = sys:suspend(Topo),
    DeleteRef = enqueue_topo_call(Topo, {delete_queue, Queue, <<"t0">>, false,
                                         <<"/">>}),
    DeclareRef = enqueue_topo_call(Topo, {declare_queue, Queue, true, false,
                                          false, <<"t0">>, self(), <<"/">>}),
    StaleRef = enqueue_topo_call(Topo, {delete_queue_guarded, Queue, <<"t0">>,
                                        self(), OldGeneration, false,
                                        fun() -> erlang:error(stale_delete_ran) end,
                                        <<"/">>}),
    ok = sys:resume(Topo),
    ?assertEqual(ok, await_topo_reply(DeleteRef)),
    ?assertEqual({ok, Queue}, await_topo_reply(DeclareRef)),
    ?assertEqual({error, stale_queue}, await_topo_reply(StaleRef)),
    {ok, #{generation := NewGeneration}} = amqp_topo:queue_info(Queue),
    ?assertNotEqual(OldGeneration, NewGeneration),
    ?assert(amqp_topo:queue_exists(Queue)),
    ok = amqp_topo:delete_queue_guarded(Queue, <<"t0">>, self(), NewGeneration,
                                        false, fun() -> ok end).

guarded_queue_delete_rechecks_exclusive_ownership([{topo_pid, Topo} | _]) ->
    Queue = <<"guarded.exclusive-delete">>,
    Owner = self(),
    Other = spawn(fun() -> receive stop -> ok end end),
    {ok, _} = amqp_topo:declare_queue(Queue, false, true, false, <<"t0">>, Owner),
    {ok, #{generation := Generation}} = amqp_topo:queue_info(Queue),
    ok = sys:suspend(Topo),
    [{_, Info}] = ets:lookup(amqp_topo_tab, {queue, <<"/">>, Queue}),
    true = ets:insert(amqp_topo_tab, {{queue, <<"/">>, Queue}, Info#{owner => Other}}),
    StaleRef = enqueue_topo_call(Topo, {delete_queue_guarded, Queue, <<"t0">>,
                                        Owner, Generation, false,
                                        fun() -> erlang:error(foreign_delete_ran) end,
                                        <<"/">>}),
    ok = sys:resume(Topo),
    ?assertEqual({error, exclusive_queue}, await_topo_reply(StaleRef)),
    ?assert(amqp_topo:queue_exists(Queue)),
    ok = amqp_topo:delete_queue(Queue, <<"t0">>),
    Other ! stop.

guarded_queue_operation_fences_purge_across_recreation([{topo_pid, Topo} | _]) ->
    assert_stale_operation_fenced(Topo, <<"guarded.stale-purge">>, purge).

guarded_queue_operation_fences_get_join_across_recreation([{topo_pid, Topo} | _]) ->
    assert_stale_operation_fenced(Topo, <<"guarded.stale-get">>, get_join).

guarded_queue_declare_serializes_backend_creation([{topo_pid, Topo} | _]) ->
    Queue = <<"guarded.declare-atomic">>,
    Parent = self(),
    _Declarer = spawn(fun() ->
                              Backend = fun(_Queue) ->
                                                Parent ! {backend_started, self()},
                                                receive continue_declare -> {ok, 0} end
                                        end,
                              Parent ! {declare_result,
                                        amqp_topo:declare_queue_guarded(
                                          Queue, true, false, false, <<"t0">>, self(),
                                          false, Backend)}
                      end),
    receive {backend_started, TopoFromCallback} -> ?assertEqual(Topo, TopoFromCallback) end,
    _Deleter = spawn(fun() ->
                             Parent ! {delete_result, amqp_topo:delete_queue(Queue, <<"t0">>)}
                     end),
    wait_topo_call(Topo, fun({delete_queue, Q, <<"t0">>, false, <<"/">>}) ->
                                Q =:= Queue;
                          (_) -> false
                       end),
    ?assert(ets:member(amqp_topo_tab, {queue, <<"/">>, Queue})),
    receive
        {delete_result, Result} -> error({delete_ran_during_declare, Result})
    after 0 ->
        ok
    end,
    Topo ! continue_declare,
    receive {declare_result, {ok, Queue, 0, 0}} -> ok end,
    receive {delete_result, ok} -> ok end,
    ?assertNot(amqp_topo:queue_exists(Queue)).

guarded_queue_declare_rolls_back_only_its_own_queue(_Config) ->
    NewQueue = <<"guarded.declare-new">>,
    ExistingQueue = <<"guarded.declare-existing">>,
    ?assertEqual({error, backend_busy},
                 amqp_topo:declare_queue_guarded(
                   NewQueue, true, false, false, <<"t0">>, self(), false,
                   fun(_Queue) -> {error, backend_busy} end)),
    ?assertNot(amqp_topo:queue_exists(NewQueue)),
    {ok, _} = amqp_topo:declare_queue(ExistingQueue, true, false, <<"t0">>),
    ?assertEqual({error, backend_busy},
                 amqp_topo:declare_queue_guarded(
                   ExistingQueue, true, false, false, <<"t0">>, self(), false,
                   fun(_Queue) -> {error, backend_busy} end)),
    ?assert(amqp_topo:queue_exists(ExistingQueue)).

queue_delete_notification_carries_the_registration(_Config) ->
    Queue = <<"guarded.notification">>,
    {ok, _} = amqp_topo:declare_queue(Queue, true, false, <<"t0">>),
    ok = amqp_topo:register_consumer(Queue, self(), 1, <<"ctag">>, false,
                                     <<"t0">>, 77),
    ok = amqp_topo:delete_queue(Queue, <<"t0">>),
    receive
        {amqp_queue_deleted, 1, <<"ctag">>, 77} -> ok
    after 1000 ->
        error(missing_queue_delete_notification)
    end,
    ?assertEqual(0, amqp_topo:consumer_count(Queue)).

consumer_info_tracks_the_current_registration(_Config) ->
    Queue = <<"guarded.consumer-info">>,
    {ok, _} = amqp_topo:declare_queue(Queue, true, false, <<"t0">>),
    ok = amqp_topo:register_consumer(Queue, self(), 1, <<"ctag">>, false,
                                     <<"t0">>, 10),
    ?assertMatch({ok, #{queue := Queue, registration := 10}},
                 amqp_topo:consumer_info(self(), 1, <<"ctag">>)),
    ok = amqp_topo:delete_queue(Queue, <<"t0">>),
    ?assertEqual({error, not_found}, amqp_topo:consumer_info(self(), 1, <<"ctag">>)),
    {ok, _} = amqp_topo:declare_queue(Queue, true, false, <<"t0">>),
    ok = amqp_topo:register_consumer(Queue, self(), 1, <<"ctag">>, false,
                                     <<"t0">>, 11),
    ?assertMatch({ok, #{queue := Queue, registration := 11}},
                 amqp_topo:consumer_info(self(), 1, <<"ctag">>)),
    ok = amqp_topo:unregister_consumer(self(), 1, <<"ctag">>),
    ?assertEqual({error, not_found}, amqp_topo:consumer_info(self(), 1, <<"ctag">>)).

consumer_registration_rechecks_the_queue_tenant(_Config) ->
    {ok, _} = amqp_topo:declare_queue(<<"rechecked">>, true, false, <<"t0">>),
    ?assertEqual({error, {tenant_conflict, <<"t0">>}},
                 amqp_topo:register_consumer(<<"rechecked">>, self(), 1, <<"ctag">>,
                                            false, <<"t1">>, 1)),
    ?assertEqual(0, amqp_topo:consumer_count(<<"rechecked">>)).

exchange_type_query(_Config) ->
    ok = amqp_topo:declare_exchange(<<"tex">>, <<"topic">>, true),
    ?assertEqual({ok, topic}, amqp_topo:exchange_type(<<"tex">>)),
    ?assertEqual({error, no_exchange}, amqp_topo:exchange_type(<<"noex">>)).

%% Query queue existence
queue_exists_query(_Config) ->
    {ok, _} = amqp_topo:declare_queue(<<"exists">>, true, false),
    ?assert(amqp_topo:queue_exists(<<"exists">>)),
    ?assertNot(amqp_topo:queue_exists(<<"missing">>)).

exchange_flags_are_part_of_equivalence(_Config) ->
    ok = amqp_topo:declare_exchange(<<"flagged">>, <<"direct">>, true, false, true),
    ?assertMatch({ok, direct},
                 amqp_topo:declare_exchange(<<"flagged">>, <<"direct">>, true, false, true)),
    ?assertMatch({error, {precondition_failed, durable_mismatch}},
                 amqp_topo:declare_exchange(<<"flagged">>, <<"direct">>, false, false, true)),
    ?assertMatch({error, {precondition_failed, auto_delete_mismatch}},
                 amqp_topo:declare_exchange(<<"flagged">>, <<"direct">>, true, true, true)),
    ?assertMatch({error, {precondition_failed, internal_mismatch}},
                 amqp_topo:declare_exchange(<<"flagged">>, <<"direct">>, true, false, false)).

exchange_delete_if_unused_requires_no_bindings(_Config) ->
    ok = amqp_topo:declare_exchange(<<"unused">>, <<"direct">>, true),
    {ok, _} = amqp_topo:declare_queue(<<"q">>, true, false),
    ok = amqp_topo:bind(<<"unused">>, <<"q">>, <<>>, #{}),
    ?assertEqual({error, in_use},
                 amqp_topo:delete_exchange(<<"unused">>, true)),
    ok = amqp_topo:unbind(<<"unused">>, <<"q">>, <<>>, #{}),
    ok = amqp_topo:delete_exchange(<<"unused">>, true),
    ?assertEqual({error, no_exchange}, amqp_topo:exchange_type(<<"unused">>)).

auto_delete_exchange_is_removed_after_its_final_unbind(_Config) ->
    ok = amqp_topo:declare_exchange(<<"auto.unbind">>, <<"direct">>, false, true, false),
    {ok, _} = amqp_topo:declare_queue(<<"auto.q">>, false, false),
    ok = amqp_topo:bind(<<"auto.unbind">>, <<"auto.q">>, <<"key">>, #{}),
    ok = amqp_topo:unbind(<<"auto.unbind">>, <<"auto.q">>, <<"missing">>, #{}),
    ?assertEqual({ok, direct}, amqp_topo:exchange_type(<<"auto.unbind">>)),
    ok = amqp_topo:unbind(<<"auto.unbind">>, <<"auto.q">>, <<"key">>, #{}),
    ?assertEqual({error, no_exchange}, amqp_topo:exchange_type(<<"auto.unbind">>)),
    ok = amqp_topo:unbind(<<"auto.unbind">>, <<"auto.q">>, <<"key">>, #{}),
    ok = amqp_topo:declare_exchange(<<"never.bound">>, <<"direct">>, false, true, false),
    {ok, _} = amqp_topo:declare_queue(<<"never.q">>, false, false),
    ok = amqp_topo:unbind(<<"never.bound">>, <<"never.q">>, <<"key">>, #{}),
    ?assertEqual({ok, direct}, amqp_topo:exchange_type(<<"never.bound">>)).

auto_delete_exchange_survives_remaining_binding_arguments(_Config) ->
    ok = amqp_topo:declare_exchange(<<"auto.headers">>, <<"headers">>, false, true, false),
    {ok, _} = amqp_topo:declare_queue(<<"headers.q">>, false, false),
    First = #{<<"x-match">> => <<"all">>, <<"a">> => <<"1">>},
    Second = #{<<"x-match">> => <<"all">>, <<"a">> => <<"2">>},
    ok = amqp_topo:bind(<<"auto.headers">>, <<"headers.q">>, <<>>, First),
    ok = amqp_topo:bind(<<"auto.headers">>, <<"headers.q">>, <<>>, Second),
    ok = amqp_topo:unbind(<<"auto.headers">>, <<"headers.q">>, <<>>, First),
    ?assertEqual({ok, headers}, amqp_topo:exchange_type(<<"auto.headers">>)),
    ok = amqp_topo:unbind(<<"auto.headers">>, <<"headers.q">>, <<>>, Second),
    ?assertEqual({error, no_exchange}, amqp_topo:exchange_type(<<"auto.headers">>)).

auto_delete_exchange_is_removed_after_its_last_queue_is_deleted(_Config) ->
    ok = amqp_topo:declare_exchange(<<"auto.queues">>, <<"direct">>, false, true, false),
    {ok, _} = amqp_topo:declare_queue(<<"last.q1">>, false, false),
    {ok, _} = amqp_topo:declare_queue(<<"last.q2">>, false, false),
    ok = amqp_topo:bind(<<"auto.queues">>, <<"last.q1">>, <<"key">>, #{}),
    ok = amqp_topo:bind(<<"auto.queues">>, <<"last.q2">>, <<"key">>, #{}),
    ok = amqp_topo:delete_queue(<<"last.q1">>),
    ?assertEqual({ok, direct}, amqp_topo:exchange_type(<<"auto.queues">>)),
    ok = amqp_topo:delete_queue(<<"last.q2">>),
    ?assertEqual({error, no_exchange}, amqp_topo:exchange_type(<<"auto.queues">>)).

queue_flags_are_part_of_equivalence(_Config) ->
    {ok, _} = amqp_topo:declare_queue(<<"flagged.q">>, true, true, true, <<"t0">>),
    ?assertMatch({ok, <<"flagged.q">>},
                 amqp_topo:declare_queue(<<"flagged.q">>, true, true, true, <<"t0">>)),
    ?assertMatch({error, {precondition_failed, exclusive_mismatch}},
                 amqp_topo:declare_queue(<<"flagged.q">>, true, false, true, <<"t0">>)),
    ?assertMatch({error, {precondition_failed, auto_delete_mismatch}},
                 amqp_topo:declare_queue(<<"flagged.q">>, true, true, false, <<"t0">>)).

exclusive_queue_is_owned_by_its_connection(_Config) ->
    Owner = self(),
    Other = spawn(fun() -> receive stop -> ok end end),
    {ok, _} = amqp_topo:declare_queue(<<"exclusive.q">>, false, true, false,
                                      <<"t0">>, Owner),
    ?assertMatch({error, exclusive_queue},
                 amqp_topo:declare_queue(<<"exclusive.q">>, false, true, false,
                                         <<"t0">>, Other)),
    ?assertMatch({ok, <<"exclusive.q">>},
                 amqp_topo:declare_queue(<<"exclusive.q">>, false, true, false,
                                         <<"t0">>, Owner)),
    Other ! stop,
    ok.

consumer_registry_counts_across_connections(_Config) ->
    {ok, _} = amqp_topo:declare_queue(<<"counted">>, true, false, false, <<"t0">>),
    Owner1 = self(),
    Owner2 = spawn(fun() -> receive stop -> ok end end),
    ?assertEqual(0, amqp_topo:consumer_count(<<"counted">>)),
    ok = amqp_topo:register_consumer(<<"counted">>, Owner1, 1, <<"a">>, false,
                                     <<"t0">>, 1),
    ok = amqp_topo:register_consumer(<<"counted">>, Owner2, 1, <<"b">>, false,
                                     <<"t0">>, 2),
    ?assertEqual(2, amqp_topo:consumer_count(<<"counted">>)),
    ?assertMatch({error, in_use},
                 amqp_topo:register_consumer(<<"counted">>, Owner1, 2, <<"c">>, true,
                                             <<"t0">>, 3)),
    ok = amqp_topo:unregister_consumer(Owner1, 1, <<"a">>),
    ?assertEqual(1, amqp_topo:consumer_count(<<"counted">>)),
    ok = amqp_topo:unregister_consumer(Owner2, 1, <<"b">>),
    ?assertEqual(0, amqp_topo:consumer_count(<<"counted">>)),
    Owner2 ! stop,
    ok.

exclusive_consumer_rejects_an_existing_consumer(_Config) ->
    {ok, _} = amqp_topo:declare_queue(<<"one.consumer">>, true, false, false, <<"t0">>),
    Owner1 = self(),
    Owner2 = spawn(fun() -> receive stop -> ok end end),
    ok = amqp_topo:register_consumer(<<"one.consumer">>, Owner1, 1, <<"a">>, false,
                                     <<"t0">>, 1),
    ?assertMatch({error, in_use},
                 amqp_topo:register_consumer(<<"one.consumer">>, Owner2, 1, <<"b">>, true,
                                             <<"t0">>, 2)),
    Owner2 ! stop,
    ok.

auto_delete_queue_is_removed_with_its_last_consumer(_Config) ->
    {ok, _} = amqp_topo:declare_queue(<<"auto.q">>, false, false, true, <<"t0">>),
    ?assert(amqp_topo:queue_exists(<<"auto.q">>)),
    ok = amqp_topo:register_consumer(<<"auto.q">>, self(), 1, <<"a">>, false,
                                     <<"t0">>, 1),
    ok = amqp_topo:unregister_consumer(self(), 1, <<"a">>),
    ?assertNot(amqp_topo:queue_exists(<<"auto.q">>)).

assert_stale_operation_fenced(Topo, Queue, Label) ->
    Parent = self(),
    {ok, _} = amqp_topo:declare_queue(Queue, true, false, <<"t0">>),
    {ok, #{generation := OldGeneration}} = amqp_topo:queue_info(Queue),
    ok = sys:suspend(Topo),
    DeleteRef = enqueue_topo_call(Topo, {delete_queue, Queue, <<"t0">>, false,
                                         <<"/">>}),
    DeclareRef = enqueue_topo_call(Topo, {declare_queue, Queue, true, false,
                                          false, <<"t0">>, self(), <<"/">>}),
    StaleRef = enqueue_topo_call(
                 Topo, {queue_operation, Queue, <<"t0">>, self(), OldGeneration,
                        fun() ->
                                Parent ! {stale_backend_ran, Label},
                                ok
                        end, <<"/">>}),
    ok = sys:resume(Topo),
    ?assertEqual(ok, await_topo_reply(DeleteRef)),
    ?assertEqual({ok, Queue}, await_topo_reply(DeclareRef)),
    ?assertEqual({error, stale_queue}, await_topo_reply(StaleRef)),
    receive
        {stale_backend_ran, Label} -> error({stale_backend_ran, Label})
    after 0 ->
        ok
    end,
    {ok, #{generation := NewGeneration}} = amqp_topo:queue_info(Queue),
    ?assertNotEqual(OldGeneration, NewGeneration),
    ?assertEqual(ok, amqp_topo:queue_operation(
                       Queue, <<"t0">>, self(), NewGeneration, fun() -> ok end)),
    ?assert(amqp_topo:queue_exists(Queue)),
    ok = amqp_topo:delete_queue(Queue, <<"t0">>).

enqueue_topo_call(Topo, Request) ->
    Ref = make_ref(),
    Topo ! {'$gen_call', {self(), Ref}, Request},
    Ref.

await_topo_reply(Ref) ->
    receive
        {Ref, Reply} -> Reply
    after 1000 ->
        error({missing_topo_reply, Ref})
    end.

wait_topo_call(Topo, Matcher) ->
    wait_topo_call(Topo, Matcher, 1000).

wait_topo_call(Topo, _Matcher, Left) when Left =< 0 ->
    error({missing_topo_call, Topo, process_info(Topo, messages)});
wait_topo_call(Topo, Matcher, Left) ->
    case process_info(Topo, messages) of
        {messages, Messages} ->
            case lists:any(fun({'$gen_call', _, Request}) -> Matcher(Request);
                              (_) -> false
                           end, Messages) of
                true -> ok;
                false -> timer:sleep(1), wait_topo_call(Topo, Matcher, Left - 1)
            end;
        undefined ->
            error({topo_stopped, Topo})
    end.

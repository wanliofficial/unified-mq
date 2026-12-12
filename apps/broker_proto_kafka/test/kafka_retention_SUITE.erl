%% @doc Integration tests for `kafka_retention', the K-10 driver that closes
%% the two gaps the design names: a pure-Kafka partition is never reclaimed by
%% `wal_gc' (Kafka Fetch does not advance `committed'), and the K-08 index must
%% never find a segment gone beneath it. Both are exercised against a real
%% `broker_queue' partition and the real index, because the point is the
%% interaction, not the arithmetic.
-module(kafka_retention_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("broker_core/include/broker_message.hrl").

-export([all/0, init_per_suite/1, end_per_suite/1,
         init_per_testcase/2, end_per_testcase/2]).

-define(PARTITION, 0).
-define(TOPIC, <<"t">>).
-define(TENANT, <<"t1">>).

all() ->
    [time_retention_truncates_a_kafka_only_partition,
     a_subscription_cursor_pins_the_partition_and_releases_it,
     per_topic_retention_override_pins_and_releases_the_cut,
     the_wal_gc_hook_moves_the_index_base_before_deletion,
     hook_install_and_uninstall_are_symmetric].

%%%_* Fixtures -----------------------------------------------------------

init_per_suite(Config) ->
    _ = application:load(broker_storage),
    _ = application:load(broker_router),
    _ = application:load(broker_queue),
    _ = application:load(broker_subscription),
    Config.

end_per_suite(_Config) ->
    stop_all(),
    ok.

init_per_testcase(Case, Config) ->
    stop_all(),
    DataDir = filename:join([?config(priv_dir, Config), atom_to_list(Case),
                             "data"]),
    ok = application:set_env(broker_storage, backend, broker_storage_wal),
    ok = application:set_env(broker_storage, data_dir, DataDir),
    ok = application:set_env(broker_storage, wal,
                             #{require_durable_fs => false,
                               segment_max_records => 4}),
    ok = application:set_env(broker_queue, partitions, 1),
    ok = application:set_env(broker_router, partitions, 1),
    %% Subscription cursors persist under `broker_subscription's data dir, which
    %% defaults to `./data' -- shared across cases, so a cursor acked by one case
    %% would pin the partition in the next. Give each case its own dir.
    ok = application:set_env(broker_subscription, data_dir, DataDir),
    ok = application:set_env(broker_proto_kafka, retention_ms, 60000),
    ok = application:set_env(broker_proto_kafka, retention_enabled, true),
    %% The worker reads these at startup; set them before the app boots so the
    %% acks in the cursor-pinning case advance `committed' deterministically.
    ok = application:set_env(broker_subscription, cursor_flush_interval_ms, 0),
    ok = application:set_env(broker_subscription, cursor_max_regress, 0),
    {ok, _StartedStorage} = application:ensure_all_started(broker_storage),
    %% Partitions are created out of band before the queue boots (it recovers
    %% them and a missing one is a loud startup failure).
    ok = broker_queue:create_partition(?PARTITION),
    {ok, _StartedRouter} = application:ensure_all_started(broker_router),
    {ok, _StartedQueue} = application:ensure_all_started(broker_queue),
    {ok, _StartedSub} = application:ensure_all_started(broker_subscription),
    {ok, Index} = kafka_topic_index:start_link(),
    unlink(Index),
    {ok, Retention} = kafka_retention:start_link(),
    unlink(Retention),
    %% K-11: the sweep consults per-topic retention overrides from the registry.
    %% Start it with a temp state path so `per_topic_retention_override_...' can
    %% set one; other cases see no overrides and fall back to the global policy.
    {ok, Topics} = kafka_topics:start_link(
                     #{state_path => filename:join([DataDir, "topics_state"])}),
    unlink(Topics),
    ok = kafka_retention:install_hook(),
    [{data_dir, DataDir} | Config].

end_per_testcase(_Case, _Config) ->
    _ = kafka_retention:uninstall_hook(),
    stop_all(),
    ok.

stop_all() ->
    case whereis(kafka_retention) of
        undefined -> ok;
        PidR -> unlink(PidR), exit(PidR, shutdown)
    end,
    case whereis(kafka_topic_index) of
        undefined -> ok;
        PidI -> unlink(PidI), exit(PidI, shutdown)
    end,
    case whereis(kafka_topics) of
        undefined -> ok;
        PidT -> try gen_server:stop(PidT) catch _:_ -> ok end, ok
    end,
    _ = application:stop(broker_subscription),
    _ = application:stop(broker_queue),
    _ = application:stop(broker_router),
    _ = application:stop(broker_storage),
    _ = persistent_term:erase({broker_queue, router}),
    _ = persistent_term:erase({broker_queue, forward_timeout_ms}),
    _ = persistent_term:erase({broker_queue, replicator}),
    _ = persistent_term:erase({broker_queue, append_guard}),
    _ = persistent_term:erase({broker_subscription, owner}),
    cleanup_writers(),
    ok = application:set_env(broker_storage, backend, broker_storage_wal).

cleanup_writers() ->
    case whereis(broker_storage_wal_sup) of
        undefined ->
            ok;
        _Sup ->
            lists:foreach(
              fun({{wal_writer, _} = Id, _Child, _Type, _Modules}) ->
                      _ = supervisor:terminate_child(broker_storage_wal_sup, Id),
                      ok = supervisor:delete_child(broker_storage_wal_sup, Id);
                 (_) ->
                      ok
              end,
              supervisor:which_children(broker_storage_wal_sup))
    end.

%%%_* Cases --------------------------------------------------------------

%% A partition nothing else reads: `committed' stays 0, so without this driver
%% the log would grow forever. The time boundary cuts at the first fresh
%% record of every destination.
time_retention_truncates_a_kafka_only_partition(_Config) ->
    Now = erlang:system_time(millisecond),
    %% Six expired records, then four fresh ones, all one topic.
    [append(?TOPIC, Now - 120_000) || _ <- lists:seq(1, 6)],
    [append(?TOPIC, Now) || _ <- lists:seq(1, 4)],
    {ok, 10} = kafka_topic_index:count(?PARTITION, ?TOPIC),
    none = broker_subscription:min_cursor(?PARTITION),
    ok = kafka_retention:sweep(),
    %% Cut lands exactly on the first fresh record.
    {ok, 7} = broker_queue:log_start(?PARTITION),
    {ok, 6} = kafka_topic_index:logical_start(?PARTITION, ?TOPIC),
    {ok, 10, Entries} = kafka_topic_index:fetch(?PARTITION, ?TOPIC, ?TENANT,
                                                6, 1 bsl 20),
    ?assertEqual([6, 7, 8, 9], [K || {K, _} <- Entries]).

%% ADR-014 §14.1: a live subscription cursor pins the log, so the cut may not
%% pass `committed + 1' even though the time policy has long since expired the
%% records. Releasing the cursor is what lets the sweep move.
a_subscription_cursor_pins_the_partition_and_releases_it(_Config) ->
    Now = erlang:system_time(millisecond),
    {ok, SubRef} = broker_subscription:subscribe(<<"c">>, ?TOPIC, 1),
    [append(?TOPIC, Now - 120_000) || _ <- lists:seq(1, 4)],
    [append(?TOPIC, Now) || _ <- lists:seq(1, 4)],
    ok = kafka_retention:sweep(),
    %% The cursor sits at 1, so nothing may be deleted.
    {ok, 1} = broker_queue:log_start(?PARTITION),
    {ok, 0} = kafka_topic_index:logical_start(?PARTITION, ?TOPIC),
    %% The consumer catches up: the sweep may now move the base.
    [ok = broker_subscription:ack(SubRef, ?PARTITION, O, <<"c">>)
     || O <- lists:seq(1, 8)],
    %% Acks advance the cursor, not the storage `committed' watermark; the
    %% sweep is what raises `committed' to the cursor bound.
    {ok, _Committed, 9} = broker_queue:watermarks(?PARTITION),
    ok = kafka_retention:sweep(),
    %% The cursor is at 9, so everything below is deletable; the time boundary
    %% is at physical 5 (first fresh record), but the cursor ceiling is 9.
    %% The cut lands at the time boundary since it's lower.
    {ok, 5} = broker_queue:log_start(?PARTITION),
    {ok, 4} = kafka_topic_index:logical_start(?PARTITION, ?TOPIC).

%% K-11: a topic's own `retention.ms' (AlterConfigs) bounds the sweep for that
%% topic. A long override keeps an old record alive and pins the cut; clearing it
%% lets the same record expire. Destinations are `kafka/<topic>' so the sweep
%% looks up the override by topic name.
per_topic_retention_override_pins_and_releases_the_cut(_Config) ->
    Now = erlang:system_time(millisecond),
    B = <<"kafka/kb">>,
    A = <<"kafka/ka">>,
    %% The long-lived topic: one record 100 s old, still inside its 300 s window.
    {ok, _} = kafka_topics:register(<<"kb">>, #{retention_ms => 300_000}),
    %% Capture the physical offsets rather than assuming they start at 1: the WAL
    %% base is whatever this case's fresh data dir recovers, and other cases in
    %% the suite share the partition id.
    {ok, PhysB} = append(B, Now - 100_000),
    {ok, PhysA} = append(A, Now),
    ok = kafka_retention:sweep(),
    %% B's old record is fresh under its override, so it pins the cut at PhysB.
    {ok, PhysB} = broker_queue:log_start(?PARTITION),
    %% Clear the override: B falls back to the 60 s default, its record expires,
    %% and the cut moves to the first fresh record (PhysA).
    ok = kafka_topics:set_retention(<<"kb">>, undefined),
    ok = kafka_retention:sweep(),
    {ok, PhysA} = broker_queue:log_start(?PARTITION).

%% The other half of the invariant: `wal_gc' is allowed to delete on its own
%% schedule, but the hook moves the index base first, so the survivors never
%% shift. This is the path that used to break the K-08 index.
the_wal_gc_hook_moves_the_index_base_before_deletion(_Config) ->
    DataDir = ?config(data_dir, _Config),
    ok = application:set_env(broker_storage, data_dir, DataDir),
    ok = application:set_env(broker_storage, wal,
                             #{require_durable_fs => false,
                               segment_max_records => 4}),
    Now = erlang:system_time(millisecond),
    [append(?TOPIC, Now) || _ <- lists:seq(1, 9)],
    {ok, 9, _} = kafka_topic_index:fetch(?PARTITION, ?TOPIC, ?TENANT, 0,
                                         1 bsl 20),
    %% committed = 8 makes [1, 9) a deletable whole segment boundary; the
    %% byte limit forces the deletion.
    ok = broker_queue:advance_committed(?PARTITION, 8),
    ok = application:set_env(broker_storage, retention,
                             #{max_bytes => 1, max_age_ms => 0,
                               check_interval_ms => 0}),
    Parent = self(),
    Ref = make_ref(),
    ok = persistent_term:put({broker_storage, before_truncate},
                             fun(P, Before) ->
                                     Parent ! {Ref, P, Before},
                                     kafka_retention:before_delete(P, Before)
                             end),
    try
        ok = wal_gc:run(),
        receive {Ref, ?PARTITION, 9} -> ok
        after 1000 -> ct:fail(no_hook_call)
        end,
        {ok, 9} = broker_queue:log_start(?PARTITION),
        {ok, 8} = kafka_topic_index:logical_start(?PARTITION, ?TOPIC),
        {ok, 9, Entries} = kafka_topic_index:fetch(?PARTITION, ?TOPIC, ?TENANT,
                                                   8, 1 bsl 20),
        ?assertEqual([8], [K || {K, _} <- Entries])
    after
        persistent_term:erase({broker_storage, before_truncate}),
        ok = application:set_env(broker_storage, retention,
                                 #{max_bytes => 0, max_age_ms => 0,
                                   check_interval_ms => 0})
    end.

%% The hook is the safety net `wal_gc' consults before unlinking segments:
%% uninstall must leave no trace, install must produce a callable that routes
%% back to `before_delete/2'.
hook_install_and_uninstall_are_symmetric(_Config) ->
    ok = kafka_retention:uninstall_hook(),
    ?assertEqual(undefined,
                 persistent_term:get({broker_storage, before_truncate},
                                     undefined)),
    ok = kafka_retention:install_hook(),
    Fun = persistent_term:get({broker_storage, before_truncate}, undefined),
    ?assert(is_function(Fun, 2)).

%%%_* Helpers ------------------------------------------------------------

append(Destination, CreatedAt) ->
    Msg = #broker_message{message_id = message_id(),
                          tenant_id = ?TENANT,
                          destination = Destination,
                          partition_id = ?PARTITION,
                          payload = <<"x">>, payload_encoding = raw,
                          headers = #{}, proto_meta = #{},
                          persistence = durable, reliability = os_buffer,
                          created_at = CreatedAt, expires_at = undefined,
                          event = undefined},
    {ok, Offset} = broker_queue:append(?PARTITION, Msg, fsync),
    {ok, Offset}.

message_id() ->
    integer_to_binary(erlang:unique_integer([positive, monotonic])).

%% @doc `dlt376_publish': destination mapping, proto_meta and the real kernel
%% publish path (append + live dispatch).
-module(dlt376_publish_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("broker_core/include/broker_message.hrl").

all() -> [destination_is_address_hex,
          publish_appends_and_dispatches_to_a_live_subscriber,
          proto_meta_carries_parsed_header].

init_per_suite(Config) ->
    _ = application:load(broker_storage),
    _ = application:load(broker_router),
    _ = application:load(broker_queue),
    _ = application:load(broker_subscription),
    _ = application:load(broker_retain),
    _ = application:load(broker_event),
    _ = application:load(broker_security),
    _ = application:load(broker_proto_dlt376),
    Config.

end_per_suite(_) -> ok.

init_per_testcase(Case, Config0) ->
    stop_all(),
    DataDir = filename:join([?config(priv_dir, Config0), atom_to_list(Case), "data"]),
    ok = filelib:ensure_dir(filename:join([DataDir, "x"])),
    ok = application:set_env(broker_storage, backend, broker_storage_wal),
    ok = application:set_env(broker_storage, data_dir, DataDir),
    ok = application:set_env(broker_storage, wal, #{require_durable_fs => false}),
    ok = application:set_env(broker_queue, partitions, 1),
    ok = application:set_env(broker_router, partitions, 1),
    ok = application:set_env(broker_subscription, data_dir, DataDir),
    ok = application:set_env(broker_retain, data_dir, DataDir),
    ok = application:set_env(broker_security, users, []),
    ok = application:set_env(broker_security, acl, allow),
    ok = application:set_env(broker_security, default_tenant, <<"t0">>),
    ok = application:set_env(broker_proto_dlt376, tenant_id, undefined),
    ok = application:set_env(broker_proto_dlt376, destination_prefix, <<"dlt376">>),
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = create_partitions(),
    {ok, _} = application:ensure_all_started(broker_subscription),
    Config0.

end_per_testcase(_Case, _Config) -> stop_all(), ok.

stop_all() ->
    _ = application:stop(broker_subscription),
    _ = application:stop(broker_event),
    _ = application:stop(broker_security),
    _ = application:stop(broker_retain),
    _ = application:stop(broker_queue),
    _ = application:stop(broker_router),
    _ = application:stop(broker_storage),
    ok.

create_partitions() ->
    lists:foreach(
      fun(P) ->
              case broker_queue:create_partition(P) of
                  ok -> ok;
                  {error, {already_exists, P}} -> ok;
                  {error, Other} -> exit({create_partition, P, Other})
              end
      end, broker_queue:partition_ids()).

-define(SYNTH_A, <<16#68,16#28,16#00,16#28,16#00,16#68,16#41,
                  16#12,16#34,16#56,16#78,16#9A, 16#01,16#02,16#03,16#04,
                  16#F9,16#16>>).

packet() ->
    {ok, P, <<>>} = dlt376_codec:decode(?SYNTH_A),
    P.

destination_is_address_hex(_) ->
    ?assertEqual(<<"dlt376/123456789A">>, dlt376_publish:destination(packet())).

publish_appends_and_dispatches_to_a_live_subscriber(_) ->
    Dest = <<"dlt376/123456789A">>,
    ok = subscribe_live(Dest),
    ok = dlt376_publish:publish(packet()),
    receive
        {broker_deliver, _, _, _, {_, _, #broker_message{
            payload = Payload, destination = Dest, proto_meta = Meta}}} ->
            ?assertEqual(<<1,2,3,4>>, Payload),
            ?assertEqual(<<"dlt376">>, maps:get(client, Meta))
    after 3000 -> ct:fail(no_delivery)
    end.

subscribe_live(Destination) ->
    {ok, _} = broker_subscription:join(shared, Destination, <<"dlt376-live">>,
                                       Destination, 0, <<"t0">>,
                                       #{anchor => tail}),
    {ok, undefined} = broker_subscription:attach(<<"dlt376-live">>, self(), false),
    ok.

proto_meta_carries_parsed_header(_) ->
    Msg = dlt376_publish:message(packet()),
    Meta = Msg#broker_message.proto_meta,
    ?assertEqual(<<"dlt376">>, maps:get(client, Meta)),
    ?assertEqual(16#41, maps:get(control, Meta)),
    ?assertEqual(16#1234, maps:get(a1, Meta)),
    ?assertEqual(16#5678, maps:get(a2, Meta)),
    ?assertEqual(16#9A, maps:get(a3, Meta)),
    ?assertEqual(<<16#12,16#34,16#56,16#78,16#9A>>, maps:get(address, Meta)),
    ?assertEqual(1, maps:get(afn, Meta)),
    ?assertEqual(2, maps:get(seq, Meta)),
    ?assertEqual(10, maps:get(length, Meta)),
    ?assertEqual(0, maps:get(length_flags, Meta)),
    ?assertEqual(16#F9, maps:get(checksum, Meta)),
    ?assertEqual(binary, Msg#broker_message.payload_encoding),
    ?assertEqual(durable, Msg#broker_message.persistence).
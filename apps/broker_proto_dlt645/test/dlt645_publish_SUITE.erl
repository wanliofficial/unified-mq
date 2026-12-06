%% @doc `dlt645_publish': destination mapping, proto_meta and the real kernel
%% publish path (append + live dispatch).
-module(dlt645_publish_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("broker_core/include/broker_message.hrl").

all() -> [destination_is_bcd_address_hex,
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
    _ = application:load(broker_proto_dlt645),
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
    ok = application:set_env(broker_proto_dlt645, tenant_id, undefined),
    ok = application:set_env(broker_proto_dlt645, destination_prefix, <<"dlt645">>),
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

-define(READ_DATA, <<16#68,16#12,16#10,16#78,16#56,16#34,16#12,16#68,16#11,16#04,
                     16#33,16#33,16#33,16#33,16#E7,16#16>>).

packet() ->
    {ok, P, <<>>} = dlt645_codec:decode(?READ_DATA),
    P.

destination_is_bcd_address_hex(_) ->
    ?assertEqual(<<"dlt645/123456781012">>, dlt645_publish:destination(packet())).

publish_appends_and_dispatches_to_a_live_subscriber(_) ->
    Dest = <<"dlt645/123456781012">>,
    ok = subscribe_live(Dest),
    ok = dlt645_publish:publish(packet()),
    receive
        {broker_deliver, _, _, _, {_, _, #broker_message{
            payload = Payload, destination = Dest, proto_meta = Meta}}} ->
            ?assertEqual(<<0,0,0,0>>, Payload),
            ?assertEqual(<<"dlt645">>, maps:get(client, Meta))
    after 3000 -> ct:fail(no_delivery)
    end.

subscribe_live(Destination) ->
    {ok, _} = broker_subscription:join(shared, Destination, <<"dlt645-live">>,
                                       Destination, 0, <<"t0">>,
                                       #{anchor => tail}),
    {ok, undefined} = broker_subscription:attach(<<"dlt645-live">>, self(), false),
    ok.

proto_meta_carries_parsed_header(_) ->
    Msg = dlt645_publish:message(packet()),
    Meta = Msg#broker_message.proto_meta,
    ?assertEqual(<<"dlt645">>, maps:get(client, Meta)),
    ?assertEqual(<<16#12,16#10,16#78,16#56,16#34,16#12>>, maps:get(addr, Meta)),
    ?assertEqual(<<16#12,16#34,16#56,16#78,16#10,16#12>>, maps:get(addr_bcd, Meta)),
    ?assertEqual(16#11, maps:get(control, Meta)),
    ?assertEqual(16#11, maps:get(func_code, Meta)),
    ?assertEqual(false, maps:get(is_response, Meta)),
    ?assertEqual(false, maps:get(abnormal, Meta)),
    ?assertEqual(4, maps:get(data_len, Meta)),
    ?assertEqual(16#E7, maps:get(checksum, Meta)),
    ?assertEqual(0, maps:get(preamble_len, Meta)),
    ?assertEqual(binary, Msg#broker_message.payload_encoding),
    ?assertEqual(durable, Msg#broker_message.persistence).
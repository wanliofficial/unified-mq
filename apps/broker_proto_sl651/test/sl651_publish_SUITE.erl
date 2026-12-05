%% @doc `sl651_publish': destination mapping, proto_meta and the real kernel
%% publish path (append + live dispatch).
-module(sl651_publish_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("broker_core/include/broker_message.hrl").

all() -> [destination_is_station_and_function,
          publish_appends_and_dispatches_to_a_live_subscriber,
          proto_meta_carries_parsed_header_not_password].

init_per_suite(Config) ->
    _ = application:load(broker_storage),
    _ = application:load(broker_router),
    _ = application:load(broker_queue),
    _ = application:load(broker_subscription),
    _ = application:load(broker_retain),
    _ = application:load(broker_event),
    _ = application:load(broker_security),
    _ = application:load(broker_proto_sl651),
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
    ok = application:set_env(broker_proto_sl651, tenant_id, undefined),
    ok = application:set_env(broker_proto_sl651, destination_prefix, <<"sl651">>),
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

frame() ->
    #{mode => hex, central => <<1>>,
      station => <<16#30,16#31,16#32,16#33,16#34>>,
      password => <<16#DE,16#AD>>, function => 16#32, direction => up,
      body => <<1,2,3>>, transmission => m1_m2_m4, packet => undefined,
      end_of_text => etx, crc => 0}.

destination_is_station_and_function(_) ->
    ?assertEqual(<<"sl651/3031323334/32">>,
                 sl651_publish:destination(frame())).

publish_appends_and_dispatches_to_a_live_subscriber(_) ->
    ok = subscribe_live(<<"sl651/3031323334/32">>),
    ok = sl651_publish:publish(frame()),
    receive
        {broker_deliver, _, _, _, {_, _, #broker_message{payload = <<1,2,3>>,
            destination = <<"sl651/3031323334/32">>, proto_meta = Meta}}} ->
            ?assertEqual(<<"sl651">>, maps:get(client, Meta)),
            ?assertNot(maps:is_key(password, Meta))
    after 3000 -> ct:fail(no_delivery)
    end.

%% Same as coap_resource_SUITE: join(shared)+attach, then the kernel delivers
%% `{broker_deliver, ClientId, QoS, Refs, {Partition, Offset, Msg}}'.
subscribe_live(Destination) ->
    {ok, _} = broker_subscription:join(shared, Destination, <<"sl651-live">>,
                                       Destination, 0, <<"t0">>,
                                       #{anchor => tail}),
    {ok, undefined} = broker_subscription:attach(<<"sl651-live">>, self(), false),
    ok.

proto_meta_carries_parsed_header_not_password(_) ->
    Msg = sl651_publish:message(frame()),
    Meta = Msg#broker_message.proto_meta,
    ?assertEqual(<<"sl651">>, maps:get(client, Meta)),
    ?assertEqual(<<16#30,16#31,16#32,16#33,16#34>>, maps:get(station, Meta)),
    ?assertEqual(16#32, maps:get(function, Meta)),
    ?assertEqual(up, maps:get(direction, Meta)),
    ?assertEqual(etx, maps:get(end_of_text, Meta)),
    ?assertNot(maps:is_key(password, Meta)),
    ?assertEqual(binary, Msg#broker_message.payload_encoding),
    ?assertEqual(durable, Msg#broker_message.persistence).
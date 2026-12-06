%% @doc `hj212_publish': destination mapping, proto_meta and the real kernel
%% publish path (append + live dispatch).
-module(hj212_publish_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("broker_core/include/broker_message.hrl").

all() -> [destination_is_mn_and_cn,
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
    _ = application:load(broker_proto_hj212),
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
    ok = application:set_env(broker_proto_hj212, tenant_id, undefined),
    ok = application:set_env(broker_proto_hj212, destination_prefix, <<"hj212">>),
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

-define(UPLOAD, <<"##0141QN=20240101123045123;ST=32;CN=2011;PW=123456;"
                  "MN=010000A8900016F000169DC0;Flag=5;CP=&&DataTime=20240101123045;"
                  "a21001-Rtd=25.40,a21001-Flag=N&&101F\r\n">>).

packet() ->
    {ok, P, <<>>} = hj212_codec:decode(?UPLOAD),
    P.

destination_is_mn_and_cn(_) ->
    ?assertEqual(<<"hj212/010000A8900016F000169DC0/2011">>,
                 hj212_publish:destination(packet())).

publish_appends_and_dispatches_to_a_live_subscriber(_) ->
    Dest = <<"hj212/010000A8900016F000169DC0/2011">>,
    ok = subscribe_live(Dest),
    ok = hj212_publish:publish(packet()),
    receive
        {broker_deliver, _, _, _, {_, _, #broker_message{
            payload = Payload, destination = Dest, proto_meta = Meta}}} ->
            ?assertMatch(<<"QN=20240101123045123;ST=32;CN=2011;PW=123456;",
                           _/binary>>, Payload),
            ?assertEqual(<<"hj212">>, maps:get(client, Meta)),
            ?assertNot(maps:is_key(pw, Meta))
    after 3000 -> ct:fail(no_delivery)
    end.

subscribe_live(Destination) ->
    {ok, _} = broker_subscription:join(shared, Destination, <<"hj212-live">>,
                                       Destination, 0, <<"t0">>,
                                       #{anchor => tail}),
    {ok, undefined} = broker_subscription:attach(<<"hj212-live">>, self(), false),
    ok.

proto_meta_carries_parsed_header_not_password(_) ->
    Msg = hj212_publish:message(packet()),
    Meta = Msg#broker_message.proto_meta,
    ?assertEqual(<<"hj212">>, maps:get(client, Meta)),
    ?assertEqual(<<"20240101123045123">>, maps:get(qn, Meta)),
    ?assertEqual(<<"32">>, maps:get(st, Meta)),
    ?assertEqual(<<"2011">>, maps:get(cn, Meta)),
    ?assertEqual(<<"010000A8900016F000169DC0">>, maps:get(mn, Meta)),
    ?assertEqual(5, maps:get(flag, Meta)),
    ?assertEqual(#{a => true, d => false, v0 => true, version => 2017},
                 maps:get(flags, Meta)),
    ?assertEqual(<<"20240101123045">>, maps:get(data_time, Meta)),
    ?assertNot(maps:is_key(pw, Meta)),
    ?assertEqual(binary, Msg#broker_message.payload_encoding),
    ?assertEqual(durable, Msg#broker_message.persistence).
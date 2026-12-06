%% @doc `jt808_publish': destination mapping, proto_meta and the real kernel
%% publish path (append + live dispatch).
-module(jt808_publish_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("broker_core/include/broker_message.hrl").

all() -> [destination_is_phone_and_msg_id,
          publish_appends_and_dispatches_to_a_live_subscriber,
          proto_meta_carries_parsed_header,
          reassembled_packet_meta_flags].

init_per_suite(Config) ->
    _ = application:load(broker_storage),
    _ = application:load(broker_router),
    _ = application:load(broker_queue),
    _ = application:load(broker_subscription),
    _ = application:load(broker_retain),
    _ = application:load(broker_event),
    _ = application:load(broker_security),
    _ = application:load(broker_proto_jt808),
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
    ok = application:set_env(broker_proto_jt808, tenant_id, undefined),
    ok = application:set_env(broker_proto_jt808, destination_prefix, <<"jt808">>),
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

-define(LOC2013, <<16#7E,16#02,16#00,16#00,16#0E,16#01,16#39,16#12,16#34,16#56,16#78,
                   16#00,16#01,
                   0,0,0,0,0,0,0,0,0,0,0,0,0,0,16#3D,16#7E>>).

packet() ->
    {ok, P, <<>>} = jt808_codec:decode(?LOC2013),
    P.

destination_is_phone_and_msg_id(_) ->
    ?assertEqual(<<"jt808/013912345678/0200">>, jt808_publish:destination(packet())).

publish_appends_and_dispatches_to_a_live_subscriber(_) ->
    Dest = <<"jt808/013912345678/0200">>,
    ok = subscribe_live(Dest),
    ok = jt808_publish:publish(packet()),
    receive
        {broker_deliver, _, _, _, {_, _, #broker_message{
            payload = Payload, destination = Dest, proto_meta = Meta}}} ->
            ?assertEqual(binary:copy(<<0>>, 14), Payload),
            ?assertEqual(<<"jt808">>, maps:get(client, Meta))
    after 3000 -> ct:fail(no_delivery)
    end.

subscribe_live(Destination) ->
    {ok, _} = broker_subscription:join(shared, Destination, <<"jt808-live">>,
                                       Destination, 0, <<"t0">>,
                                       #{anchor => tail}),
    {ok, undefined} = broker_subscription:attach(<<"jt808-live">>, self(), false),
    ok.

proto_meta_carries_parsed_header(_) ->
    Msg = jt808_publish:message(packet()),
    Meta = Msg#broker_message.proto_meta,
    ?assertEqual(<<"jt808">>, maps:get(client, Meta)),
    ?assertEqual(<<16#01,16#39,16#12,16#34,16#56,16#78>>, maps:get(phone, Meta)),
    ?assertEqual(<<"013912345678">>, maps:get(phone_hex, Meta)),
    ?assertEqual(16#0200, maps:get(msg_id, Meta)),
    ?assertEqual(<<"location_report">>, maps:get(msg_id_name, Meta)),
    ?assertEqual(false, maps:get(version2019, Meta)),
    ?assertEqual(1, maps:get(seq, Meta)),
    ?assertEqual(false, maps:get(has_pkg, Meta)),
    ?assertEqual(14, maps:get(body_len, Meta)),
    ?assertEqual(16#3D, maps:get(checksum, Meta)),
    ?assertEqual(false, maps:get(reassembled, Meta)),
    ?assertEqual(binary, Msg#broker_message.payload_encoding),
    ?assertEqual(durable, Msg#broker_message.persistence).

reassembled_packet_meta_flags(_) ->
    Logical = #{version2019 => false, msg_id => 16#0200,
                body_attr => <<16#00, 16#0E>>,
                phone => <<16#01,16#39,16#12,16#34,16#56,16#78>>,
                seq => 1, rsa => false, has_pkg => false,
                body => binary:copy(<<0>>, 14), body_len => 14,
                checksum => undefined, reassembled => true, pkg_pieces => 2},
    Meta = (jt808_publish:message(Logical))#broker_message.proto_meta,
    ?assertEqual(true, maps:get(reassembled, Meta)),
    ?assertEqual(2, maps:get(pkg_pieces, Meta)),
    ?assertEqual(undefined, maps:get(pkg_total, Meta)).
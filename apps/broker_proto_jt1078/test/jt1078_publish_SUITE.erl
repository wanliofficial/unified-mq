%% @doc `jt1078_publish': destination mapping, proto_meta and the real kernel
%% publish path (append + live dispatch).
-module(jt1078_publish_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("broker_core/include/broker_message.hrl").

all() -> [destination_is_sim_and_channel,
          publish_appends_and_dispatches_to_a_live_subscriber,
          proto_meta_carries_parsed_header,
          split_blob_meta_flags].

init_per_suite(Config) ->
    _ = application:load(broker_storage),
    _ = application:load(broker_router),
    _ = application:load(broker_queue),
    _ = application:load(broker_subscription),
    _ = application:load(broker_retain),
    _ = application:load(broker_event),
    _ = application:load(broker_security),
    _ = application:load(broker_proto_jt1078),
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
    ok = application:set_env(broker_proto_jt1078, tenant_id, undefined),
    ok = application:set_env(broker_proto_jt1078, destination_prefix, <<"jt1078">>),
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

h(S) -> binary:decode_hex(list_to_binary(S)).

-define(VIDEO_P, "3031636481E20001011234567810011000000000000003E8028000280005000001AABB").

blob() ->
    {ok, Packet, <<>>} = jt1078_codec:decode(h(?VIDEO_P)),
    {emit, B, _} = jt1078_aggregate:add(Packet, jt1078_aggregate:new(1000, 8)),
    B.

destination_is_sim_and_channel(_) ->
    ?assertEqual(<<"jt1078/011234567810/01">>, jt1078_publish:destination(blob())).

publish_appends_and_dispatches_to_a_live_subscriber(_) ->
    Dest = <<"jt1078/011234567810/01">>,
    ok = subscribe_live(Dest),
    ok = jt1078_publish:publish(blob()),
    receive
        {broker_deliver, _, _, _, {_, _, #broker_message{
            payload = Payload, destination = Dest, proto_meta = Meta}}} ->
            ?assertEqual(<<0,0,1,16#AA,16#BB>>, Payload),
            ?assertEqual(<<"jt1078">>, maps:get(client, Meta))
    after 3000 -> ct:fail(no_delivery)
    end.

subscribe_live(Destination) ->
    {ok, _} = broker_subscription:join(shared, Destination, <<"jt1078-live">>,
                                       Destination, 0, <<"t0">>,
                                       #{anchor => tail}),
    {ok, undefined} = broker_subscription:attach(<<"jt1078-live">>, self(), false),
    ok.

proto_meta_carries_parsed_header(_) ->
    Msg = jt1078_publish:message(blob()),
    Meta = Msg#broker_message.proto_meta,
    ?assertEqual(<<"jt1078">>, maps:get(client, Meta)),
    ?assertEqual(<<16#01,16#12,16#34,16#56,16#78,16#10>>, maps:get(sim, Meta)),
    ?assertEqual(<<"011234567810">>, maps:get(sim_hex, Meta)),
    ?assertEqual(1, maps:get(channel, Meta)),
    ?assertEqual(98, maps:get(payload_type, Meta)),
    ?assertEqual(<<"h264">>, maps:get(payload_type_name, Meta)),
    ?assertEqual(1, maps:get(data_type, Meta)),
    ?assertEqual(<<"video_p_frame">>, maps:get(data_type_name, Meta)),
    ?assertEqual(98, maps:get(stream_type, Meta)),
    ?assertEqual(1, maps:get(sn_first, Meta)),
    ?assertEqual(1, maps:get(sn_last, Meta)),
    ?assertEqual(1, maps:get(packet_count, Meta)),
    ?assertEqual(5, maps:get(bytes, Meta)),
    ?assertEqual(false, maps:get(truncated, Meta)),
    ?assertEqual(true, maps:get(frame_boundary, Meta)),
    ?assertEqual(1000, maps:get(timestamp, Meta)),
    ?assertEqual(640, maps:get(last_iframe_interval, Meta)),
    ?assertEqual(40, maps:get(last_frame_interval, Meta)),
    ?assertEqual(binary, Msg#broker_message.payload_encoding),
    ?assertEqual(durable, Msg#broker_message.persistence).

split_blob_meta_flags(_) ->
    Blob = #{sim => <<16#01,16#23,16#45,16#67,16#89,16#01>>,
             sim_hex => <<"012345678901">>, channel => 2,
             payload_type => 98, data_type => 0,
             sn_first => 11, sn_last => 13, packet_count => 3, bytes => 9,
             truncated => false, frame_boundary => true, timestamp => 2000,
             last_iframe_interval => 0, last_frame_interval => 0,
             body => <<0,0,0,1,1,1,2,2,2,3,3,3>>},
    Msg = jt1078_publish:message(Blob),
    Meta = Msg#broker_message.proto_meta,
    ?assertEqual(<<"012345678901">>, maps:get(sim_hex, Meta)),
    ?assertEqual(2, maps:get(channel, Meta)),
    ?assertEqual(3, maps:get(packet_count, Meta)),
    ?assertEqual(11, maps:get(sn_first, Meta)),
    ?assertEqual(13, maps:get(sn_last, Meta)),
    ?assertEqual(<<"video_i_frame">>, maps:get(data_type_name, Meta)),
    ?assertEqual(<<"jt1078/012345678901/02">>,
                 Msg#broker_message.destination).
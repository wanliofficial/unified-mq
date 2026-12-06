%% @doc JT/T 1078 media front end over a real listener, with the real broker
%% kernel.
%%
%% Every case drives the path a vehicle terminal will: raw media bytes over
%% `gen_tcp'. The listener binds `port => 0' -- a fixed port is a deployment
%% choice, never a test fixture. This front end sends no reply; a case never
%% waits for one.
-module(jt1078_listener_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("broker_core/include/broker_message.hrl").

all() -> [single_frame_is_published,
          two_frames_in_one_send_are_both_published,
          split_frame_is_published_as_one_blob,
          half_frame_is_flushed_on_close,
          idle_timeout_closes_the_socket].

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
    ok = application:set_env(broker_security, require_auth, []),
    ok = application:set_env(broker_proto_jt1078, enabled, true),
    ok = application:set_env(broker_proto_jt1078, idle_timeout_ms, 1000),
    ok = application:set_env(broker_proto_jt1078, listeners, []),
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = create_partitions(),
    {ok, _} = application:ensure_all_started(broker_proto_jt1078, temporary),
    Config0.

end_per_testcase(_Case, _Config) -> stop_all(), ok.

stop_all() ->
    _ = application:stop(broker_proto_jt1078),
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

start_listener() ->
    Port = free_port(),
    _ = application:stop(broker_proto_jt1078),
    ok = application:set_env(broker_proto_jt1078, listeners,
                             [#{port => Port, ref => {jt1078, ct}}]),
    ok = application:start(broker_proto_jt1078),
    Port.

free_port() ->
    {ok, S} = gen_tcp:listen(0, [{reuseaddr, true}]),
    {ok, P} = inet:port(S),
    ok = gen_tcp:close(S),
    P.

connect(Port) ->
    {ok, S} = gen_tcp:connect({127,0,0,1}, Port, [binary, {active, false}]),
    S.

subscribe_live(Destination) ->
    {ok, _} = broker_subscription:join(shared, Destination, <<"jt1078-live">>,
                                       Destination, 0, <<"t0">>,
                                       #{anchor => tail}),
    {ok, undefined} = broker_subscription:attach(<<"jt1078-live">>, self(), false),
    ok.

h(S) -> binary:decode_hex(list_to_binary(S)).

-define(VIDEO_P, "3031636481E20001011234567810011000000000000003E8028000280005000001AABB").
-define(SPLIT_I1, "303163648162000B012345678901020100000000000007D0000000000006000000010101").
-define(SPLIT_I2, "303163648162000C012345678901020200000000000007D0000000000003020202").
-define(SPLIT_I3, "3031636481E2000D012345678901020300000000000007D0000000000003030303").
-define(VIDEO_DEST, <<"jt1078/011234567810/01">>).
-define(SPLIT_DEST, <<"jt1078/012345678901/02">>).
-define(VIDEO_BODY, <<0,0,1,16#AA,16#BB>>).
-define(SPLIT_BODY, <<0,0,0,1,1,1,2,2,2,3,3,3>>).

single_frame_is_published(_) ->
    Port = start_listener(),
    ok = subscribe_live(?VIDEO_DEST),
    S = connect(Port),
    ok = gen_tcp:send(S, h(?VIDEO_P)),
    receive
        {broker_deliver, _, _, _, {_, _, #broker_message{payload = Payload,
                                                         destination = ?VIDEO_DEST}}} ->
            ?assertEqual(?VIDEO_BODY, Payload)
    after 3000 -> ct:fail(no_delivery)
    end,
    gen_tcp:close(S).

two_frames_in_one_send_are_both_published(_) ->
    Port = start_listener(),
    ok = subscribe_live(?VIDEO_DEST),
    S = connect(Port),
    ok = gen_tcp:send(S, <<(h(?VIDEO_P))/binary, (h(?VIDEO_P))/binary>>),
    ok = expect_n(2, ?VIDEO_BODY),
    gen_tcp:close(S).

split_frame_is_published_as_one_blob(_) ->
    Port = start_listener(),
    ok = subscribe_live(?SPLIT_DEST),
    S = connect(Port),
    ok = gen_tcp:send(S, h(?SPLIT_I1)),
    ok = gen_tcp:send(S, h(?SPLIT_I2)),
    ok = gen_tcp:send(S, h(?SPLIT_I3)),
    receive
        {broker_deliver, _, _, _, {_, _, #broker_message{payload = Payload,
                                                         proto_meta = Meta}}} ->
            ?assertEqual(?SPLIT_BODY, Payload),
            ?assertEqual(3, maps:get(packet_count, Meta)),
            ?assertEqual(true, maps:get(frame_boundary, Meta)),
            ?assertEqual(11, maps:get(sn_first, Meta)),
            ?assertEqual(13, maps:get(sn_last, Meta))
    after 3000 -> ct:fail(no_delivery)
    end,
    gen_tcp:close(S).

half_frame_is_flushed_on_close(_) ->
    Port = start_listener(),
    ok = subscribe_live(?SPLIT_DEST),
    S = connect(Port),
    ok = gen_tcp:send(S, h(?SPLIT_I1)),
    ok = gen_tcp:close(S),
    receive
        {broker_deliver, _, _, _, {_, _, #broker_message{payload = Payload,
                                                         proto_meta = Meta}}} ->
            ?assertEqual(<<0,0,0,1,1,1>>, Payload),
            ?assertEqual(false, maps:get(frame_boundary, Meta)),
            ?assertEqual(1, maps:get(packet_count, Meta))
    after 3000 -> ct:fail(no_delivery)
    end.

idle_timeout_closes_the_socket(_) ->
    Port = start_listener(),
    S = connect(Port),
    ?assertEqual({error, closed}, gen_tcp:recv(S, 0, 3000)).

expect_n(0, _Body) -> ok;
expect_n(N, Body) when N > 0 ->
    receive
        {broker_deliver, _, _, _, {_, _, #broker_message{payload = Body}}} ->
            expect_n(N - 1, Body)
    after 3000 -> ct:fail(no_delivery)
    end.
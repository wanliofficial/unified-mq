%% @doc JT/T 808 front end over a real listener, with the real broker kernel.
%%
%% Every case drives the path a vehicle terminal will: binary bytes over
%% `gen_tcp'. The listener binds `port => 0' -- a fixed port is a deployment
%% choice, never a test fixture. This front end sends no reply (ADR-043 D5); a
%% case therefore never waits for one.
-module(jt808_listener_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("broker_core/include/broker_message.hrl").

all() -> [single_frame_is_published,
          two_frames_in_one_send_are_both_published,
          split_frames_are_reassembled,
          bad_checksum_then_good_frame_is_published,
          idle_timeout_closes_the_socket].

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
    ok = application:set_env(broker_security, require_auth, []),
    ok = application:set_env(broker_proto_jt808, enabled, true),
    ok = application:set_env(broker_proto_jt808, idle_timeout_ms, 1000),
    ok = application:set_env(broker_proto_jt808, listeners, []),
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = create_partitions(),
    {ok, _} = application:ensure_all_started(broker_proto_jt808, temporary),
    Config0.

end_per_testcase(_Case, _Config) -> stop_all(), ok.

stop_all() ->
    _ = application:stop(broker_proto_jt808),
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
    _ = application:stop(broker_proto_jt808),
    ok = application:set_env(broker_proto_jt808, listeners,
                             [#{port => Port, ref => {jt808, ct}}]),
    ok = application:start(broker_proto_jt808),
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
    {ok, _} = broker_subscription:join(shared, Destination, <<"jt808-live">>,
                                       Destination, 0, <<"t0">>,
                                       #{anchor => tail}),
    {ok, undefined} = broker_subscription:attach(<<"jt808-live">>, self(), false),
    ok.

-define(LOC2013, <<16#7E,16#02,16#00,16#00,16#0E,16#01,16#39,16#12,16#34,16#56,16#78,
                   16#00,16#01,
                   0,0,0,0,0,0,0,0,0,0,0,0,0,0,16#3D,16#7E>>).
-define(SPLIT_A, <<16#7E,16#02,16#00,16#20,16#07,16#01,16#39,16#12,16#34,16#56,16#78,
                   16#00,16#01,16#00,16#02,16#00,16#01,
                   0,0,0,0,0,0,0,16#17,16#7E>>).
-define(SPLIT_B, <<16#7E,16#02,16#00,16#20,16#07,16#01,16#39,16#12,16#34,16#56,16#78,
                   16#00,16#01,16#00,16#02,16#00,16#02,
                   0,0,0,0,0,0,0,16#14,16#7E>>).
-define(DEST, <<"jt808/013912345678/0200">>).

single_frame_is_published(_) ->
    Port = start_listener(),
    ok = subscribe_live(?DEST),
    S = connect(Port),
    ok = gen_tcp:send(S, ?LOC2013),
    receive
        {broker_deliver, _, _, _, {_, _, #broker_message{payload = Payload,
                                                         destination = ?DEST}}} ->
            ?assertEqual(binary:copy(<<0>>, 14), Payload)
    after 3000 -> ct:fail(no_delivery)
    end,
    gen_tcp:close(S).

two_frames_in_one_send_are_both_published(_) ->
    Port = start_listener(),
    ok = subscribe_live(?DEST),
    S = connect(Port),
    ok = gen_tcp:send(S, <<?LOC2013/binary, ?LOC2013/binary>>),
    ok = expect_n(2),
    gen_tcp:close(S).

split_frames_are_reassembled(_) ->
    Port = start_listener(),
    ok = subscribe_live(?DEST),
    S = connect(Port),
    ok = gen_tcp:send(S, ?SPLIT_A),
    ok = gen_tcp:send(S, ?SPLIT_B),
    receive
        {broker_deliver, _, _, _, {_, _, #broker_message{payload = Payload,
                                                         proto_meta = Meta}}} ->
            ?assertEqual(binary:copy(<<0>>, 14), Payload),
            ?assertEqual(true, maps:get(reassembled, Meta)),
            ?assertEqual(2, maps:get(pkg_pieces, Meta))
    after 3000 -> ct:fail(no_delivery)
    end,
    gen_tcp:close(S).

bad_checksum_then_good_frame_is_published(_) ->
    Port = start_listener(),
    ok = subscribe_live(?DEST),
    S = connect(Port),
    N = byte_size(?LOC2013),
    <<Head:(N-2)/binary, _Cs, 16#7E>> = ?LOC2013,
    ok = gen_tcp:send(S, <<Head/binary, 16#00, 16#7E>>),
    ok = gen_tcp:send(S, ?LOC2013),
    receive
        {broker_deliver, _, _, _, {_, _, #broker_message{payload = Payload}}} ->
            ?assertEqual(binary:copy(<<0>>, 14), Payload)
    after 3000 -> ct:fail(no_delivery)
    end,
    gen_tcp:close(S).

idle_timeout_closes_the_socket(_) ->
    Port = start_listener(),
    S = connect(Port),
    ok = gen_tcp:send(S, <<>>),
    ?assertEqual({error, closed}, gen_tcp:recv(S, 0, 3000)).

expect_n(0) -> ok;
expect_n(N) when N > 0 ->
    receive
        {broker_deliver, _, _, _, {_, _, #broker_message{payload = <<0,0,0,0,0,0,0,0,0,0,0,0,0,0>>}}} ->
            expect_n(N - 1)
    after 3000 -> ct:fail(no_delivery)
    end.
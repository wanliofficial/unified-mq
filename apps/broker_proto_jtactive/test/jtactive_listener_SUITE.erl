%% @doc JT/T active-safety attachment front end over a real listener, with the
%% real broker kernel. Binary bytes over `gen_tcp'; the listener binds
%% `port => 0'. No reply is sent (ADR-048), so no case waits for one.
-module(jtactive_listener_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("broker_core/include/broker_message.hrl").

all() -> [single_chunk_is_published,
          two_chunks_in_one_send_are_both_published,
          split_chunk_is_published_once_complete,
          bad_frame_then_good_chunk_is_published,
          offset_and_length_metadata_are_published,
          idle_timeout_closes_the_socket].

init_per_suite(Config) ->
    _ = application:load(broker_storage),
    _ = application:load(broker_router),
    _ = application:load(broker_queue),
    _ = application:load(broker_subscription),
    _ = application:load(broker_retain),
    _ = application:load(broker_event),
    _ = application:load(broker_security),
    _ = application:load(broker_proto_jtactive),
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
    ok = application:set_env(broker_proto_jtactive, enabled, true),
    ok = application:set_env(broker_proto_jtactive, idle_timeout_ms, 1000),
    ok = application:set_env(broker_proto_jtactive, listeners, []),
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = create_partitions(),
    {ok, _} = application:ensure_all_started(broker_proto_jtactive, temporary),
    Config0.

end_per_testcase(_Case, _Config) -> stop_all(), ok.

stop_all() ->
    _ = application:stop(broker_proto_jtactive),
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
    _ = application:stop(broker_proto_jtactive),
    ok = application:set_env(broker_proto_jtactive, listeners,
                             [#{port => Port, ref => {jtactive, ct}}]),
    ok = application:start(broker_proto_jtactive),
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
    {ok, _} = broker_subscription:join(shared, Destination, <<"jtactive-live">>,
                                       Destination, 0, <<"t0">>,
                                       #{anchor => tail}),
    {ok, undefined} = broker_subscription:attach(<<"jtactive-live">>, self(), false),
    ok.

-define(DEST, <<"jtactive/alarm.xlsx">>).

chunk(Offset, Body) ->
    jtactive_codec:encode(#{file_name => <<"alarm.xlsx">>,
                            offset => Offset,
                            body => Body}).

single_chunk_is_published(_) ->
    Port = start_listener(),
    ok = subscribe_live(?DEST),
    S = connect(Port),
    Frame = chunk(0, <<1,2,3,4,5>>),
    ok = gen_tcp:send(S, Frame),
    ok = expect_n(1),
    gen_tcp:close(S).

two_chunks_in_one_send_are_both_published(_) ->
    Port = start_listener(),
    ok = subscribe_live(?DEST),
    S = connect(Port),
    ok = gen_tcp:send(S, <<(chunk(0, <<"aa">>))/binary, (chunk(2, <<"bb">>))/binary>>),
    ok = expect_n(2),
    gen_tcp:close(S).

split_chunk_is_published_once_complete(_) ->
    Port = start_listener(),
    ok = subscribe_live(?DEST),
    S = connect(Port),
    Frame = chunk(0, <<"split">>),
    N = byte_size(Frame),
    ok = gen_tcp:send(S, binary:part(Frame, 0, N div 2)),
    ok = gen_tcp:send(S, binary:part(Frame, N div 2, N - N div 2)),
    ok = expect_n(1),
    gen_tcp:close(S).

bad_frame_then_good_chunk_is_published(_) ->
    Port = start_listener(),
    ok = subscribe_live(?DEST),
    S = connect(Port),
    Good = chunk(0, <<"good">>),
    Bad = <<16#30,16#31,16#63,16#64, (binary:copy(<<0>>, 54))/binary,
            16#FF,16#FF,16#FF,16#FF>>,
    ok = gen_tcp:send(S, <<Bad/binary, Good/binary>>),
    ok = expect_n(1),
    gen_tcp:close(S).

offset_and_length_metadata_are_published(_) ->
    Port = start_listener(),
    ok = subscribe_live(?DEST),
    S = connect(Port),
    Body = <<"chunk-body">>,
    ok = gen_tcp:send(S, chunk(42, Body)),
    receive
        {broker_deliver, _, _, _, {_, _, #broker_message{payload = Payload,
                                                         proto_meta = Meta}}} ->
            ?assertEqual(Body, Payload),
            ?assertEqual(42, maps:get(offset, Meta)),
            ?assertEqual(byte_size(Body), maps:get(length, Meta)),
            ?assertEqual(<<"alarm.xlsx">>, maps:get(file_name, Meta))
    after 3000 -> ct:fail(no_delivery)
    end,
    gen_tcp:close(S).

idle_timeout_closes_the_socket(_) ->
    Port = start_listener(),
    S = connect(Port),
    ok = gen_tcp:send(S, chunk(0, <<"x">>)),
    {error, closed} = gen_tcp:recv(S, 0, 3000).

expect_n(0) -> ok;
expect_n(N) ->
    receive
        {broker_deliver, _, _, _, _} -> expect_n(N - 1)
    after 3000 -> ct:fail({missing_deliveries, N})
    end.

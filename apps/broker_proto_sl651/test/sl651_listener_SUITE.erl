%% @doc SL651 front end over a real listener, with the real broker kernel.
%%
%% Every case drives the same path a hydrological station will: raw bytes over
%% `gen_tcp'. The listener binds `port => 0' -- the fixed 5000 is a deployment
%% choice, never a test fixture (and is not ours to occupy).
%%
%% The fixture starts the storage stack in a private temp dir, creates the
%% partitions, then starts the front end so `broker_queue' boots its workers
%% against handles that already exist.
-module(sl651_listener_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("broker_core/include/broker_message.hrl").

all() -> [single_report_is_published_and_confirmed,
          m3_two_packets_reassemble_and_confirm,
          bad_crc_is_dropped_and_connection_stays,
          ascii_report_is_published,
          idle_timeout_closes_the_socket].

init_per_suite(Config) ->
    %% Load every kernel app up front so per-case `set_env' overrides the
    %% loaded (app.src default) environment instead of being overwritten when
    %% `ensure_all_started' later loads the .app file.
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
    ok = application:set_env(broker_security, require_auth, []),
    ok = application:set_env(broker_proto_sl651, enabled, true),
    ok = application:set_env(broker_proto_sl651, confirm_uplink, true),
    ok = application:set_env(broker_proto_sl651, idle_timeout_ms, 1000),
    ok = application:set_env(broker_proto_sl651, listeners, []),
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = create_partitions(),
    {ok, _} = application:ensure_all_started(broker_proto_sl651, temporary),
    Config0.

end_per_testcase(_Case, _Config) -> stop_all(), ok.

stop_all() ->
    _ = application:stop(broker_proto_sl651),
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
    _ = application:stop(broker_proto_sl651),
    ok = application:set_env(broker_proto_sl651, listeners,
                             [#{port => Port, ref => {sl651, ct}}]),
    ok = application:start(broker_proto_sl651),
    Port.

free_port() ->
    {ok, S} = gen_tcp:listen(0, [{reuseaddr, true}]),
    {ok, P} = inet:port(S),
    ok = gen_tcp:close(S),
    P.

connect(Port) ->
    {ok, S} = gen_tcp:connect({127,0,0,1}, Port, [binary, {active, false}]),
    S.

recv(S) ->
    {ok, B} = gen_tcp:recv(S, 0, 3000),
    B.

subscribe_live(Destination) ->
    {ok, _} = broker_subscription:join(shared, Destination, <<"sl651-live">>,
                                       Destination, 0, <<"t0">>,
                                       #{anchor => tail}),
    {ok, undefined} = broker_subscription:attach(<<"sl651-live">>, self(), false),
    ok.

frame() ->
    #{mode => hex, central => <<1>>,
      station => <<16#30,16#31,16#32,16#33,16#34>>,
      password => <<0,0>>, function => 16#32, direction => up,
      body => <<1,2,3>>, transmission => m1_m2_m4, packet => undefined,
      end_of_text => etx, crc => 0}.

single_report_is_published_and_confirmed(_) ->
    Port = start_listener(),
    ok = subscribe_live(<<"sl651/3031323334/32">>),
    S = connect(Port),
    ok = gen_tcp:send(S, sl651_codec:encode(frame())),
    Confirm = recv(S),
    {ok, CF, <<>>} = sl651_codec:decode(Confirm),
    ?assertEqual(down, maps:get(direction, CF)),
    ?assertEqual(eot, maps:get(end_of_text, CF)),
    receive {broker_deliver, _, _, _, {_, _, #broker_message{payload = <<1,2,3>>}}} -> ok
    after 3000 -> ct:fail(no_delivery) end,
    gen_tcp:close(S).

m3_two_packets_reassemble_and_confirm(_) ->
    Port = start_listener(),
    ok = subscribe_live(<<"sl651/3031323334/32">>),
    S = connect(Port),
    F1 = (frame())#{transmission => m3, packet => #{total => 2, number => 1},
                    body => <<"a">>, end_of_text => etb},
    F2 = (frame())#{transmission => m3, packet => #{total => 2, number => 2},
                    body => <<"b">>, end_of_text => etx},
    ok = gen_tcp:send(S, sl651_codec:encode(F1)),
    {ok, C1, <<>>} = sl651_codec:decode(recv(S)),
    ?assertEqual(ack, maps:get(end_of_text, C1)),
    ok = gen_tcp:send(S, sl651_codec:encode(F2)),
    {ok, C2, <<>>} = sl651_codec:decode(recv(S)),
    ?assertEqual(eot, maps:get(end_of_text, C2)),
    receive {broker_deliver, _, _, _, {_, _, #broker_message{payload = <<"ab">>}}} -> ok
    after 3000 -> ct:fail(no_delivery) end,
    gen_tcp:close(S).

bad_crc_is_dropped_and_connection_stays(_) ->
    Port = start_listener(),
    S = connect(Port),
    <<Head:18/binary, _:2/binary>> = sl651_codec:encode(frame()),
    ok = gen_tcp:send(S, <<Head/binary, 0, 0>>),
    %% The connection survives a bad frame: a subsequent good frame is confirmed.
    ok = gen_tcp:send(S, sl651_codec:encode(frame())),
    {ok, CF, <<>>} = sl651_codec:decode(recv(S)),
    ?assertEqual(eot, maps:get(end_of_text, CF)),
    gen_tcp:close(S).

ascii_report_is_published(_) ->
    Port = start_listener(),
    ok = subscribe_live(<<"sl651/3031323334/32">>),
    S = connect(Port),
    ok = gen_tcp:send(S, sl651_codec:encode((frame())#{mode => ascii})),
    {ok, CF, <<>>} = sl651_codec:decode(recv(S)),
    ?assertEqual(ascii, maps:get(mode, CF)),
    receive {broker_deliver, _, _, _, {_, _, #broker_message{payload = <<1,2,3>>}}} -> ok
    after 3000 -> ct:fail(no_delivery) end,
    gen_tcp:close(S).

idle_timeout_closes_the_socket(_) ->
    Port = start_listener(),
    S = connect(Port),
    ok = gen_tcp:send(S, <<>>),
    ?assertEqual({error, closed}, gen_tcp:recv(S, 0, 3000)).
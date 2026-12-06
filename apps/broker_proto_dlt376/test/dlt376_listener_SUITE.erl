%% @doc DL/T 376.1 front end over a real listener, with the real broker kernel.
%%
%% Every case drives the path a power-utility terminal will: binary bytes over
%% `gen_tcp'. The listener binds `port => 0' -- a fixed port is a deployment
%% choice, never a test fixture. This front end sends no confirmation
%% (ADR-041 D4); a case therefore never waits for a reply.
-module(dlt376_listener_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("broker_core/include/broker_message.hrl").

all() -> [single_frame_is_published,
          two_frames_in_one_send_are_both_published,
          bad_checksum_then_good_frame_is_published,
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
    ok = application:set_env(broker_security, require_auth, []),
    ok = application:set_env(broker_proto_dlt376, enabled, true),
    ok = application:set_env(broker_proto_dlt376, idle_timeout_ms, 1000),
    ok = application:set_env(broker_proto_dlt376, listeners, []),
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = create_partitions(),
    {ok, _} = application:ensure_all_started(broker_proto_dlt376, temporary),
    Config0.

end_per_testcase(_Case, _Config) -> stop_all(), ok.

stop_all() ->
    _ = application:stop(broker_proto_dlt376),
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
    _ = application:stop(broker_proto_dlt376),
    ok = application:set_env(broker_proto_dlt376, listeners,
                             [#{port => Port, ref => {dlt376, ct}}]),
    ok = application:start(broker_proto_dlt376),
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
    {ok, _} = broker_subscription:join(shared, Destination, <<"dlt376-live">>,
                                       Destination, 0, <<"t0">>,
                                       #{anchor => tail}),
    {ok, undefined} = broker_subscription:attach(<<"dlt376-live">>, self(), false),
    ok.

%% control=0x41 a1=0x1234 a2=0x5678 a3=0x9A user_data=01 02 03 04, checksum 0xF9
-define(SYNTH_A, <<16#68,16#28,16#00,16#28,16#00,16#68,16#41,
                  16#12,16#34,16#56,16#78,16#9A, 16#01,16#02,16#03,16#04,
                  16#F9,16#16>>).

-define(DEST, <<"dlt376/123456789A">>).

single_frame_is_published(_) ->
    Port = start_listener(),
    ok = subscribe_live(?DEST),
    S = connect(Port),
    ok = gen_tcp:send(S, ?SYNTH_A),
    receive
        {broker_deliver, _, _, _, {_, _, #broker_message{payload = Payload,
                                                         destination = ?DEST}}} ->
            ?assertEqual(<<1,2,3,4>>, Payload)
    after 3000 -> ct:fail(no_delivery)
    end,
    gen_tcp:close(S).

two_frames_in_one_send_are_both_published(_) ->
    Port = start_listener(),
    ok = subscribe_live(?DEST),
    S = connect(Port),
    ok = gen_tcp:send(S, <<?SYNTH_A/binary, ?SYNTH_A/binary>>),
    ok = expect_n(2),
    gen_tcp:close(S).

bad_checksum_then_good_frame_is_published(_) ->
    Port = start_listener(),
    ok = subscribe_live(?DEST),
    S = connect(Port),
    <<Head:16/binary, _Cs, 16#16>> = ?SYNTH_A,
    ok = gen_tcp:send(S, <<Head/binary, 16#00, 16#16>>),
    %% The connection survives a bad frame: a subsequent good frame lands.
    ok = gen_tcp:send(S, ?SYNTH_A),
    receive
        {broker_deliver, _, _, _, {_, _, #broker_message{payload = Payload}}} ->
            ?assertEqual(<<1,2,3,4>>, Payload)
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
        {broker_deliver, _, _, _, {_, _, #broker_message{payload = <<1,2,3,4>>}}} ->
            expect_n(N - 1)
    after 3000 -> ct:fail(no_delivery)
    end.
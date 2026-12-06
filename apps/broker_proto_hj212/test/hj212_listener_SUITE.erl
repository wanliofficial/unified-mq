%% @doc HJ 212 front end over a real listener, with the real broker kernel.
%%
%% Every case drives the same path a pollution-source station will: ASCII bytes
%% over `gen_tcp'. The listener binds `port => 0' -- a fixed port is a
%% deployment choice, never a test fixture.
-module(hj212_listener_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("broker_core/include/broker_message.hrl").

all() -> [single_upload_is_published_and_answered,
          no_answer_without_a_bit,
          bad_crc_is_dropped_and_connection_stays,
          multipart_fields_are_published,
          empty_cp_is_published,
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
    ok = application:set_env(broker_security, require_auth, []),
    ok = application:set_env(broker_proto_hj212, enabled, true),
    ok = application:set_env(broker_proto_hj212, respond_uplink, true),
    ok = application:set_env(broker_proto_hj212, idle_timeout_ms, 1000),
    ok = application:set_env(broker_proto_hj212, listeners, []),
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = create_partitions(),
    {ok, _} = application:ensure_all_started(broker_proto_hj212, temporary),
    Config0.

end_per_testcase(_Case, _Config) -> stop_all(), ok.

stop_all() ->
    _ = application:stop(broker_proto_hj212),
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
    _ = application:stop(broker_proto_hj212),
    ok = application:set_env(broker_proto_hj212, listeners,
                             [#{port => Port, ref => {hj212, ct}}]),
    ok = application:start(broker_proto_hj212),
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
    {ok, _} = broker_subscription:join(shared, Destination, <<"hj212-live">>,
                                       Destination, 0, <<"t0">>,
                                       #{anchor => tail}),
    {ok, undefined} = broker_subscription:attach(<<"hj212-live">>, self(), false),
    ok.

-define(MN, <<"010000A8900016F000169DC0">>).
-define(UPLOAD, <<"##0141QN=20240101123045123;ST=32;CN=2011;PW=123456;"
                  "MN=010000A8900016F000169DC0;Flag=5;CP=&&DataTime=20240101123045;"
                  "a21001-Rtd=25.40,a21001-Flag=N&&101F\r\n">>).
-define(NOACK, <<"##0141QN=20240101123045123;ST=32;CN=2011;PW=123456;"
                 "MN=010000A8900016F000169DC0;Flag=4;CP=&&DataTime=20240101123045;"
                 "a21001-Rtd=25.40,a21001-Flag=N&&D05F\r\n">>).
-define(MULTI, <<"##0154QN=20240101123045123;ST=32;CN=2051;PW=123456;"
                 "MN=010000A8900016F000169DC0;Flag=6;PNUM=2;PNO=1;"
                 "CP=&&DataTime=20240101123000;a21001-Avg=25.40,a21001-Flag=N&&F5A7\r\n">>).
-define(EMPTY, <<"##0087QN=20240101123045123;ST=32;CN=2011;PW=123456;"
                 "MN=010000A8900016F000169DC0;Flag=4;CP=&&&&47EA\r\n">>).
-define(RESP,  <<"##0087QN=20240101123045123;ST=32;CN=9014;PW=123456;"
                 "MN=010000A8900016F000169DC0;Flag=4;CP=&&&&9B67\r\n">>).

single_upload_is_published_and_answered(_) ->
    Port = start_listener(),
    ok = subscribe_live(<<"hj212/", ?MN/binary, "/2011">>),
    S = connect(Port),
    ok = gen_tcp:send(S, ?UPLOAD),
    ?assertEqual(?RESP, recv(S)),
    receive
        {broker_deliver, _, _, _, {_, _, #broker_message{payload = Payload}}} ->
            ?assertMatch(<<"QN=20240101123045123;ST=32;CN=2011;", _/binary>>,
                         Payload)
    after 3000 -> ct:fail(no_delivery)
    end,
    gen_tcp:close(S).

no_answer_without_a_bit(_) ->
    Port = start_listener(),
    ok = subscribe_live(<<"hj212/", ?MN/binary, "/2011">>),
    S = connect(Port),
    ok = gen_tcp:send(S, ?NOACK),
    receive
        {broker_deliver, _, _, _, {_, _, #broker_message{payload = Payload}}} ->
            ?assertMatch(<<"QN=20240101123045123;ST=32;CN=2011;", _/binary>>,
                         Payload)
    after 3000 -> ct:fail(no_delivery)
    end,
    ?assertEqual({error, timeout}, gen_tcp:recv(S, 0, 500)),
    gen_tcp:close(S).

bad_crc_is_dropped_and_connection_stays(_) ->
    Port = start_listener(),
    S = connect(Port),
    <<Head:147/binary, _BadCrc:4/binary, Footer:2/binary>> = ?UPLOAD,
    ok = gen_tcp:send(S, <<Head/binary, "0000", Footer/binary>>),
    %% The connection survives a bad frame: a subsequent good frame is answered.
    ok = gen_tcp:send(S, ?UPLOAD),
    ?assertEqual(?RESP, recv(S)),
    gen_tcp:close(S).

multipart_fields_are_published(_) ->
    Port = start_listener(),
    ok = subscribe_live(<<"hj212/", ?MN/binary, "/2051">>),
    S = connect(Port),
    ok = gen_tcp:send(S, ?MULTI),
    receive
        {broker_deliver, _, _, _, {_, _, #broker_message{proto_meta = Meta}}} ->
            ?assertEqual(<<"2">>, maps:get(pnum, Meta)),
            ?assertEqual(<<"1">>, maps:get(pno, Meta)),
            ?assertEqual(true, maps:get(d, maps:get(flags, Meta)))
    after 3000 -> ct:fail(no_delivery)
    end,
    gen_tcp:close(S).

empty_cp_is_published(_) ->
    Port = start_listener(),
    ok = subscribe_live(<<"hj212/", ?MN/binary, "/2011">>),
    S = connect(Port),
    ok = gen_tcp:send(S, ?EMPTY),
    receive
        {broker_deliver, _, _, _, {_, _, #broker_message{payload = Payload}}} ->
            ?assertMatch(<<"QN=20240101123045123;ST=32;CN=2011;", _/binary>>,
                         Payload)
    after 3000 -> ct:fail(no_delivery)
    end,
    gen_tcp:close(S).

idle_timeout_closes_the_socket(_) ->
    Port = start_listener(),
    S = connect(Port),
    ok = gen_tcp:send(S, <<>>),
    ?assertEqual({error, closed}, gen_tcp:recv(S, 0, 3000)).
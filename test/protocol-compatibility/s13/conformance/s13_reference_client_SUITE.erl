%% @doc Drive the cross-language reference client against a live listener.
%%
%% Everything else in test/protocol-compatibility/s13/conformance is Erlang-side:
%% it boots an Erlang subscriber and asserts on kernel-internal deliveries. This
%% suite closes the one axis those cannot reach -- a process that is NOT Erlang
%% speaking the wire bytes. It boots a real listener (the same boot the e2e suite
%% uses), then shells out to the first-party Python reference client
%% (client/s13_reference_client.py) to replay a golden vector over a real socket
%% and check what comes back.
%%
%% This is the first S13 evidence collected from a different runtime. It is a
%% first-party witness, NOT a third-party client -- see conformance/README.md for
%% what remains open (a real external Java/Go terminal/SDK).
-module(s13_reference_client_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").

all() -> [hj212_reply, sl651_reply, publish_only_silent].

init_per_suite(Config) ->
    lists:foreach(fun(A) -> _ = application:load(A) end,
                  [broker_storage, broker_router, broker_queue,
                   broker_subscription, broker_retain, broker_event,
                   broker_security, broker_proto_sl651, broker_proto_hj212,
                   broker_proto_dlt376, broker_proto_dlt645,
                   broker_proto_jt808, broker_proto_jt1078]),
    Config.

end_per_suite(_) -> ok.
init_per_testcase(_Case, Config) -> Config.
end_per_testcase(_Case, _Config) -> stop_all(), ok.

%% HJ 212 upload: the Python client sends the golden inbound and asserts the
%% exact CN=9014 answer comes back on its own socket.
hj212_reply(Config) ->
    Port = boot(hj212, Config),
    Script = client_script(),
    Out = os:cmd("python3 " ++ Script ++ " --port " ++ integer_to_list(Port) ++
                 " --proto hj212 --variant upload_cn2011_flag5 2>&1"),
    ct:pal("~s", [Out]),
    assert_client_passed(hj212, Out).

%% SL651 timing: the Python client sends the golden timing frame and asserts the
%% exact EOT confirm comes back on its own socket.
sl651_reply(Config) ->
    Port = boot(sl651, Config),
    Script = client_script(),
    Out = os:cmd("python3 " ++ Script ++ " --port " ++ integer_to_list(Port) ++
                 " --proto sl651 --variant timing_etx 2>&1"),
    ct:pal("~s", [Out]),
    assert_client_passed(sl651, Out).

%% Publish-only front end: the Python client sends a golden frame and asserts the
%% server sends NOTHING back on the socket (the only honest negative a socket
%% client can observe). DL/T 376 is used as the representative publish-only family.
publish_only_silent(Config) ->
    Port = boot(dlt376, Config),
    Script = client_script(),
    Out = os:cmd("python3 " ++ Script ++ " --port " ++ integer_to_list(Port) ++
                 " --proto dlt376 --variant synth_l8 2>&1"),
    ct:pal("~s", [Out]),
    assert_client_passed(publish_only, Out).

%%%_* Boot (mirrors s13_e2e_conformance_SUITE) -----------------------------

boot(Proto, Config) ->
    stop_all(),
    App = app_for(Proto),
    DataDir = filename:join([?config(priv_dir, Config),
                             atom_to_list(Proto) ++ "-refclient", "data"]),
    ok = filelib:ensure_dir(filename:join([DataDir, "x"])),
    configure_kernel(DataDir),
    ok = application:set_env(App, enabled, true),
    ok = application:set_env(App, idle_timeout_ms, 60000),
    ok = application:set_env(App, listeners, []),
    apply_extra_env(Proto),
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = create_partitions(),
    {ok, _} = application:ensure_all_started(App, temporary),
    start_listener(Proto, App).

app_for(sl651)  -> broker_proto_sl651;
app_for(hj212)  -> broker_proto_hj212;
app_for(dlt376) -> broker_proto_dlt376;
app_for(dlt645) -> broker_proto_dlt645;
app_for(jt808)  -> broker_proto_jt808;
app_for(jt1078) -> broker_proto_jt1078.

apply_extra_env(sl651) -> application:set_env(broker_proto_sl651, confirm_uplink, true);
apply_extra_env(hj212) -> application:set_env(broker_proto_hj212, respond_uplink, true);
apply_extra_env(_) -> ok.

start_listener(Proto, App) ->
    Port = free_port(),
    _ = application:stop(App),
    ok = application:set_env(App, listeners, [#{port => Port, ref => {Proto, ct}}]),
    ok = application:start(App),
    Port.

configure_kernel(DataDir) ->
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
    ok.

stop_all() ->
    lists:foreach(fun(A) -> _ = application:stop(A) end,
                  [broker_proto_sl651, broker_proto_hj212, broker_proto_dlt376,
                   broker_proto_dlt645, broker_proto_jt808, broker_proto_jt1078,
                   broker_subscription, broker_event, broker_security,
                   broker_retain, broker_queue, broker_router, broker_storage]),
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

free_port() ->
    {ok, L} = gen_tcp:listen(0, [{reuseaddr, true}]),
    {ok, P} = inet:port(L),
    ok = gen_tcp:close(L),
    P.

%% The Python client exits non-zero on FAIL; os:cmd captures stdout+stderr. Treat
%% a PASS line with no FAIL line and no python traceback as success.
assert_client_passed(Tag, Out) ->
    HasPass = string:find(Out, "PASS") =/= nomatch,
    HasFail = string:find(Out, "FAIL") =/= nomatch,
    HasTrace = string:find(Out, "Traceback") =/= nomatch,
    case HasPass andalso not HasFail andalso not HasTrace of
        true -> ok;
        false -> ct:fail({Tag, Out})
    end.

%% Absolute path to the Python client (same dir as this suite's source tree).
client_script() ->
    Src = filename:dirname(?FILE),
    filename:join([Src, "client", "s13_reference_client.py"]).

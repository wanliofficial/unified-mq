%% @doc L3 external conformance: drive the real MQTT listener with Eclipse Paho.
%%
%% Why this exists. `docs/protocol-conformance-validation.md' §4.3.1 asks for the
%% Paho interoperability suite to be pointed at this broker. The official
%% `eclipse-paho/paho.mqtt.testing' repository is not reachable from this offline
%% environment, so this suite takes the closest available evidence: the published
%% `paho-mqtt' client library (a real, third-party, vendor-neutral client) drives
%% the broker over a real TCP socket, and each case asserts one contract the
%% broker publishes in `docs/protocol-compatibility.md' §4.
%%
%% What this is NOT:
%%   * It is NOT the official Eclipse Paho interoperability harness, and it is
%%     not a standards-certification claim.
%%   * It does NOT replace the in-repo Erlang suites: `mqtt_wire_conformance_SUITE'
%%     owns byte-level malformed-packet categories; the app's `*_SUITE' files own
%%     codec/FSM semantics. This suite is the outside-in view: can a third-party
%%     client connect, publish, subscribe, retain, resume, share and round-trip
%%     64 KiB and v5 user properties?
%%
%% Execution model: one broker boot and one fresh data directory per CT case
%% (same isolation as `test/integration/s1_e2e_SUITE'), then one `python3'
%% process per case. If `python3' or `paho-mqtt' is missing the whole suite is
%% skipped with a reason instead of failing the gate.
-module(mqtt_paho_conformance_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").

-define(REF, mqtt_paho_external).
-define(N, 2).
-define(PULL_POLL_MS, 50).
-define(PYTHON_TIMEOUT_MS, 60000).

all() ->
    [connect_v311,
     connect_v5,
     pubsub_qos0,
     pubsub_qos1,
     pubsub_qos2,
     retain_roundtrip,
     persistent_session_catch_up,
     v5_persistent_session,
     wildcards,
     will_on_ungraceful_disconnect,
     large_payload,
     v5_user_properties,
     shared_subscription].

%%%_* CT scaffolding -----------------------------------------------------------

init_per_suite(Config) ->
    case python_with_paho() of
        {ok, Python} ->
            _ = application:load(broker_storage),
            _ = application:load(broker_router),
            _ = application:load(broker_queue),
            _ = application:load(broker_subscription),
            _ = application:load(broker_event),
            _ = application:load(broker_security),
            _ = application:load(broker_proto_mqtt),
            [{python, Python} | Config];
        {error, Reason} ->
            {skip, Reason}
    end.

end_per_suite(_Config) ->
    stop_all(),
    ok.

init_per_testcase(Case, Config) ->
    stop_all(),
    DataDir = filename:join([?config(priv_dir, Config), atom_to_list(Case),
                             "data"]),
    ok = filelib:ensure_dir(filename:join([DataDir, "x"])),
    ok = application:set_env(broker_storage, backend, broker_storage_wal),
    ok = application:set_env(broker_storage, data_dir, DataDir),
    ok = application:set_env(broker_storage, wal, #{require_durable_fs => false}),
    ok = application:set_env(broker_queue, partitions, ?N),
    ok = application:set_env(broker_router, partitions, ?N),
    ok = application:set_env(broker_subscription, data_dir, DataDir),
    ok = application:set_env(broker_retain, data_dir, DataDir),
    ok = application:set_env(broker_event, policy, pass_through),
    ok = application:set_env(broker_security, users, []),
    ok = application:set_env(broker_security, acl, allow),
    ok = application:set_env(broker_proto_mqtt, listeners,
                             [#{port => 0,
                                ref => ?REF,
                                num_acceptors => 2,
                                max_connections => 1024,
                                mqtt_max_qos => 2,
                                max_keepalive_ms => 60000,
                                pull_page_limit => 32,
                                max_inflight => 64,
                                pull_poll_interval_ms => ?PULL_POLL_MS,
                                inflight_snapshot_ms => 20}]),
    ok = application:set_env(broker_proto_mqtt, mqtt_max_qos, 2),
    ok = application:set_env(broker_proto_mqtt, max_keepalive_ms, 60000),
    ok = application:set_env(broker_proto_mqtt, pull_page_limit, 32),
    ok = application:set_env(broker_proto_mqtt, max_inflight, 64),
    ok = application:set_env(broker_proto_mqtt, pull_poll_interval_ms,
                             ?PULL_POLL_MS),
    ok = application:set_env(broker_proto_mqtt, inflight_snapshot_ms, 20),
    %% Boot step 1: storage up, then the out-of-band partition create before
    %% anything recovers a partition (docs/architecture.md §1).
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = create_partitions(),
    {ok, _} = application:ensure_all_started(broker_proto_mqtt),
    [{mqtt_port, listener_port()} | Config].

end_per_testcase(_Case, _Config) ->
    kill_conns(),
    stop_all(),
    ok.

%%%_* One case = one paho process ---------------------------------------------

connect_v311(Config) -> run_case(connect_v311, Config).
connect_v5(Config) -> run_case(connect_v5, Config).
pubsub_qos0(Config) -> run_case(pubsub_qos0, Config).
pubsub_qos1(Config) -> run_case(pubsub_qos1, Config).
pubsub_qos2(Config) -> run_case(pubsub_qos2, Config).
retain_roundtrip(Config) -> run_case(retain_roundtrip, Config).
persistent_session_catch_up(Config) ->
    run_case(persistent_session_catch_up, Config).
v5_persistent_session(Config) -> run_case(v5_persistent_session, Config).
wildcards(Config) -> run_case(wildcards, Config).
will_on_ungraceful_disconnect(Config) ->
    run_case(will_on_ungraceful_disconnect, Config).
large_payload(Config) -> run_case(large_payload, Config).
v5_user_properties(Config) -> run_case(v5_user_properties, Config).
shared_subscription(Config) -> run_case(shared_subscription, Config).

%%%_* Fixture helpers ---------------------------------------------------------

create_partitions() ->
    lists:foreach(
      fun(P) ->
              case broker_queue:create_partition(P) of
                  ok -> ok;
                  {error, {already_exists, P}} -> ok;
                  {error, Other} -> exit({create_partition, P, Other})
              end
      end, broker_queue:partition_ids()).

listener_port() ->
    case ranch:get_port(?REF) of
        Port when is_integer(Port) -> Port;
        Other -> exit({listener_port_unavailable, Other})
    end.

stop_all() ->
    _ = application:stop(broker_proto_mqtt),
    _ = application:stop(broker_retain),
    _ = application:stop(broker_event),
    _ = application:stop(broker_security),
    _ = application:stop(broker_subscription),
    _ = application:stop(broker_queue),
    _ = application:stop(broker_router),
    _ = application:stop(broker_storage),
    cleanup_writers(),
    ok.

kill_conns() ->
    case whereis(mqtt_conn_sup) of
        undefined ->
            ok;
        Sup ->
            lists:foreach(
              fun({_, Pid, worker, _}) when is_pid(Pid) -> exit(Pid, kill);
                 (_) -> ok
              end, supervisor:which_children(Sup))
    end.

cleanup_writers() ->
    case whereis(broker_storage_wal_sup) of
        undefined ->
            ok;
        _Sup ->
            lists:foreach(
              fun({Id, _Child, _Type, _Modules}) ->
                      _ = supervisor:terminate_child(broker_storage_wal_sup, Id),
                      ok = supervisor:delete_child(broker_storage_wal_sup, Id)
              end,
              supervisor:which_children(broker_storage_wal_sup))
    end.

%%%_* Python bridge -----------------------------------------------------------

python_with_paho() ->
    case os:find_executable("python3") of
        false ->
            {error, "python3 not installed; external Paho conformance is skipped"};
        Python ->
            case run_exe(Python, ["-c", "import paho.mqtt.client"], 10000) of
                {ok, _} -> {ok, Python};
                _ -> {error, "paho-mqtt not installed; external Paho conformance "
                             "is skipped"}
            end
    end.

run_case(Case, Config) ->
    Python = ?config(python, Config),
    Port = ?config(mqtt_port, Config),
    Script = driver_script(Config),
    Args = [Script, "--host", "127.0.0.1", "--port", integer_to_list(Port),
            "--case", atom_to_list(Case)],
    ct:pal("[external-paho] case=~p port=~p~n", [Case, Port]),
    case run_exe(Python, Args, ?PYTHON_TIMEOUT_MS) of
        {ok, Lines} ->
            lists:foreach(fun(Line) -> ct:pal("[external-paho] ~ts", [Line]) end,
                          Lines),
            ok;
        {error, Status, Lines} ->
            lists:foreach(fun(Line) -> ct:pal("[external-paho] ~ts", [Line]) end,
                          Lines),
            ct:fail({paho_case_failed, Case, exit_status, Status, Lines})
    end.

%% Locate the driver robustly. rebar3 mirrors this suite's source directory
%% under `_build/test/extras/`, but CT may compile the suite into the flat
%% `_build/test/extras/test/` directory (in which case `code:which/1' returns
%% the flat path while the script stays under the mirrored source tree). Try
%% the plausible layouts in order instead of assuming one.
driver_script(Config) ->
    BeamDir = filename:dirname(code:which(?MODULE)),
    Candidates =
        [filename:join(?config(data_dir, Config), "paho_conformance.py"),
         filename:join(BeamDir, "paho_conformance.py")
         | [filename:join([Dir, "test", "conformance", "mqtt", "external",
                           "paho_conformance.py"])
            || Dir <- ancestors(BeamDir)]],
    case [P || P <- Candidates, filelib:is_regular(P)] of
        [Script | _] ->
            Script;
        [] ->
            ct:fail({paho_driver_not_found, Candidates})
    end.

%% BeamDir may be `_build/test/extras/test' or `_build/test/extras/test/
%% conformance/mqtt/external'; walk up until we reach a tree that has the
%% repository's `test/conformance/mqtt/external/paho_conformance.py'.
ancestors(Dir) ->
    Parts = filename:split(Dir),
    case length(Parts) =< 1 of
        true -> [Dir];
        false -> [Dir | ancestors(filename:join(lists:droplast(Parts)))]
    end.

run_exe(Exe, Args, Timeout) ->
    Port = open_port({spawn_executable, Exe},
                     [{args, Args},
                      exit_status,
                      stderr_to_stdout,
                      use_stdio,
                      binary,
                      {line, 4096}]),
    collect(Port, [], Timeout).

collect(Port, Acc, Timeout) ->
    receive
        {Port, {data, {eol, Line}}} ->
            collect(Port, [Line | Acc], Timeout);
        {Port, {data, {noeol, Line}}} ->
            collect(Port, [Line | Acc], Timeout);
        {Port, {exit_status, 0}} ->
            {ok, lists:reverse(Acc)};
        {Port, {exit_status, Status}} ->
            {error, Status, lists:reverse(Acc)};
        {Port, closed} ->
            {error, port_closed, lists:reverse(Acc)}
    after Timeout ->
            _ = (try port_close(Port) catch _:_ -> ok end),
            {error, timeout, lists:reverse(Acc)}
    end.

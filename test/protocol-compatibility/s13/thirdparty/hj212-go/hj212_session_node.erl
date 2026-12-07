%% @doc Boot a minimal broker node with ONLY the HJ 212 front end listening on an
%% ephemeral port, print a readiness line, then block. `run_session.sh' compiles
%% this module, boots it with `erl -noshell -s hj212_session_node main', reads the
%% port out of the readiness line, and drives a persistent third-party session
%% against it with the Go harness.
%%
%% This mirrors the boot recipe of s13_e2e_conformance_SUITE (same kernel env,
%% same "start with no listeners, then restart pinned to a port" trick) so the
%% evidence node the third-party library talks to is the same code path CT uses.
-module(hj212_session_node).

-export([main/0]).

main() ->
    logger:remove_handler(default),
    ok = logger:add_handler(default, logger_std_h,
                            #{config => #{type => standard_error}}),
    DataDir = case os:getenv("HJ212_SESSION_DATA") of
                  false -> "/tmp/opencode/hj212-session-data";
                  D -> D
              end,
    ok = filelib:ensure_dir(filename:join([DataDir, "x"])),
    %% Load every app before setting env, so our overrides are not replaced when
    %% the .app file is loaded later by ensure_all_started.
    lists:foreach(fun(A) -> _ = application:load(A) end, apps()),
    configure(DataDir),
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = create_partitions(),
    App = broker_proto_hj212,
    ok = application:set_env(App, enabled, true),
    ok = application:set_env(App, idle_timeout_ms, 60000),
    ok = application:set_env(App, respond_uplink, true),
    ok = application:set_env(App, listeners, []),
    {ok, _} = application:ensure_all_started(App, temporary),
    Port = free_port(),
    _ = application:stop(App),
    ok = application:set_env(App, listeners, [#{port => Port, ref => hj212_session}]),
    ok = application:start(App),
    io:format("S13-HJ212-READY port=~p data_dir=~s~n", [Port, DataDir]),
    receive after infinity -> ok end.

apps() ->
    [broker_storage, broker_router, broker_queue, broker_subscription,
     broker_retain, broker_event, broker_security, broker_proto_hj212].

configure(DataDir) ->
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

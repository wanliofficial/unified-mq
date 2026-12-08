%% @doc L3 external conformance: drive the real AMQP listener with the official
%% RabbitMQ Java client (`com.rabbitmq:amqp-client').
%%
%% Why this exists. `docs/protocol-conformance-validation.md' §5 asks for a
%% second, independent client family to cross-check the Go `amqp091-go' evidence
%% in `test/protocol-compatibility/amqp/'. The RabbitMQ Java client is the
%% reference AMQP 0-9-1 client maintained by the RabbitMQ project itself, and
%% it is available offline in `~/.m2'. Each case asserts one contract published
%% in `docs/protocol-compatibility.md' §4.7.
%%
%% What this is NOT:
%%   * It is NOT an OASIS AMQP conformance suite, and it is not a
%%     standards-certification claim.
%%   * It does NOT replace `amqp_conn_SUITE' (frame-level and negative
%%     semantics) or the Go client crossing in
%%     `test/protocol-compatibility/amqp/'. This is the outside-in view of a
%%     second, vendor-neutral third-party client.
%%
%% Execution model: one broker boot and one fresh data directory per CT case
%% (same isolation as `amqp_conn_SUITE'), then one `java' process per case
%% (JDK single-file source mode). If `java' or either client jar is missing the
%% whole suite is skipped with a reason instead of failing the gate.
-module(amqp_java_conformance_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").

-define(REF, amqp_java_ext).
-define(N, 2).
-define(JAVA_TIMEOUT_MS, 90000).

all() ->
    [connect_and_channel,
     direct_pubsub,
     fanout_to_three_queues,
     topic_routing,
     queue_lifecycle,
     consume_ack_no_redelivery,
     nack_requeue_redelivers,
     publisher_confirm,
     bad_credentials_refused,
     properties_roundtrip].

%%%_* CT scaffolding -----------------------------------------------------------

init_per_suite(Config) ->
    case toolchain() of
        {ok, Toolchain} ->
            _ = application:load(broker_storage),
            _ = application:load(broker_router),
            _ = application:load(broker_queue),
            _ = application:load(broker_subscription),
            _ = application:load(broker_event),
            _ = application:load(broker_security),
            _ = application:load(broker_retain),
            _ = application:load(broker_proto_amqp),
            Config ++ Toolchain;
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
    ok = application:set_env(broker_subscription, cursor_max_regress, 64),
    ok = application:set_env(broker_subscription, cursor_flush_interval_ms, 20),
    ok = application:set_env(broker_subscription, inflight_flush_interval_ms, 20),
    ok = application:set_env(broker_subscription, shared_state_max, 4096),
    ok = application:set_env(broker_subscription, shared_per_consumer_max, 0),
    ok = application:set_env(broker_subscription, cluster_shared_rebalance,
                             false),
    ok = application:set_env(broker_event, policy, pass_through),
    %% The Java client dials guest/guest; the AMQP handshake resolves PLAIN
    %% credentials against the shared identity table.
    ok = application:set_env(broker_security, users,
                             [{<<"guest">>, #{password => <<"guest">>,
                                             tenant_id => <<"t0">>}}]),
    ok = application:set_env(broker_security, acl, allow),
    %% S12-B: the admission budget is node state. Written in every case so a
    %% case that pushes it down cannot starve the next one.
    ok = application:set_env(broker_security, limits,
                             #{max_connections => infinity}),
    ok = application:set_env(broker_proto_amqp, listeners,
                             [#{port => 0, ref => ?REF,
                                num_acceptors => 4, max_connections => 128}]),
    ok = application:set_env(broker_proto_amqp, poll_ms, 25),
    ok = application:set_env(broker_proto_amqp, vhosts,
                             [<<"/">>, <<"a">>, <<"b">>, <<"a/b">>]),
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = create_partitions(),
    {ok, _} = application:ensure_all_started(broker_proto_amqp),
    [{amqp_port, listener_port()} | Config].

end_per_testcase(_Case, _Config) ->
    stop_all(),
    ok = application:set_env(broker_subscription, cluster_shared_rebalance,
                             false),
    ok = application:set_env(broker_security, limits,
                             #{max_connections => infinity}),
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

listener_port() ->
    case ranch:get_port(?REF) of
        Port when is_integer(Port) -> Port;
        Other -> exit({listener_port_unavailable, Other})
    end.

stop_all() ->
    _ = application:stop(broker_proto_amqp),
    _ = application:stop(broker_retain),
    _ = application:stop(broker_event),
    _ = application:stop(broker_security),
    _ = application:stop(broker_subscription),
    _ = application:stop(broker_queue),
    _ = application:stop(broker_router),
    _ = application:stop(broker_storage),
    _ = try gen_server:stop(broker_cluster_meta_ctl) catch _:_ -> ok end,
    _ = try ra:stop_server(default, {broker_cluster_meta, node()})
        catch _:_ -> ok end,
    _ = try ra_system:stop_default() catch _:_ -> ok end,
    _ = try gen_server:stop(broker_cluster_cache) catch _:_ -> ok end,
    ok.

%%%_* One case = one java process ---------------------------------------------

%% Each case function is generated by the same `run_case/2' shape, so a new
%% contract is one line in `all/0' plus one branch in the driver.
connect_and_channel(Config) -> run_case(connect_and_channel, Config).
direct_pubsub(Config) -> run_case(direct_pubsub, Config).
fanout_to_three_queues(Config) -> run_case(fanout_to_three_queues, Config).
topic_routing(Config) -> run_case(topic_routing, Config).
queue_lifecycle(Config) -> run_case(queue_lifecycle, Config).
consume_ack_no_redelivery(Config) ->
    run_case(consume_ack_no_redelivery, Config).
nack_requeue_redelivers(Config) -> run_case(nack_requeue_redelivers, Config).
publisher_confirm(Config) -> run_case(publisher_confirm, Config).
bad_credentials_refused(Config) -> run_case(bad_credentials_refused, Config).
properties_roundtrip(Config) -> run_case(properties_roundtrip, Config).

run_case(Case, Config) ->
    Java = ?config(java, Config),
    Classpath = ?config(classpath, Config),
    Script = driver_script(Config),
    Port = ?config(amqp_port, Config),
    Args = ["-cp", Classpath, Script,
            "--host", "127.0.0.1",
            "--port", integer_to_list(Port),
            "--case", atom_to_list(Case)],
    ct:pal("[external-amqp-java] case=~p port=~p~n", [Case, Port]),
    case run_exe(Java, Args, ?JAVA_TIMEOUT_MS) of
        {ok, Lines} ->
            lists:foreach(fun(Line) ->
                                  ct:pal("[external-amqp-java] ~ts", [Line])
                          end, Lines),
            ok;
        {error, Status, Lines} ->
            lists:foreach(fun(Line) ->
                                  ct:pal("[external-amqp-java] ~ts", [Line])
                          end, Lines),
            ct:fail({java_case_failed, Case, exit_status, Status, Lines})
    end.

%% Locate the driver robustly. rebar3 mirrors this suite's source directory
%% under `_build/test/extras/', but CT may compile the suite into the flat
%% `_build/test/extras/test/' directory (in which case `code:which/1' returns
%% the flat path while the source stays under the mirrored tree). Try the
%% plausible layouts in order instead of assuming one.
driver_script(Config) ->
    BeamDir = filename:dirname(code:which(?MODULE)),
    Name = "AmqpJavaConformance.java",
    Candidates =
        [filename:join(?config(data_dir, Config), Name),
         filename:join(BeamDir, Name)
         | [filename:join([Dir, "test", "conformance", "amqp", "external",
                           Name])
            || Dir <- ancestors(BeamDir)]],
    case [P || P <- Candidates, filelib:is_regular(P)] of
        [Script | _] ->
            Script;
        [] ->
            ct:fail({amqp_java_driver_not_found, Candidates})
    end.

ancestors(Dir) ->
    Parts = filename:split(Dir),
    case length(Parts) =< 1 of
        true -> [Dir];
        false -> [Dir | ancestors(filename:join(lists:droplast(Parts)))]
    end.

%%%_* Toolchain discovery -----------------------------------------------------

toolchain() ->
    case os:find_executable("java") of
        false ->
            {error, "java not installed; external AMQP Java conformance is "
                    "skipped"};
        Java ->
            case {find_jar("AMQP_JAVA_CLIENT_JAR",
                           [["com", "rabbitmq", "amqp-client", "*"],
                            "amqp-client-*.jar"]),
                  find_jar("SLF4J_API_JAR",
                           [["org", "slf4j", "slf4j-api", "*"],
                            "slf4j-api-*.jar"])} of
                {{ok, ClientJar}, {ok, Slf4jJar}} ->
                    {ok, [{java, Java},
                          {classpath, ClientJar ++ ":" ++ Slf4jJar}]};
                {{error, Reason}, _} ->
                    {error, Reason};
                {_, {error, Reason}} ->
                    {error, Reason}
            end
    end.

%% An explicit environment variable wins; otherwise take the newest version
%% under `~/.m2'. A missing jar is a skip, never a failure: the gate must pass
%% on a machine without a Maven cache.
find_jar(Env, [SubDir, Pattern]) ->
    case os:getenv(Env) of
        false ->
            Root = filename:join([home(), ".m2", "repository" | SubDir]),
            newest_jar(Root, Pattern);
        Path ->
            case filelib:is_regular(Path) of
                true -> {ok, Path};
                false -> {error, Env ++ " is set to " ++ Path
                                 ++ ", which is not a regular file"}
            end
    end.

home() ->
    case os:getenv("HOME") of
        false -> ".";
        Home -> Home
    end.

newest_jar(Root, Pattern) ->
    Candidates = [P || P <- filelib:wildcard(filename:join(Root, Pattern)),
                       filelib:is_regular(P),
                       not is_sources_jar(P)],
    case lists:sort(fun newer/2, Candidates) of
        [Jar | _] ->
            {ok, Jar};
        [] ->
            {error, "AMQP Java conformance needs " ++ Pattern
                    ++ " under " ++ Root
                    ++ " (or AMQP_JAVA_CLIENT_JAR / SLF4J_API_JAR)"}
    end.

is_sources_jar(Path) ->
    lists:any(fun(Suffix) -> lists:suffix(Suffix, Path) end,
              ["-sources.jar", "-javadoc.jar"]).

newer(A, B) ->
    version_of(A) > version_of(B).

%% `.../amqp-client-5.38.0.jar' -> [5, 38, 0]; an unparsable tail sorts last.
version_of(Path) ->
    Base = filename:basename(Path, ".jar"),
    case string:split(Base, "-", trailing) of
        [_, Version] -> version_numbers(Version);
        _ -> []
    end.

version_numbers(Version) ->
    lists:map(fun(Part) ->
                      case string:to_integer(Part) of
                          {Int, []} -> Int;
                          _ -> -1
                      end
              end, string:split(Version, ".", all)).

%%%_* Port driver -------------------------------------------------------------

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

%% @doc L3 external conformance: drive the real Kafka listener with the
%% official Go client `IBM/sarama'.
%%
%% Why this exists. `docs/protocol-conformance-validation.md' §6 asks for the
%% official client to be pointed at this broker. S5 already cross-checked the
%% Java client (`test/protocol-compatibility/kafka/KafkaCompat.java', 8
%% cases); this suite adds the second, independent client family -- the Go
%% client most Kafka infrastructure tooling is written with -- and wires it
%% into `rebar3 ct'. Each case asserts one contract published in
%% `docs/protocol-compatibility.md' §4.8.
%%
%% What this is NOT:
%%   * It is NOT `kafkatest' and it is not a standards-certification claim.
%%   * It does NOT replace `kafka_conn_SUITE' (the byte-level client that owns
%%     the frame-level and negative semantics) or the Java client crossing in
%%     `test/protocol-compatibility/kafka/'. This is the outside-in view of a
%%     second, vendor-neutral third-party client.
%%
%% Execution model: one broker boot and one fresh data directory per CT case
%% (same isolation as `kafka_conn_SUITE'), then one driver process per case.
%% The driver is built once per suite with `go build' from the module pinned in
%% this directory. If `go' is missing, or its module cache cannot satisfy the
%% pinned dependency graph offline, the whole suite is skipped with a reason
%% instead of failing the gate.
-module(kafka_sarama_conformance_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").

-define(REF, {kafka, 0}).
-define(PARTITIONS, 2).
-define(DRIVER_TIMEOUT_MS, 180000).
-define(SASL_USER, <<"alice">>).
-define(SASL_PASSWORD, <<"pw">>).

all() ->
    [metadata_and_partitions,
     produce_consume,
     key_roundtrip,
     headers_roundtrip,
     offsets_are_sequential,
     consume_from_newest,
     consumer_group_delivers,
     consumer_group_commits_and_resumes,
     consumer_group_two_members,
     leave_group_frees_membership,
     sasl_plain_auth,
     compression_gzip_accepted_snappy_refused,
     idempotent_producer].

%%%_* CT scaffolding -----------------------------------------------------------

init_per_suite(Config) ->
    _ = application:load(broker_storage),
    _ = application:load(broker_router),
    _ = application:load(broker_queue),
    _ = application:load(broker_subscription),
    _ = application:load(broker_event),
    _ = application:load(broker_security),
    _ = application:load(broker_retain),
    _ = application:load(broker_proto_kafka),
    case toolchain(Config) of
        {ok, Toolchain} ->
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
    ok = application:set_env(broker_queue, partitions, ?PARTITIONS),
    ok = application:set_env(broker_router, partitions, ?PARTITIONS),
    ok = application:set_env(broker_subscription, data_dir, DataDir),
    ok = application:set_env(broker_retain, data_dir, DataDir),
    ok = application:set_env(broker_event, policy, pass_through),
    %% The shared identity table is present in every case so the SASL case can
    %% authenticate; anonymous access stays the default except where a case
    %% explicitly requires auth (only `sasl_plain_auth' does).
    ok = application:set_env(broker_security, users,
                             [{?SASL_USER, #{password => ?SASL_PASSWORD,
                                             tenant_id => <<"t1">>}}]),
    ok = application:set_env(broker_security, acl, allow),
    ok = application:set_env(broker_security, require_auth, []),
    %% S12-B: the admission budget is node state. Written in every case so a
    %% case that pushes it down cannot starve the next one.
    ok = application:set_env(broker_security, limits,
                             #{max_connections => infinity}),
    ok = application:set_env(broker_proto_kafka, listeners,
                             [#{port => 0, ref => ?REF,
                                num_acceptors => 4, max_connections => 128}]),
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = create_partitions(),
    {ok, _} = application:ensure_all_started(broker_proto_kafka),
    [{kafka_port, listener_port()} | Config].

end_per_testcase(_Case, _Config) ->
    stop_all(),
    ok = application:set_env(broker_security, require_auth, []),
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
    _ = application:stop(broker_proto_kafka),
    _ = application:stop(broker_retain),
    _ = application:stop(broker_event),
    _ = application:stop(broker_security),
    _ = application:stop(broker_subscription),
    _ = application:stop(broker_queue),
    _ = application:stop(broker_router),
    _ = application:stop(broker_storage),
    ok.

%%%_* One case = one driver process -------------------------------------------

metadata_and_partitions(Config) -> run_case(metadata_and_partitions, Config).
produce_consume(Config) -> run_case(produce_consume, Config).
key_roundtrip(Config) -> run_case(key_roundtrip, Config).
headers_roundtrip(Config) -> run_case(headers_roundtrip, Config).
offsets_are_sequential(Config) -> run_case(offsets_are_sequential, Config).
consume_from_newest(Config) -> run_case(consume_from_newest, Config).
consumer_group_delivers(Config) -> run_case(consumer_group_delivers, Config).
consumer_group_commits_and_resumes(Config) ->
    run_case(consumer_group_commits_and_resumes, Config).
consumer_group_two_members(Config) -> run_case(consumer_group_two_members, Config).
leave_group_frees_membership(Config) ->
    run_case(leave_group_frees_membership, Config).
compression_gzip_accepted_snappy_refused(Config) ->
    run_case(compression_gzip_accepted_snappy_refused, Config).
idempotent_producer(Config) -> run_case(idempotent_producer, Config).

%% The one case that demands credentials: the broker refuses every request
%% until PLAIN authentication succeeds, so a passing run also proves the gate
%% is enforced (the driver independently checks that a wrong password fails).
sasl_plain_auth(Config) ->
    ok = application:set_env(broker_security, require_auth, [<<"kafka">>]),
    run_case(sasl_plain_auth, Config,
             ["--sasl-user", binary_to_list(?SASL_USER),
              "--sasl-password", binary_to_list(?SASL_PASSWORD)]).

run_case(Case, Config) ->
    run_case(Case, Config, []).

run_case(Case, Config, Extra) ->
    Driver = ?config(driver, Config),
    Port = ?config(kafka_port, Config),
    Broker = "127.0.0.1:" ++ integer_to_list(Port),
    ct:pal("[external-kafka-sarama] case=~p port=~p~n", [Case, Port]),
    Args = ["--broker", Broker, "--case", atom_to_list(Case)] ++ Extra,
    case run_exe(Driver, Args, ?DRIVER_TIMEOUT_MS) of
        {ok, Lines} ->
            lists:foreach(fun(Line) ->
                                  ct:pal("[external-kafka-sarama] ~ts", [Line])
                          end, Lines),
            ok;
        {error, Status, Lines} ->
            lists:foreach(fun(Line) ->
                                  ct:pal("[external-kafka-sarama] ~ts", [Line])
                          end, Lines),
            ct:fail({go_case_failed, Case, exit_status, Status, Lines})
    end.

%%%_* Toolchain discovery -----------------------------------------------------

%% The driver's module graph is pinned in `go.mod'/`go.sum' next to this suite.
%% It is built once per suite into `priv_dir'; a missing `go' or an offline
%% module cache turns into a skip, never a red gate.
toolchain(Config) ->
    case os:find_executable("go") of
        false ->
            {error, "go not installed; external Kafka sarama conformance is "
                    "skipped"};
        Go ->
            Dir = driver_dir(Config),
            Out = filename:join(?config(priv_dir, Config), "kafka_conformance"),
            case build_driver(Go, Dir, Out) of
                ok ->
                    {ok, [{go, Go}, {driver_dir, Dir}, {driver, Out}]};
                {error, Output} ->
                    {error, "go build of the Kafka conformance driver failed "
                            "(offline module cache?): " ++ Output}
            end
    end.

build_driver(Go, Dir, Out) ->
    Args = ["build", "-o", Out, "."],
    Env = [{"GOFLAGS", "-mod=mod"},
           {"GOPROXY", "off"},
           {"GOWORK", "off"}],
    Port = open_port({spawn_executable, Go},
                     [{args, Args},
                      {cd, Dir},
                      {env, Env},
                      exit_status,
                      stderr_to_stdout,
                      use_stdio,
                      binary,
                      {line, 4096}]),
    case collect(Port, [], 300000) of
        {ok, _Lines} ->
            case filelib:is_regular(Out) of
                true -> ok;
                false -> {error, "go build reported success but wrote no binary"}
            end;
        {error, Status, Lines} ->
            {error, io_lib:format("exit ~p: ~ts", [Status, Lines])}
    end.

driver_dir(Config) ->
    BeamDir = filename:dirname(code:which(?MODULE)),
    Candidates =
        [?config(data_dir, Config), BeamDir |
         [filename:join([Dir, "test", "conformance", "kafka", "external"])
          || Dir <- ancestors(BeamDir)]],
    case [D || D <- Candidates,
               filelib:is_regular(filename:join(D, "go.mod"))] of
        [Dir | _] ->
            Dir;
        [] ->
            ct:fail({kafka_sarama_driver_dir_not_found, Candidates})
    end.

ancestors(Dir) ->
    Parts = filename:split(Dir),
    case length(Parts) =< 1 of
        true -> [Dir];
        false -> [Dir | ancestors(filename:join(lists:droplast(Parts)))]
    end.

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

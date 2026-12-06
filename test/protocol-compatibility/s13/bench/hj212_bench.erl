%% @doc S13 capacity bench: drive the real HJ 212 TCP listener with real TCP
%% clients and record the numbers the S13 closeout asks for.
%%
%% Why HJ 212 and not the other five: it is the only S13 family that both
%% accepts a real TCP uplink AND answers it (CN=9014, the A bit), so one
%% harness can measure admission cost, request/response round-trip, concurrent
%% request throughput, the bare broker sink, and end-to-end ingest-to-delivery
%% without a second device simulator. The other five are structurally the same
%% front-end (ranch listener -> <proto>_conn -> <proto>_publish -> same kernel
%% seam) and their numbers differ only by codec cost, which is the smallest
%% term here.
%%
%% This is NOT part of `rebar3 ct': it boots a broker node in-process, runs the
%% matrix, writes raw JSON to `results/', and stops. Nothing binds a fixed port;
%% the listener uses `port => 0' and everything stays on loopback.
%%
%% The frames are built with the app's own `hj212_codec:encode/1', so the bytes
%% on the wire are the bytes a station would send (length + CRC are computed,
%% never hand-written).
-module(hj212_bench).

-export([main/0, run/1]).

-define(MN, <<"010000A8900016F000169DC0">>).
-define(DEST, <<"hj212/", ?MN/binary, "/2011">>).
-define(REF, hj212_bench).
-define(TENANT, <<"t0">>).

main() ->
    Opts = #{connects => i("BENCH_CONNECTS", 100),
             rtt_samples => i("BENCH_RTT", 500),
             concurrency_levels => levels(os:getenv("BENCH_CONC", "1,8,32")),
             requests_per_worker => i("BENCH_REQ_PER_WORKER", 100),
             publish_workers => i("BENCH_PUB_WORKERS", 8),
             publish_per_worker => i("BENCH_PUB_PER_WORKER", 2000),
             noack_frames => i("BENCH_NOACK", 5000),
             codec_frames => i("BENCH_CODEC", 20000),
             out_dir => out_dir()},
    run(Opts),
    init:stop().

out_dir() ->
    case os:getenv("BENCH_RESULTS") of
        false -> filename:join(beam_dir(), "results");
        "" -> filename:join(beam_dir(), "results");
        P -> P
    end.

beam_dir() ->
    case code:which(?MODULE) of
        Path when is_list(Path) -> filename:dirname(Path);
        _ -> "."
    end.

run(Opts) ->
    OutDir = maps:get(out_dir, Opts),
    ok = filelib:ensure_dir(filename:join(OutDir, "x")),
    Broker = boot_broker(),
    try
        Port = maps:get(port, Broker),
        io:format("[bench] hj212 listener up on 127.0.0.1:~p~n", [Port]),
        Pool = frame_pool(256),
        Matched0 = #{
          "generated_at" => iso8601(),
          "otp_release" => list_to_binary(erlang:system_info(otp_release)),
          "protocol" => <<"hj212">>,
          "transport" => <<"tcp">>,
          "partition_count" => maps:get(partitions, Broker),
          "connect" => connect_bench(Port, Pool, maps:get(connects, Opts)),
          "rtt" => rtt_bench(Port, Pool, maps:get(rtt_samples, Opts)),
          "throughput" => throughput_bench(Port, Pool, Opts),
          "publish" => publish_bench(maps:get(publish_workers, Opts),
                                     maps:get(publish_per_worker, Opts)),
          "codec" => codec_bench(Pool, maps:get(codec_frames, Opts))
        },
        %% The ingest-to-delivery number needs `respond_uplink => false' so the
        %% station can pipeline frames without the listener's send-blocking on
        %% an unread response buffer. Restart the listener for that one section.
        NoAck = noack_bench(maps:get(noack_frames, Opts)),
        Matched = Matched0#{ "noack_throughput" => NoAck },
        File = filename:join(OutDir, "hj212_capacity.json"),
        ok = file:write_file(File, json(Matched)),
        io:format("[bench] wrote ~s~n", [File]),
        print_summary(Matched)
    after
        stop_broker(Broker)
    end.

%%%_* Broker boot ---------------------------------------------------------

boot_broker() ->
    DataDir = filename:join([tmp_root(), "data-" ++ atom_to_list(node())]),
    _ = file:del_dir_r(DataDir),
    ok = filelib:ensure_dir(filename:join([DataDir, "x"])),
    lists:foreach(fun(App) -> _ = application:load(App) end,
                  [broker_storage, broker_router, broker_queue,
                   broker_subscription, broker_retain, broker_event,
                   broker_security, broker_proto_hj212]),
    ok = application:set_env(broker_storage, backend, broker_storage_wal),
    ok = application:set_env(broker_storage, data_dir, DataDir),
    ok = application:set_env(broker_storage, wal, #{require_durable_fs => false}),
    Partitions = 1,
    ok = application:set_env(broker_queue, partitions, Partitions),
    ok = application:set_env(broker_router, partitions, Partitions),
    ok = application:set_env(broker_subscription, data_dir, DataDir),
    ok = application:set_env(broker_retain, data_dir, DataDir),
    ok = application:set_env(broker_security, users, []),
    ok = application:set_env(broker_security, acl, allow),
    ok = application:set_env(broker_security, default_tenant, ?TENANT),
    ok = application:set_env(broker_security, require_auth, []),
    ok = application:set_env(broker_proto_hj212, enabled, true),
    ok = application:set_env(broker_proto_hj212, respond_uplink, true),
    ok = application:set_env(broker_proto_hj212, idle_timeout_ms, 300000),
    ok = application:set_env(broker_proto_hj212, max_connections, 100000),
    ok = application:set_env(broker_proto_hj212, listeners,
                             [#{port => 0, ref => ?REF, num_acceptors => 32}]),
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = create_partitions(),
    {ok, _} = application:ensure_all_started(broker_proto_hj212),
    #{port => listener_port(), partitions => Partitions}.

stop_broker(_Broker) ->
    _ = application:stop(broker_proto_hj212),
    _ = application:stop(broker_retain),
    _ = application:stop(broker_security),
    _ = application:stop(broker_event),
    _ = application:stop(broker_subscription),
    _ = application:stop(broker_queue),
    _ = application:stop(broker_router),
    _ = application:stop(broker_storage),
    ok.

create_partitions() ->
    lists:foreach(fun(P) ->
                          case broker_queue:create_partition(P) of
                              ok -> ok;
                              {error, {already_exists, P}} -> ok;
                              {error, Other} -> exit({create_partition, P, Other})
                          end
                  end, broker_queue:partition_ids()).

listener_port() ->
    {_Ip, Port} = ranch:get_addr(?REF),
    Port.

%%%_* Frames --------------------------------------------------------------

%% A pool of distinct, valid frames. Distinct because the bench must not rely on
%% any dedup window being off; replay of the exact same bytes is legal but a
%% pool keeps each measurement honest if one is ever switched on.
frame_pool(N) ->
    list_to_tuple([frame(I) || I <- lists:seq(1, N)]).

frame(I) ->
    Segment = iolist_to_binary(
                ["QN=20240101123045", integer_to_list(I),
                 ";ST=32;CN=2011;PW=123456;MN=", ?MN,
                 ";Flag=5;CP=&&DataTime=20240101123045;"
                 "a21001-Rtd=25.40,a21001-Flag=N&&"]),
    hj212_codec:encode(#{segment => Segment}).

pick(Pool, I) ->
    element((I rem tuple_size(Pool)) + 1, Pool).

%%%_* Connect admission ----------------------------------------------------

%% Sequential connect -> one frame -> one answer -> close. This is the cost of
%% admitting one new station and serving its first frame; per_sec is the
%% theoretical cold-start admission rate (serial accept + first decode).
connect_bench(Port, Pool, N) ->
    Times = [element(1, timer:tc(fun() -> connect_once(Port, pick(Pool, I)) end))
             || I <- lists:seq(1, N)],
    #{"count" => N,
      "mean_us" => mean(Times),
      "p50_us" => percentile(Times, 50),
      "p95_us" => percentile(Times, 95),
      "max_us" => lists:max(Times),
      "per_sec" => rate(N, sum(Times))}.

connect_once(Port, Frame) ->
    case gen_tcp:connect({127, 0, 0, 1}, Port, [binary, {active, false},
                                                {nodelay, true}]) of
        {ok, S} ->
            _ = send_recv(S, Frame),
            gen_tcp:close(S);
        {error, _} ->
            ok
    end.

%%%_* Request round-trip ---------------------------------------------------

%% Steady-state uplink->answer cost on one long-lived connection. The connect
%% cost is excluded by keeping the socket open across all samples.
rtt_bench(Port, Pool, Samples) ->
    {ok, S} = connect(Port),
    Times = [element(1, timer:tc(fun() -> send_recv(S, pick(Pool, I)) end))
             || I <- lists:seq(1, Samples)],
    gen_tcp:close(S),
    #{"samples" => Samples,
      "p50_us" => percentile(Times, 50),
      "p95_us" => percentile(Times, 95),
      "max_us" => lists:max(Times),
      "mean_us" => mean(Times)}.

%%%_* Concurrent throughput ------------------------------------------------

%% N workers, each on its own connection, each running K synchronous
%% send->answer cycles. Connections are opened and warmed BEFORE the clock
%% starts (a barrier), so this measures request throughput, not admission
%% (that is `connect_bench').
throughput_bench(Port, Pool, Opts) ->
    K = maps:get(requests_per_worker, Opts),
    maps:from_list(
      [{integer_to_list(W),
        throughput_level(Port, Pool, W, K)}
       || W <- maps:get(concurrency_levels, Opts)]).

throughput_level(Port, Pool, W, K) ->
    Parent = self(),
    Workers = [spawn_monitor(fun() -> thr_worker(Parent, Port, Pool, K) end)
               || _ <- lists:seq(1, W)],
    Pids = [Pid || {Pid, _Ref} <- Workers],
    Ready = wait_ready(W),
    T0 = erlang:monotonic_time(microsecond),
    [Pid ! go || Pid <- Ready],
    Results = [wait_done(Pid) || Pid <- Pids],
    T1 = erlang:monotonic_time(microsecond),
    Wall = T1 - T0,
    {Errors, Times} = sum_results(Results),
    Requests = W * K,
    #{"workers" => W,
      "req_per_worker" => K,
      "requests" => Requests,
      "errors" => Errors,
      "wall_us" => Wall,
      "req_per_sec" => rate(Requests - Errors, Wall),
      "p50_us" => percentile(Times, 50),
      "p95_us" => percentile(Times, 95),
      "mean_us" => mean(Times),
      "max_us" => case Times of [] -> 0; _ -> lists:max(Times) end}.

thr_worker(Parent, Port, Pool, K) ->
    case connect(Port) of
        {ok, S} ->
            Parent ! {ready, self()},
            receive go -> ok end,
            {Errors, Times} = do_requests(S, Pool, K, 0, []),
            gen_tcp:close(S),
            Parent ! {done, self(), {Errors, Times}};
        {error, Reason} ->
            Parent ! {ready, self()},
            receive go -> ok end,
            Parent ! {done, self(), {K, {error, Reason}}}
    end.

do_requests(_S, _Pool, 0, Errors, Times) -> {Errors, Times};
do_requests(S, Pool, K, Errors, Times) ->
    T0 = erlang:monotonic_time(microsecond),
    Result = send_recv(S, pick(Pool, K)),
    T1 = erlang:monotonic_time(microsecond),
    Us = max(1, T1 - T0),
    case Result of
        {ok, _} -> do_requests(S, Pool, K - 1, Errors, [Us | Times]);
        {error, _} -> do_requests(S, Pool, K - 1, Errors + 1, Times)
    end.

wait_ready(0) -> [];
wait_ready(N) ->
    receive {ready, Pid} -> [Pid | wait_ready(N - 1)]
    after 30000 -> exit({bench, ready_timeout, N}) end.

wait_done(Pid) ->
    receive
        {done, Pid, Result} -> Result;
        {'DOWN', _, process, Pid, Reason} -> {1, {error, {down, Reason}}}
    after 30000 -> {1, {error, done_timeout}}
    end.

sum_results(Results) ->
    lists:foldl(fun({E, T}, {Ea, Ta}) when is_list(T) ->
                        {Ea + E, Ta ++ T};
                   ({E, _Other}, {Ea, Ta}) ->
                        {Ea + E, Ta}
                end, {0, []}, Results).

%%%_* Bare broker sink -----------------------------------------------------

%% `hj212_publish:publish/1' directly, no socket and no subscription: the cost
%% of getting one decoded frame into the queue. Isolates the kernel sink from
%% the conn process and the response encode/send.
publish_bench(W, K) ->
    Packets = packet_pool(256),
    Parent = self(),
    Workers = [spawn_monitor(fun() -> pub_worker(Parent, Packets, K) end)
               || _ <- lists:seq(1, W)],
    Pids = [Pid || {Pid, _Ref} <- Workers],
    T0 = erlang:monotonic_time(microsecond),
    Results = [wait_done(Pid) || Pid <- Pids],
    Wall = max(1, erlang:monotonic_time(microsecond) - T0),
    {Errors, _Times} = sum_results(Results),
    Total = W * K,
    #{"workers" => W,
      "pub_per_worker" => K,
      "publishes" => Total,
      "errors" => Errors,
      "wall_us" => Wall,
      "pub_per_sec" => rate(Total - Errors, Wall)}.

pub_worker(Parent, Packets, K) ->
    {Errors, _} = lists:foldl(
                    fun(I, {E, _}) ->
                            Res = try hj212_publish:publish(pick(Packets, I))
                                  catch _:_ -> error
                                  end,
                            case Res of
                                ok -> {E, ok};
                                _ -> {E + 1, ok}
                            end
                    end, {0, ok}, lists:seq(1, K)),
    Parent ! {done, self(), {Errors, ok}}.

packet_pool(N) ->
    list_to_tuple([packet(I) || I <- lists:seq(1, N)]).

packet(I) ->
    {ok, Packet, <<>>} = hj212_codec:decode(frame(I)),
    Packet.

%%%_* Pure codec ------------------------------------------------------------

%% The front-end's own CPU cost, with no socket, no kernel, no disk. This is the
%% only term S13 actually added; everything above is dominated by the durable
%% append's fsync. Measured the way the listener uses it: one frame at a time,
%% the packet handed to publish and dropped -- nothing is retained, so this is
%% CPU, not GC of a 50k-element result list. Decode is per uplink; encode is the
%% `CN=9014' answer.
codec_bench(Pool, N) ->
    Indexes = lists:seq(1, N),
    {DecUs, _} = timer:tc(fun() ->
                                  lists:foreach(
                                    fun(I) ->
                                            _ = hj212_codec:decode(pick(Pool, I))
                                    end, Indexes)
                          end),
    EncPool = list_to_tuple([packet_of(Pool, I) || I <- lists:seq(1, 1000)]),
    {EncUs, _} = timer:tc(fun() ->
                                  lists:foreach(
                                    fun(I) ->
                                            _ = hj212_codec:encode(pick(EncPool, I))
                                    end, Indexes)
                          end),
    #{"frames" => N,
      "decode_us_per_frame" => DecUs / N,
      "decode_per_sec" => rate(N, DecUs),
      "encode_us_per_frame" => EncUs / N,
      "encode_per_sec" => rate(N, EncUs)}.

packet_of(Pool, I) ->
    {ok, Packet, <<>>} = hj212_codec:decode(pick(Pool, I)),
    Packet.

%%%_* End-to-end ingest -> delivery ----------------------------------------

%% With `respond_uplink => false' the station can pipeline K frames and the
%% listener never blocks on send. A subscriber is attached to the frame's
%% destination; the run is timed from the first byte sent to the Kth delivery.
%% This is the number that matters operationally: frames/second a single
%% listener can ingest and land in the broker.
noack_bench(K) ->
    restart_noack(),
    Port = listener_port(),
    ok = subscribe_live(),
    {ok, S} = connect(Port),
    Pool = frame_pool(256),
    T0 = erlang:monotonic_time(microsecond),
    ok = send_all(S, Pool, K),
    Delivered = drain_deliveries(K, 0),
    T1 = erlang:monotonic_time(microsecond),
    gen_tcp:close(S),
    Wall = max(1, T1 - T0),
    #{"frames_sent" => K,
      "frames_delivered" => Delivered,
      "wall_us" => Wall,
      "frames_per_sec" => rate(Delivered, Wall)}.

restart_noack() ->
    _ = application:stop(broker_proto_hj212),
    ok = application:set_env(broker_proto_hj212, respond_uplink, false),
    ok = application:set_env(broker_proto_hj212, listeners,
                             [#{port => 0, ref => ?REF, num_acceptors => 32}]),
    {ok, _} = application:ensure_all_started(broker_proto_hj212).

subscribe_live() ->
    {ok, _} = broker_subscription:join(shared, ?DEST, <<"hj212-bench">>, ?DEST,
                                       0, ?TENANT, #{anchor => tail}),
    {ok, _} = broker_subscription:attach(<<"hj212-bench">>, self(), false),
    ok.

send_all(_S, _Pool, 0) -> ok;
send_all(S, Pool, K) ->
    ok = gen_tcp:send(S, pick(Pool, K)),
    send_all(S, Pool, K - 1).

drain_deliveries(0, Acc) -> Acc;
drain_deliveries(Left, Acc) ->
    receive
        {broker_deliver, _ClientId, _QoS, _Refs, {_P, _O, _Msg}} ->
            drain_deliveries(Left - 1, Acc + 1)
    after 30000 ->
            Acc
    end.

%%%_* Client primitives ----------------------------------------------------

connect(Port) ->
    gen_tcp:connect({127, 0, 0, 1}, Port, [binary, {active, false},
                                           {nodelay, true}]).

send_recv(S, Frame) ->
    case gen_tcp:send(S, Frame) of
        ok -> recv_frame(S, <<>>);
        {error, Reason} -> {error, Reason}
    end.

%% Accumulate until one whole HJ 212 frame is present (a small response can
%% still arrive split, loopback or not).
recv_frame(S, Acc) ->
    case hj212_codec:frame_size(Acc) of
        {ok, Total} when byte_size(Acc) >= Total ->
            {ok, binary:part(Acc, 0, Total)};
        _ ->
            case gen_tcp:recv(S, 0, 5000) of
                {ok, Bin} -> recv_frame(S, <<Acc/binary, Bin/binary>>);
                {error, Reason} -> {error, Reason}
            end
    end.

%%%_* Stats ---------------------------------------------------------------

mean([]) -> 0;
mean(Xs) -> sum(Xs) div length(Xs).

sum(Xs) -> lists:sum(Xs).

rate(_N, 0) -> 0;
rate(N, Us) -> round(N * 1000000 / Us).

percentile(Xs, P) ->
    Sorted = lists:sort(Xs),
    N = length(Sorted),
    case N of
        0 -> 0;
        _ ->
            Rank = max(1, round(N * P / 100)),
            lists:nth(Rank, Sorted)
    end.

%%%_* JSON ----------------------------------------------------------------

json(M) when is_map(M) ->
    Pairs = [["  ", quote(K), ": ", json(V)]
             || {K, V} <- lists:sort(maps:to_list(M))],
    ["{\n", join(Pairs, ",\n"), "\n}\n"];
json(L) when is_list(L) ->
    ["[", join([json(E) || E <- L], ", "), "]"];
json(B) when is_binary(B) -> quote(B);
json(N) when is_integer(N) -> integer_to_list(N);
json(F) when is_float(F) -> float_to_list(F, [{decimals, 3}]);
json(A) when is_atom(A) -> quote(atom_to_binary(A, utf8)).

quote(S) ->
    Bin = to_binary(S),
    Esc = << <<(escape(C))/binary>> || <<C>> <= Bin >>,
    [$", Esc, $"].

to_binary(B) when is_binary(B) -> B;
to_binary(L) when is_list(L) -> list_to_binary(L);
to_binary(A) when is_atom(A) -> atom_to_binary(A, utf8).

escape($") -> <<"\\\"">>;
escape($\\) -> <<"\\\\">>;
escape($\n) -> <<"\\n">>;
escape($\r) -> <<"\\r">>;
escape($\t) -> <<"\\t">>;
escape(C) -> <<C>>.

join([], _Sep) -> "";
join([X], _Sep) -> X;
join([X | Xs], Sep) -> [X, Sep, join(Xs, Sep)].

iso8601() ->
    {{Y, Mo, D}, {H, Mi, Sc}} = calendar:universal_time(),
    unicode:characters_to_binary(
      io_lib:format("~4..0w-~2..0w-~2..0wT~2..0w:~2..0w:~2..0wZ",
                    [Y, Mo, D, H, Mi, Sc])).

print_summary(M) ->
    C = maps:get("connect", M),
    R = maps:get("rtt", M),
    io:format("[bench] connect per_sec=~p p50_us=~p p95_us=~p~n",
              [maps:get("per_sec", C), maps:get("p50_us", C),
               maps:get("p95_us", C)]),
    io:format("[bench] rtt p50_us=~p p95_us=~p~n",
              [maps:get("p50_us", R), maps:get("p95_us", R)]),
    [io:format("[bench] conc=~s req_per_sec=~p errors=~p~n",
               [K, maps:get("req_per_sec", V), maps:get("errors", V)])
     || {K, V} <- lists:sort(maps:to_list(maps:get("throughput", M)))],
    P = maps:get("publish", M),
    io:format("[bench] publish per_sec=~p errors=~p~n",
              [maps:get("pub_per_sec", P), maps:get("errors", P)]),
    N = maps:get("noack_throughput", M),
    io:format("[bench] noack frames_per_sec=~p delivered=~p/~p~n",
              [maps:get("frames_per_sec", N), maps:get("frames_delivered", N),
               maps:get("frames_sent", N)]),
    K = maps:get("codec", M),
    io:format("[bench] codec decode=~.3f us/frame encode=~.3f us/frame~n",
              [maps:get("decode_us_per_frame", K),
               maps:get("encode_us_per_frame", K)]).

%%%_* Misc ----------------------------------------------------------------

i(Key, Default) ->
    case os:getenv(Key) of
        false -> Default;
        "" -> Default;
        S -> list_to_integer(S)
    end.

levels(false) -> [1, 8, 32];
levels("") -> [1, 8, 32];
levels(S) -> [list_to_integer(X) || X <- string:tokens(S, ",")].

tmp_root() ->
    case os:getenv("BENCH_DATA") of
        false -> filename:join([home(), ".cache/unified-mq-bench/s13-hj212"]);
        P -> P
    end.

%% The write path is fsync-bound, so the WAL MUST live on a real, durable
%% filesystem. `/tmp` is `tmpfs` on many hosts (including the S11-C dev box),
%% and a benchmark there measures RAM, not the fsync the store actually pays.
home() ->
    case os:getenv("HOME") of
        false -> "/tmp";
        H -> H
    end.
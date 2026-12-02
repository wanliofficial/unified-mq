%% @doc S11-E capacity bench: drive the real CoAP-over-OSCORE listener with a
%% real Erlang client and record the numbers the design asks for, side by side
%% with the transports it is usually compared against (plain UDP, DTLS-PSK,
%% DTLS+OSCORE).
%%
%% Why an Erlang client: the point is to measure the listener's dispatch path,
%% including `coap_oscore' (AEAD + replay window + optional fsync) and
%% `broker_security', on the same node with the same broker. A Python or external
%% client could not inject the exact OSCORE option + Partial IV the codec needs,
%% and could not be pointed at four listeners on one broker at once.
%%
%% NOT part of `rebar3 ct': it boots broker nodes in-process, runs the matrix,
%% writes raw JSON to `results/', and stops. Nothing binds a fixed port; every
%% listener uses `port => 0'.
%%
%% The replay window is the one place OSCORE throughput can quietly self-throttle:
%% every request needs a Partial IV the broker has not seen, and the window only
%% remembers the last `replay_window' (32) values. So each concurrency worker gets
%% its OWN context (its own kid) and its own sequence space -- exactly what a real
%% device fleet looks like (one context per device) -- rather than sharing one
%% context and fighting over one 32-slot window. A single-connection RTT uses one
%% context sequentially. This is documented rather than hidden.
-module(oscore_bench).

-export([main/0, run/1]).

-define(HOST, {127, 0, 0, 1}).
-define(PSK_LABEL, <<"unifiedmq-coaps-psk">>).
-define(REALM, <<"unifiedmq">>).
-define(OSCORE_MASTER_SECRET, "0102030405060708090a0b0c0d0e0f10").
-define(OSCORE_MASTER_SALT, "9e7ca92223786340").
%% The broker's own sender id in every server context; the client's id differs
%% per worker so no two workers share a replay window.
-define(BROKER_ID, 1).

%%%_* Entry ---------------------------------------------------------------

main() ->
    Opts = #{rtt_samples => i("BENCH_RTT", 500),
             concurrency_levels => levels(os:getenv("BENCH_CONC", "1,8,32")),
             requests_per_worker => i("BENCH_REQ_PER_WORKER", 100),
             payload_bytes => i("BENCH_PAYLOAD", 64),
             flush_advances => i("BENCH_OSCORE_FLUSH", 1),
             out_dir => out_dir()},
    run(Opts),
    init:stop().

%% The bench is launched with the repo as CWD, so a bare `results' would land at
%% the repo root. Anchor it to this module's own directory instead.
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
    Levels = maps:get(concurrency_levels, Opts),
    MaxWorkers = lists:max([1 | Levels]),
    %% Broker A: the four transports side by side. The two OSCORE-bearing
    %% listeners use disjoint kids (02 for plain-UDP OSCORE, 03 for DTLS+OSCORE)
    %% so their replay windows never share state.
    BrokerA = boot_broker(MaxWorkers, #{oscore_flush_advances => 64}),
    try
        PortsA = maps:get(ports, BrokerA),
        io:format("[bench] broker A up: oscore=~p plaintext=~p dtls_psk=~p "
                  "dtls_oscore=~p~n",
                  [maps:get(oscore, PortsA), maps:get(plaintext, PortsA),
                   maps:get(dtls_psk, PortsA), maps:get(dtls_oscore, PortsA)]),
        MatrixA = #{
          "generated_at" => iso8601(),
          "otp_release" => list_to_binary(erlang:system_info(otp_release)),
          "configurations" => #{
            "plaintext" => config(maps:get(plaintext, PortsA), Opts, false),
            "oscore" => config(maps:get(oscore, PortsA), Opts, true),
            "dtls_psk" => dtls_config(maps:get(dtls_psk, PortsA), Opts),
            "dtls_oscore" => dtls_oscore_config(maps:get(dtls_oscore, PortsA),
                                                Opts, MaxWorkers)}},
        FileA = filename:join(OutDir, "oscore_capacity.json"),
        ok = file:write_file(FileA, json(MatrixA)),
        io:format("[bench] wrote ~s~n", [FileA]),
        print_summary(MatrixA)
    after
        stop_broker(BrokerA)
    end,
    %% Broker B: OSCORE with `oscore_flush_advances => 1', i.e. an fsync after
    %% every accepted request. This is the high-durance end of the durability /
    %% throughput trade-off the design names (spec §8.3), measured rather than
    %% asserted.
    BrokerB = boot_broker(MaxWorkers, #{oscore_flush_advances =>
                                        maps:get(flush_advances, Opts)}),
    try
        Port = maps:get(oscore, maps:get(ports, BrokerB)),
        io:format("[bench] broker B up (flush_advances=~p): oscore=~p~n",
                  [maps:get(flush_advances, Opts), Port]),
        MatrixB = #{
          "generated_at" => iso8601(),
          "otp_release" => list_to_binary(erlang:system_info(otp_release)),
          "configurations" => #{
            "oscore_flush1" => config(Port, Opts, true)}},
        FileB = filename:join(OutDir, "oscore_flush_capacity.json"),
        ok = file:write_file(FileB, json(MatrixB)),
        io:format("[bench] wrote ~s~n", [FileB]),
        print_summary(MatrixB)
    after
        stop_broker(BrokerB)
    end.

%% One configuration's slice of the matrix: single-connection RTT plus the
%% concurrency sweep. `Oscore' selects the protected client path.
config(Port, Opts, Oscore) ->
    #{"rtt" => rtt_bench(Port, maps:get(rtt_samples, Opts),
                         maps:get(payload_bytes, Opts), Oscore),
      "throughput" => throughput_bench(Port, Opts, Oscore)}.

%%%_* Broker boot ---------------------------------------------------------

%% Boot the real applications so the numbers include the actual dispatch path:
%% broker_queue/retain/router, the listener, and the OSCORE store.
boot_broker(MaxWorkers, Extra) ->
    os:putenv("BENCH_RUN", integer_to_list(erlang:unique_integer([positive]))),
    DataDir = filename:join([tmp_root(), "data-" ++ atom_to_list(node())]),
    _ = file:del_dir_r(DataDir),
    ok = filelib:ensure_dir(filename:join([DataDir, "x"])),
    lists:foreach(fun(App) -> _ = application:load(App) end,
                  [broker_storage, broker_router, broker_queue,
                   broker_subscription, broker_retain, broker_event,
                   broker_security, broker_proto_coap]),
    {ok, _} = application:ensure_all_started(ssl),
    ok = application:set_env(broker_storage, backend, broker_storage_wal),
    ok = application:set_env(broker_storage, data_dir, DataDir),
    ok = application:set_env(broker_storage, wal, #{require_durable_fs => false}),
    ok = application:set_env(broker_queue, partitions, 2),
    ok = application:set_env(broker_router, partitions, 2),
    ok = application:set_env(broker_subscription, data_dir, DataDir),
    ok = application:set_env(broker_retain, data_dir, DataDir),
    ok = application:set_env(broker_event, policy, pass_through),
    ok = application:set_env(broker_security, acl, allow),
    ok = application:set_env(broker_security, require_auth, []),
    ok = application:set_env(broker_security, coaps, #{realm => ?REALM}),
    Users = bench_users(MaxWorkers),
    ok = application:set_env(broker_security, users, Users),
    ok = application:set_env(broker_proto_coap, enabled, true),
    %% The OSCORE store's replay windows are durable: it writes them under
    %% `broker_proto_coap.data_dir/oscore'. Leaving that at the default "data"
    %% would carry windows across bench runs, so a second run with the same
    %% kids would replay the first run's PIVs and (correctly) get 4.01. Point
    %% it at the per-run DataDir that `boot_broker/2' just wiped.
    ok = application:set_env(broker_proto_coap, data_dir, DataDir),
    [OscPort, PlainPort, DtlsPort, DtlsOscPort] = free_ports(4),
    ok = application:set_env(broker_proto_coap, listeners,
                             [#{port => OscPort, oscore => required},
                              #{port => PlainPort},
                              #{port => DtlsPort, transport => dtls},
                              #{port => DtlsOscPort, transport => dtls,
                                oscore => required}]),
    ok = application:set_env(broker_proto_coap, resources, []),
    ok = application:set_env(broker_proto_coap, max_dtls_sessions, 4096),
    ok = application:set_env(broker_proto_coap, dtls_max_sessions_per_principal,
                             4096),
    ok = application:set_env(broker_proto_coap, max_requests_per_second,
                             max_request_rate()),
    ok = application:set_env(broker_proto_coap, max_endpoints, 100000),
    ok = application:set_env(broker_proto_coap, max_message_bytes, 65535),
    Flush = maps:get(oscore_flush_advances, Extra, 64),
    ok = application:set_env(broker_proto_coap, oscore_flush_advances, Flush),
    {ok, _} = application:ensure_all_started(broker_storage),
    create_partitions(),
    {ok, _} = application:ensure_all_started(broker_proto_coap),
    #{data_dir => DataDir, flush_advances => Flush,
      ports => #{oscore => OscPort, plaintext => PlainPort,
                 dtls_psk => DtlsPort, dtls_oscore => DtlsOscPort}}.

%% One OSCORE user per worker kid (so each worker owns a replay window), one
%% DTLS-PSK user per worker (so no principal hits a cap), plus the two fixed
%% OSCORE contexts the RTT/single-context paths use (kid 02 = plain-UDP OSCORE,
%% kid 03 = DTLS+OSCORE).
bench_users(MaxWorkers) ->
    OscUsers = [{worker_user(K), #{oscore => server_ctx(K)}}
                || K <- bench_kids(MaxWorkers)],
    PskUsers = [{psk_user(I), #{password => <<"bench-pw">>,
                                tenant_id => <<"bench">>}}
                || I <- lists:seq(1, max(1, MaxWorkers))],
    OscUsers ++ PskUsers.

server_ctx(PeerId) ->
    #{master_secret => ?OSCORE_MASTER_SECRET,
      master_salt => ?OSCORE_MASTER_SALT,
      id_context => "",
      local_id => kid_hex(?BROKER_ID),
      peer_id => kid_hex(PeerId),
      replay_window => 32}.

%% The store/context parser takes the RIDs as hex strings (the SUITE and the libcoop
%% conf both do), so encode the 16-bit kid as lowercase hex. 16 bits keeps the
%% worker ranges (100+I, 200+I) from overflowing a byte, and every (transport,
%% worker) still gets its own kid => its own replay window.
kid_hex(K) -> binary:encode_hex(<<K:16/big>>).

%% Kids are 16-bit so the worker ranges below cannot overflow a byte. Every
%% (transport, worker) gets its OWN kid, hence its own replay window: the UDP
%% OSCORE and DTLS+OSCORE paths must never share one, or a PIV accepted on one
%% would be a replay on the other. RTT uses 2 (UDP) / 3 (DTLS); the throughput
%% workers use 100+I and 200+I.
bench_kids(MaxWorkers) ->
    [2, 3]
        ++ [100 + I || I <- lists:seq(1, MaxWorkers)]
        ++ [200 + I || I <- lists:seq(1, MaxWorkers)].

worker_user(K) -> list_to_binary("w" ++ integer_to_list(K)).
psk_user(I) -> list_to_binary("p" ++ integer_to_list(I)).

stop_broker(_Broker) ->
    _ = application:stop(broker_proto_coap),
    _ = application:stop(broker_retain),
    _ = application:stop(broker_security),
    _ = application:stop(broker_event),
    _ = application:stop(broker_subscription),
    _ = application:stop(broker_queue),
    _ = application:stop(broker_router),
    _ = application:stop(broker_storage),
    ok.

create_partitions() ->
    lists:foreach(
      fun(P) ->
              case broker_queue:create_partition(P) of
                  ok -> ok;
                  {error, {already_exists, P}} -> ok
              end
      end, broker_queue:partition_ids()).

%% The supervisor names each listener child `{coap_listener, Port}', so four
%% `port => 0' specs collide on the same child id. Pre-allocate four distinct
%% free UDP ports (bound to 0.0.0.0 exactly as the listener will, then released)
%% and hand one to each spec; the configured port IS the bound port, so the map
%% returned by `boot_broker/2' is authoritative. The bind/close/bind window is a
%% tiny race, acceptable for a bench and far better than four way `port => 0'.
free_ports(N) ->
    Probed = [begin
                  {ok, S} = gen_udp:open(0, [binary]),
                  {ok, P} = inet:port(S),
                  {S, P}
              end || _ <- lists:seq(1, N)],
    lists:foreach(fun({S, _}) -> gen_udp:close(S) end, Probed),
    [P || {_, P} <- Probed].

%%%_* RTT ------------------------------------------------------------------

%% Single connection, sequential request/response: the steady-state cost of one
%% request on an open path, with handshake (DTLS) and connection setup excluded.
rtt_bench(Port, Samples, PayloadBytes, Oscore) ->
    Payload = binary:copy(<<"r">>, PayloadBytes),
    Ctx = case Oscore of true -> oscore_ctx(2); false -> undefined end,
    {ok, S} = gen_udp:open(0, [binary, {active, false}]),
    ok = seed(S, Port, <<"rtt">>, Payload, Oscore, Ctx, 1),
    %% Start at 2, not 1: `seed/6' already used Id 1 (PIV 1), and OSCORE rejects
    %% a reused Partial IV, so reusing 1 here would make the first sample a replay.
    Times = [element(1, timer:tc(fun() ->
                roundtrip(S, Port, Id, <<"rtt">>, Payload, Oscore, Ctx)
            end)) || Id <- lists:seq(2, Samples + 1)],
    gen_udp:close(S),
    #{"samples" => Samples,
      "payload_bytes" => PayloadBytes,
      "protected" => Oscore,
      "p50_us" => percentile(Times, 50),
      "p95_us" => percentile(Times, 95),
      "max_us" => lists:max(Times),
      "mean_us" => mean(Times)}.

roundtrip(S, Port, Id, Path, Payload, Oscore, Ctx) ->
    Bin = request_bytes(con, get, Id, Path, Payload, Oscore, Ctx),
    ok = gen_udp:send(S, ?HOST, Port, Bin),
    {ok, {_IP, _P, Reply}} = gen_udp:recv(S, 0, 5000),
    {ok, #{code := Code}} = coap_codec:decode(Reply),
    %% A 4.xx here would mean the bench is measuring replies it did not intend
    %% (a rejected PIV, a missing seed); fail loudly instead of reporting a fast
    %% "round-trip" that never reached the resource.
    case Code of
        {response, 2, _} -> Code;
        _ -> error({bench_roundtrip_failed, Code})
    end.

%% A PUT the GET can read, so a successful round-trip is a 2.05 and a failure is
%% visible as a non-2.xx rather than an empty body.
seed(S, Port, Path, Payload, Oscore, Ctx, SeedId) ->
    Bin = request_bytes(con, put, SeedId, Path, Payload, Oscore, Ctx),
    ok = gen_udp:send(S, ?HOST, Port, Bin),
    {ok, {_IP, _P, Reply}} = gen_udp:recv(S, 0, 5000),
    {ok, #{code := Code}} = coap_codec:decode(Reply),
    case Code of
        {response, 2, _} -> ok;
        _ -> error({bench_seed_failed, Code})
    end.

%%%_* Throughput ----------------------------------------------------------

%% N workers, each on its own UDP socket and its own OSCORE context (its own kid
%% => its own replay window), each firing `Requests' GETs. Sessions are
%% established (seeded) BEFORE timing so setup cost is not request cost.
throughput_bench(Port, Opts, Oscore) ->
    Levels = maps:get(concurrency_levels, Opts),
    Reqs = maps:get(requests_per_worker, Opts),
    Payload = binary:copy(<<"t">>, maps:get(payload_bytes, Opts)),
    Tagged = lists:zip(lists:seq(1, length(Levels)), Levels),
    maps:from_list(
      [{integer_to_list(N),
        concurrent_level(Port, N, Reqs, Payload, Oscore,
                         Idx * 1000000000)}
       || {Idx, N} <- Tagged]).

%% `Base' is a per-concurrency-level offset into the Partial IV space. The same
%% worker kid is reused across levels, and its replay window persists on the
%% broker, so each level must start its PIVs above every PIV the previous level
%% used -- otherwise level 2 would replay level 1 and the listener would (rightly)
%% answer 4.01. 1e9 per level x 1e6 per worker keeps every PIV well inside the
%% 5-byte OSCORE limit for any realistic matrix.
concurrent_level(Port, Workers, Reqs, Payload, Oscore, Base) ->
    Parent = self(),
    T0 = erlang:monotonic_time(microsecond),
    Pids = [spawn_monitor(fun() ->
                                  R = worker(Port, I, Workers, Reqs, Payload,
                                             Oscore, Base),
                                  Parent ! {done, self(), R}
                          end) || I <- lists:seq(1, Workers)],
    Results = collect(Pids),
    Elapsed = erlang:monotonic_time(microsecond) - T0,
    ok_and_errors(Results, Workers * Reqs, Elapsed).

%% One worker: its own socket, its own context (kid = 100+I on the UDP-OSCORE
%% path so it never shares a replay window with the DTLS+OSCORE workers), a
%% sequential GET loop. Returns {ok_count, error_count}.
worker(Port, I, _Workers, Reqs, Payload, Oscore, Base) ->
    Ctx = case Oscore of true -> oscore_ctx(100 + I); false -> undefined end,
    {ok, S} = gen_udp:open(0, [binary, {active, false}]),
    SeedId = Base + I * 1000000 + 1,
    ok = seed(S, Port, <<"tp">>, Payload, Oscore, Ctx, SeedId),
    R = worker_loop(S, Port, Base + I * 1000000 + 2, Reqs, Payload, Oscore, Ctx,
                    0, 0),
    gen_udp:close(S),
    R.

worker_loop(_S, _Port, _Id, 0, _Payload, _Oscore, _Ctx, Ok, Err) ->
    {Ok, Err};
worker_loop(S, Port, Id, N, Payload, Oscore, Ctx, Ok, Err) ->
    case safe(fun() -> roundtrip(S, Port, Id, <<"tp">>, Payload, Oscore, Ctx) end) of
        {response, 2, _} -> worker_loop(S, Port, Id + 1, N - 1, Payload,
                                        Oscore, Ctx, Ok + 1, Err);
        _ -> worker_loop(S, Port, Id + 1, N - 1, Payload, Oscore, Ctx, Ok, Err + 1)
    end.

%%%_* DTLS configs --------------------------------------------------------

dtls_config(Port, Opts) ->
    #{"rtt" => dtls_rtt(Port, maps:get(rtt_samples, Opts),
                        maps:get(payload_bytes, Opts)),
      "throughput" => dtls_throughput(Port, Opts)}.

dtls_oscore_config(Port, Opts, MaxWorkers) ->
    #{"rtt" => dtls_oscore_rtt(Port, maps:get(rtt_samples, Opts),
                               maps:get(payload_bytes, Opts), MaxWorkers),
      "throughput" => dtls_oscore_throughput(Port, Opts, MaxWorkers)}.

%% DTLS-PSK: reuse the proven ssl client from the S11-C bench.
dtls_rtt(Port, Samples, PayloadBytes) ->
    Payload = binary:copy(<<"d">>, PayloadBytes),
    S = dtls_connect(<<"p1">>, 1, Port, plain),
    {ok, _} = dtls_put(S, 1, <<"rtt">>, Payload),
    Times = [element(1, timer:tc(fun() -> dtls_get(S, Id, <<"rtt">>) end))
             || Id <- lists:seq(2, Samples + 1)],
    _ = ssl:close(S),
    #{"samples" => Samples, "protected" => true, "transport" => <<"dtls-psk">>,
      "p50_us" => percentile(Times, 50), "p95_us" => percentile(Times, 95),
      "max_us" => lists:max(Times), "mean_us" => mean(Times)}.

dtls_throughput(Port, Opts) ->
    Levels = maps:get(concurrency_levels, Opts),
    Reqs = maps:get(requests_per_worker, Opts),
    maps:from_list([{integer_to_list(N),
                      dtls_level(Port, N, Reqs)} || N <- Levels]).

%% Every DTLS session is established BEFORE the clock starts, one at a time
%% (the S11-C report's §3.3 method, `2026-11-16-s11c-dtls-capacity.md'). The
%% acceptor is deliberately serial, so N simultaneous ClientHellos would queue
%% behind the head and the rest would back off 1 s / 2 s / 4 s; timing that
%% measures handshake backoff, not request throughput. Handing each finished
%% session to its worker with `ssl:controlling_process/2' keeps request sending
%% inside the timed region and setup outside it.
dtls_level(Port, Workers, Reqs) ->
    Prepared = [begin
                    S = dtls_connect(psk_identity(I), 1000 + I, Port, plain),
                    {I, S}
                end || I <- lists:seq(1, Workers)],
    Parent = self(),
    T0 = erlang:monotonic_time(microsecond),
    Pids = [start_dtls_worker(Parent, S, (I * 1000000) + 2, Reqs)
            || {I, S} <- Prepared],
    Results = collect(Pids),
    Elapsed = erlang:monotonic_time(microsecond) - T0,
    ok_and_errors(Results, Workers * Reqs, Elapsed).

start_dtls_worker(Parent, S, Id, Reqs) ->
    {Pid, Ref} = spawn_monitor(fun() ->
                                      receive go -> ok end,
                                      R = dtls_worker(S, Id, Reqs),
                                      close_quietly(S),
                                      Parent ! {done, self(), R}
                              end),
    %% `S' was opened in this process, so the worker cannot `ssl:recv' from it
    %% until ownership moves. The `go' message above orders the handoff before
    %% the first receive.
    ok = ssl:controlling_process(S, Pid),
    Pid ! go,
    {Pid, Ref}.

dtls_worker(_S, _Id, 0) -> 0;
dtls_worker(S, Id, N) ->
    case safe(fun() -> dtls_get(S, Id, <<"tp">>) end) of
        {ok, _} -> 1 + dtls_worker(S, Id + 1, N - 1);
        _ -> dtls_worker(S, Id + 1, N - 1)
    end.

%% DTLS + OSCORE: an ssl session whose CoAP payloads are OSCORE-protected. The
%% ssl handshake gives the channel; OSCORE gives the end-to-end layer on top of
%% it (the "defense in depth" composition). Each worker uses its own kid (and
%% its own DTLS identity) so the replay windows stay disjoint.
dtls_oscore_rtt(Port, Samples, PayloadBytes, _MaxWorkers) ->
    Payload = binary:copy(<<"o">>, PayloadBytes),
    %% Kid 3, disjoint from the UDP-OSCORE RTT context (kid 2): a shared context
    %% would let one path's PIV be a replay on the other.
    Ctx = oscore_ctx(3),
    %% No plaintext warmup: the surface is OSCORE-required, so the seed below
    %% (a protected PUT) is the handshake's first real exchange.
    S = dtls_connect(<<"p1">>, 1, Port, none),
    ok = dtls_oscore_send(S, put, 1, <<"rtt">>, Payload, Ctx),
    Times = [element(1, timer:tc(fun() ->
                dtls_oscore_send(S, get, Id, <<"rtt">>, <<>>, Ctx)
            end)) || Id <- lists:seq(2, Samples + 1)],
    _ = ssl:close(S),
    #{"samples" => Samples, "protected" => true, "transport" => <<"dtls+oscore">>,
      "p50_us" => percentile(Times, 50), "p95_us" => percentile(Times, 95),
      "max_us" => lists:max(Times), "mean_us" => mean(Times)}.

dtls_oscore_throughput(Port, Opts, MaxWorkers) ->
    Levels = maps:get(concurrency_levels, Opts),
    Reqs = maps:get(requests_per_worker, Opts),
    Tagged = lists:zip(lists:seq(1, length(Levels)), Levels),
    maps:from_list([{integer_to_list(N),
                      dtls_oscore_level(Port, N, Reqs, MaxWorkers,
                                        Idx * 1000000000)}
                     || {Idx, N} <- Tagged]).

%% Same pre-establishment as `dtls_level/3', plus the protected seed PUT in the
%% untimed region: the DTLS+OSCORE listener is `oscore => required', so the seed
%% is the session's first real exchange and must not be counted as request cost.
dtls_oscore_level(Port, Workers, Reqs, _MaxWorkers, Base) ->
    Prepared = [begin
                    Ctx = oscore_ctx(200 + I),
                    S = dtls_connect(psk_identity(I), 1000 + I, Port, none),
                    SeedId = Base + I * 1000000 + 1,
                    ok = dtls_oscore_send(S, put, SeedId, <<"tp">>, <<>>, Ctx),
                    {I, S, Ctx}
                end || I <- lists:seq(1, Workers)],
    Parent = self(),
    T0 = erlang:monotonic_time(microsecond),
    Pids = [start_dtls_oscore_worker(Parent, S, Ctx, Base + (I * 1000000) + 2,
                                     Reqs)
            || {I, S, Ctx} <- Prepared],
    Results = collect(Pids),
    Elapsed = erlang:monotonic_time(microsecond) - T0,
    ok_and_errors(Results, Workers * Reqs, Elapsed).

start_dtls_oscore_worker(Parent, S, Ctx, Id, Reqs) ->
    {Pid, Ref} = spawn_monitor(fun() ->
                                      receive go -> ok end,
                                      R = dtls_oscore_worker(S, Id, Reqs, Ctx),
                                      close_quietly(S),
                                      Parent ! {done, self(), R}
                              end),
    ok = ssl:controlling_process(S, Pid),
    Pid ! go,
    {Pid, Ref}.

dtls_oscore_worker(_S, _Id, 0, _Ctx) -> 0;
dtls_oscore_worker(S, Id, N, Ctx) ->
    case safe(fun() -> dtls_oscore_send(S, get, Id, <<"tp">>, <<>>, Ctx) end) of
        ok -> 1 + dtls_oscore_worker(S, Id + 1, N - 1, Ctx);
        _ -> dtls_oscore_worker(S, Id + 1, N - 1, Ctx)
    end.

%% The DTLS+OSCORE request/response over ssl: seal the CoAP bytes, send them
%% through the channel, and wait for the protected reply. `ok' means a 2.xx
%% outer code came back.
dtls_oscore_send(S, Method, Id, Path, Payload, Ctx) ->
    Bin = request_bytes(con, Method, Id, Path, Payload, true, Ctx),
    ok = ssl:send(S, Bin),
    case ssl:recv(S, 0, 5000) of
        {ok, Reply} ->
            case coap_codec:decode(Reply) of
                {ok, #{code := {response, 2, _}}} -> ok;
                {ok, #{code := Got}} -> {error, {unexpected, Got}};
                _ -> {error, undecodable}
            end;
        Other -> {error, Other}
    end.

collect(Pids) ->
    [receive
         {done, P, R} ->
             receive {'DOWN', _, process, P, _} -> ok after 0 -> ok end,
             R;
         {'DOWN', _, process, P, Reason} -> {0, {client_crashed, Reason}}
     end || P <- [P || {P, _Ref} <- Pids]].

%% Fold a list of worker results into the report row. A UDP worker returns
%% {Ok, Err}; a DTLS worker returns its Ok count (an integer); a crashed worker
%% reports {0, {client_crashed, Reason}}. Anything not accounted as Ok is an error.
ok_and_errors(Results, Requests, Elapsed) ->
    Oks = [R || R <- Results, is_integer(R)]
        ++ [element(1, R) || R <- Results,
                           is_tuple(R), tuple_size(R) =:= 2,
                           is_integer(element(1, R))],
    Ok = lists:sum(Oks),
    #{"workers" => length(Results),
      "requests" => Requests,
      "ok" => Ok,
      "errors" => Requests - Ok,
      "wall_us" => Elapsed,
      "req_per_sec" => rate(Ok, Elapsed)}.

%%%_* OSCORE client -------------------------------------------------------

%% The client-side context: the server's key schedule with Sender/Recipient
%% swapped (local_id = the client's kid, peer_id = the broker id 01).
oscore_ctx(Kid) ->
    {ok, Ctx} = coap_oscore_context:from_map(
                  #{master_secret => ?OSCORE_MASTER_SECRET,
                    master_salt => ?OSCORE_MASTER_SALT,
                    id_context => <<>>,
                    local_id => kid_hex(Kid),
                    peer_id => kid_hex(?BROKER_ID)}),
    Ctx.

%% Build one CoAP request as bytes, protected when `Oscore'. The CoAP Message Id
%% is 16 bits (RFC 7252), while the OSCORE Partial IV is an up-to-5-byte
%% canonical/minimal-length integer: a 5-byte `<<0,0,0,0,1>>' is rejected as
%% `non_canonical_piv', so `binary:encode_unsigned/1' trims the leading zeros
%% (PIV 1 is the single byte <<1>>). The caller's `Id' is a monotonic counter
%% used for BOTH, so mask it down for the MID and encode it minimally for the
%% PIV. No two requests in a worker share an Id, so the dedup cache never
%% mistakes one for a retransmission.
request_bytes(con, get, Id, Path, Payload, true, Ctx) ->
    Piv = binary:encode_unsigned(Id),
    Req = (coap_codec:request(con, get, Id band 16#FFFF, [{uri_path, Path}]))
        #{payload => Payload},
    coap_codec:encode(coap_oscore:seal(Req, Ctx#{piv => Piv}));
request_bytes(con, put, Id, Path, Payload, true, Ctx) ->
    Piv = binary:encode_unsigned(Id),
    Req = (coap_codec:request(con, put, Id band 16#FFFF, [{uri_path, Path}]))
        #{payload => Payload},
    coap_codec:encode(coap_oscore:seal(Req, Ctx#{piv => Piv}));
request_bytes(Type, Method, Id, Path, Payload, false, _Ctx) ->
    coap_codec:encode((coap_codec:request(Type, Method, Id band 16#FFFF,
                                          [{uri_path, Path}]))
                      #{payload => Payload}).

%%%_* DTLS client (from the S11-C bench) -----------------------------------

dtls_connect(Identity, Id, Port, Warmup) ->
    Psk = psk(Identity, <<"bench-pw">>),
    Opts = [{protocol, dtls},
            {psk_identity, binary_to_list(Identity)},
            {ciphers, suites()},
            {user_lookup_fun, {fun(_, _, _) -> {ok, Psk} end, undefined}},
            {verify, verify_none},
            {reuseaddr, true},
            {mode, binary},
            {active, false}],
    case ssl:connect(?HOST, Port, Opts, 5000) of
        {ok, S} ->
            ok = warmup_send(S, Id, Warmup),
            S;
        Other -> exit({bench_connect_refused, connect, Other})
    end.

%% A plaintext warmup is right for the DTLS-PSK listener, and WRONG for the
%% DTLS+OSCORE one: that listener is `oscore => required', so a plain PUT is
%% correctly refused 4.01. The OSCORE paths seed with their own protected PUT
%% instead (`none'), which doubles as the liveness check.
warmup_send(S, Id, plain) ->
    case dtls_put(S, Id, <<"warmup">>, <<>>) of
        {ok, _} -> ok;
        Other -> _ = ssl:close(S),
                 exit({bench_connect_refused, warmup, Other})
    end;
warmup_send(_S, _Id, none) ->
    ok.

psk_identity(I) ->
    <<"p", (integer_to_binary(I))/binary>>.

dtls_put(S, Id, Path, Payload) ->
    Req = (coap_codec:request(con, put, Id, [{uri_path, Path}]))#{payload => Payload},
    ok = ssl:send(S, coap_codec:encode(Req)),
    dtls_expect(S, ack, {response, 2, 4}).

dtls_get(S, Id, Path) ->
    ok = ssl:send(S, coap_codec:encode(
                       coap_codec:request(con, get, Id, [{uri_path, Path}]))),
    dtls_expect(S, ack, {response, 2, 5}).

dtls_expect(S, Type, Code) ->
    case ssl:recv(S, 0, 5000) of
        {ok, Bin} ->
            case coap_codec:decode(Bin) of
                {ok, #{type := Type, code := Code}} -> {ok, ok};
                {ok, #{type := Type, code := Got}} -> {error, {wrong_code, Got}};
                {ok, _} -> {error, wrong_type};
                _ -> {error, undecodable}
            end;
        Other -> {error, Other}
    end.

psk(Identity, Password) ->
    crypto:hash(sha256, [?PSK_LABEL, 0, Identity, 0, ?REALM, 0, Password]).

suites() ->
    [S || S <- ssl:cipher_suites(anonymous, 'dtlsv1.2'),
          lists:member(maps:get(key_exchange, S, none), [psk, dhe_psk, ecdhe_psk]),
          lists:member(maps:get(cipher, S, none),
                       [aes_128_gcm, aes_256_gcm, aes_128_ccm, aes_256_ccm,
                        aes_128_ccm_8, aes_256_ccm_8])].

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

%% `try ... catch' behind a fun, because the bare `catch' expression is
%% deprecated and this file is compiled by the test profile (`warnings_as_errors')
%% since `test/' is copied into `_build/test/extras'.
safe(Fun) ->
    try Fun() catch _:_ -> error end.

close_quietly(S) ->
    try ssl:close(S) catch _:_ -> ok end,
    ok.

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
json(true) -> "true";
json(false) -> "false";
json(null) -> "null";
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
    [io:format("[bench] ~s rtt p50_us=~p p95_us=~p~n",
               [Name, maps:get("p50_us", R), maps:get("p95_us", R)])
     || {Name, C} <- maps:to_list(maps:get("configurations", M)),
        R <- [maps:get("rtt", C)]],
    [io:format("[bench] ~s conc=~s req_per_sec=~p ok=~p errors=~p~n",
               [Name, K, maps:get("req_per_sec", V), maps:get("ok", V),
                maps:get("errors", V)])
     || {Name, C} <- maps:to_list(maps:get("configurations", M)),
        {K, V} <- maps:to_list(maps:get("throughput", C))].

%%%_* Misc ----------------------------------------------------------------

i(Key, Default) ->
    case os:getenv(Key) of
        false -> Default;
        "" -> Default;
        S -> list_to_integer(S)
    end.

max_request_rate() -> 1000000.

levels(false) -> [1, 8, 32];
levels("") -> [1, 8, 32];
levels(S) -> [list_to_integer(X) || X <- string:tokens(S, ",")].

%% Where the broker's durable state lives. This MATTERS for the
%% `oscore_flush_advances => 1' variant: its whole point is one fsync per
%% accepted request, and fsync on tmpfs is a no-op, so a /tmp default would
%% report a durability number that measures nothing. Default to a real-disk
%% path under $HOME/.cache and let BENCH_DATA override it; the report records
%% the filesystem the numbers came from.
tmp_root() ->
    case os:getenv("BENCH_DATA") of
        false ->
            case os:getenv("HOME") of
                false -> "/tmp/opencode/s11e-bench";
                Home -> filename:join([Home, ".cache", "unifiedmq-s11e-bench"])
            end;
        P ->
            P
    end.

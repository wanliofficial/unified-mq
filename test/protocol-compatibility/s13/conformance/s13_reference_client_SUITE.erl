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

%% Data-driven cross-runtime matrix. Each row boots a real listener, drives the
%% Python reference client with that proto/variant over a real socket, and asserts
%% the client printed PASS with no FAIL/Traceback. The matrix is the cross-runtime
%% counterpart to s13_e2e_conformance_SUITE: same golden vectors, same real boot,
%% but the asserting witness is a non-Erlang process.
%%
%% Coverage intent:
%%   * every one of the six families is driven at least once;
%%   * both SL651 answering vectors (timing_etx + ascii_etx) are re-verified;
%%   * HJ 212 upload answers AND the noack variant stays silent on the socket --
%%     a replying family whose A-bit-clear frame draws no reply, checked live;
%%   * a representative publish-only vector for each non-replying family
%%     exercises the client's "server sends nothing back" negative branch.
all() ->
    [ reply_silent_noack,
      sl651_timing_reply, sl651_ascii_reply,
      hj212_upload_reply,
      dlt376_silent, dlt645_silent, jt808_silent, jt1078_silent,
      sl651_reply_isolation_concurrent,
      hj212_reply_isolation_concurrent,
      sl651_session_one_connection,
      hj212_session_one_connection,
      sl651_malformed_is_silent_and_conn_survives,
      hj212_malformed_is_silent_and_conn_survives ].

%% HJ 212 noack (A-bit clear): a replying family, but this frame draws NO reply.
%% The client must observe silence on its own socket -- the cross-runtime version
%% of the e2e suite's "noack publishes but does not answer" assertion.
reply_silent_noack(Config) ->
    run(hj212, noack_cn2011_flag4, Config).

sl651_timing_reply(Config) ->
    run(sl651, timing_etx, Config).

sl651_ascii_reply(Config) ->
    run(sl651, ascii_etx, Config).

hj212_upload_reply(Config) ->
    run(hj212, upload_cn2011_flag5, Config).

dlt376_silent(Config) ->
    run(dlt376, synth_l8, Config).

dlt645_silent(Config) ->
    run(dlt645, read_data, Config).

jt808_silent(Config) ->
    run(jt808, loc_2013, Config).

jt1078_silent(Config) ->
    run(jt1078, video_p, Config).

%% Reply isolation under concurrency (SL651): three concurrent clients on ONE
%% listener, each sending a timing frame with a DISTINCT station (re-encoded via
%% the shipped codec so the CRC stays valid). Each reply echoes its own station;
%% a reply bled in from another client would carry the wrong station and fail.
sl651_reply_isolation_concurrent(Config) ->
    Stations = [<<"00001">>, <<"00002">>, <<"00003">>],
    Specs = [sl651_spec(S) || S <- Stations],
    run_concurrent(sl651, Specs, Config).

%% Reply isolation under concurrency (HJ 212): three concurrent clients send the
%% SAME golden upload frame. Each connection must get exactly one reply to the
%% frame it sent (the CN=9014 answer echoing the shared MN) -- no client gets two
%% replies or another's. Isolation is per-connection, not per-content.
hj212_reply_isolation_concurrent(Config) ->
    V = variant(hj212, <<"upload_cn2011_flag5">>),
    Frame = binary:decode_hex(iolist_to_binary(maps:get("inbound_hex", V))),
    {ok, P, <<>>} = hj212_codec:decode(Frame),
    MN = maps:get(mn, P),
    Specs = [concurrent_spec(Frame, MN) || _ <- lists:seq(1, 3)],
    run_concurrent(hj212, Specs, Config).

%% Persistent-connection multi-frame -- the realistic terminal pattern. A real
%% station keeps ONE TCP connection and uploads frame after frame; it does NOT
%% open a fresh socket per upload. The single-variant cases above all connect
%% fresh each time, which can hide a connection-state bug that only appears on
%% reuse. Here both SL651 replying frames go down ONE socket in order, and their
%% reply lengths DIFFER (timing 17B, ascii 31B) -- so a swapped or stale reply
%% shows up as a byte mismatch, not just "some reply came back".
sl651_session_one_connection(Config) ->
    run_session(sl651, "timing_etx,ascii_etx", Config).

%% Same persistent-connection check for HJ 212: the upload frame sent TWICE on
%% ONE connection must draw two CN=9014 replies, one per frame -- proving the
%% server neither closes after the first nor lets connection state leak into the
%% second. (The only HJ 212 vectors that reply are the upload; noack replies to
%% nothing, so it cannot be part of an all-replying session.)
hj212_session_one_connection(Config) ->
    run_session(hj212, "upload_cn2011_flag5,upload_cn2011_flag5", Config).

%% Malformed-frame handling, cross-runtime. A real terminal with a CRC bug sends a
%% structurally complete frame whose checksum is wrong. The client sends that frame,
%% asserts the server replies with NOTHING (no spurious/garbled ack a client could
%% mis-read), then sends the valid frame on the SAME connection and asserts its
%% normal reply -- proving the connection survived the bad frame. The per-app
%% listener suites prove the survival half (bad frame then good frame); this proves
%% the socket-silence half from a foreign runtime, which nothing else checks.
sl651_malformed_is_silent_and_conn_survives(Config) ->
    run_malformed(sl651, <<"timing_etx">>, Config).

hj212_malformed_is_silent_and_conn_survives(Config) ->
    run_malformed(hj212, <<"upload_cn2011_flag5">>, Config).

%% One SL651 spec line: a timing frame re-encoded with a distinct station (CRC
%% stays valid because encode rebuilds from the frame map) + that station, which
%% the reply echoes and the client checks as its per-connection discriminator.
sl651_spec(Station) ->
    V = variant(sl651, <<"timing_etx">>),
    Frame = binary:decode_hex(iolist_to_binary(maps:get("inbound_hex", V))),
    {ok, F, <<>>} = sl651_codec:decode(Frame),
    Bin = sl651_codec:encode(F#{station := Station}),
    concurrent_spec(Bin, Station).

%% "<hex>,<expect>" line for the Python client's --concurrent-specs.
concurrent_spec(Bin, Expect) ->
    binary_to_list(binary:encode_hex(Bin)) ++ "," ++ binary_to_list(Expect).

%% Boot the front end, drive N concurrent client connections from Specs, assert PASS.
run_concurrent(Proto, Specs, Config) ->
    Port = boot(Proto, Config),
    SpecFile = write_specs(Specs, Config),
    Script = client_script(),
    Cmd = "python3 " ++ Script ++ " --port " ++ integer_to_list(Port) ++
          " --concurrent-specs " ++ SpecFile ++ " 2>&1",
    Out = os:cmd(Cmd),
    ct:pal("~s concurrent (~p conns)~n~s", [Proto, length(Specs), Out]),
    assert_client_passed({Proto, concurrent}, Out).

%% Boot the front end, then drive the Python client in session mode: a
%% comma-separated list of replying vectors, all sent down ONE persistent
%% connection, each answered before the next. Asserts the client printed PASS.
run_session(Proto, VariantsCsv, Config) ->
    Port = boot(Proto, Config),
    Script = client_script(),
    Cmd = "python3 " ++ Script ++ " --port " ++ integer_to_list(Port) ++
          " --session " ++ atom_to_list(Proto) ++ ":" ++ VariantsCsv ++ " 2>&1",
    Out = os:cmd(Cmd),
    ct:pal("~s session (~s)~n~s", [Proto, VariantsCsv, Out]),
    assert_client_passed({Proto, session}, Out).

%% Boot the front end, then drive the Python client in malformed mode: it sends a
%% checksum-corrupted version of Variant, asserts the server stays silent, then
%% sends the valid frame on the same connection and asserts its reply. Asserts PASS.
run_malformed(Proto, Variant, Config) ->
    Port = boot(Proto, Config),
    Script = client_script(),
    Cmd = "python3 " ++ Script ++ " --port " ++ integer_to_list(Port) ++
          " --malformed " ++ atom_to_list(Proto) ++ ":" ++
          binary_to_list(Variant) ++ " 2>&1",
    Out = os:cmd(Cmd),
    ct:pal("~s malformed (~s)~n~s", [Proto, Variant, Out]),
    assert_client_passed({Proto, malformed}, Out).

write_specs(Specs, Config) ->
    Dir = filename:join([?config(priv_dir, Config), "refclient-concurrent"]),
    ok = filelib:ensure_dir(filename:join(Dir, "x")),
    File = filename:join(Dir, "specs.txt"),
    ok = file:write_file(File, [S ++ "\n" || S <- Specs]),
    File.

%% Golden-vector access by proto + variant name (mirrors the e2e suite).
variant(Proto, VName) ->
    maps:get(VName, maps:get(Proto, conformance_golden:vectors())).

%% Boot the front end, drive the Python client with Proto/Variant, assert PASS.
run(Proto, Variant, Config) when is_atom(Variant) ->
    run(Proto, atom_to_list(Variant), Config);
run(Proto, Variant, Config) ->
    Port = boot(Proto, Config),
    Script = client_script(),
    Cmd = "python3 " ++ Script ++ " --port " ++ integer_to_list(Port) ++
          " --proto " ++ atom_to_list(Proto) ++ " --variant " ++ Variant ++ " 2>&1",
    Out = os:cmd(Cmd),
    ct:pal("~s ~s~n~s", [Proto, Variant, Out]),
    assert_client_passed({Proto, Variant}, Out).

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

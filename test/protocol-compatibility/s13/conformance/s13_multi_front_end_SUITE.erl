%% @doc Multi-front-end integration: the industry front ends on ONE kernel.
%%
%% Every listener suite -- and s13_e2e_conformance_SUITE -- boots exactly ONE
%% front end. But they share one kernel and one publish seam
%% (broker_event:apply_policy/2 -> broker_router -> broker_queue ->
%% broker_subscription:dispatch/2), and the two replying families (SL651, HJ 212)
%% write replies back onto the client socket. Nothing verified that all of them
%% coexist on a single broker, route independently, and -- under real
%% concurrency -- route each reply back to the socket that earned it.
%%
%% This suite closes that. It boots the named front ends against one shared kernel
%% and drives them concurrently:
%%
%%   1. all_front_ends_coexist_on_one_kernel -- one client per front end, each
%%      sends a golden single-frame vector; a frame lands on each front end's
%%      exact `destination` (distinct namespaces, no cross-talk), and the two
%%      replying front ends send their exact golden reply.
%%   2. reply_isolation_under_concurrency -- THREE concurrent clients per
%%      replying front end, each with a DISTINCT identifier (HJ 212 QN / SL651
%%      station, re-encoded so the CRC stays valid). Each client must receive the
%%      reply echoing ITS OWN identifier. A reply routed to the wrong socket, or
%%      one client receiving two replies while another gets none, fails here --
%%      a class of bug single-connection tests cannot see.
%%
%% NOT part of the production build; lives under test/, discovered by rebar3 ct.
-module(s13_multi_front_end_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("broker_core/include/broker_message.hrl").

all() -> [all_front_ends_coexist_on_one_kernel, reply_isolation_under_concurrency].

init_per_suite(Config) ->
    lists:foreach(fun(A) -> _ = application:load(A) end, apps()),
    Config.

end_per_suite(_) -> ok.

init_per_testcase(_Case, Config) -> Config.
end_per_testcase(_Case, _Config) -> stop_all(), ok.

apps() ->
    [broker_storage, broker_router, broker_queue, broker_subscription,
     broker_retain, broker_event, broker_security,
     broker_proto_sl651, broker_proto_hj212, broker_proto_dlt376,
     broker_proto_dlt645, broker_proto_jt808, broker_proto_jt1078,
     broker_proto_jt809, broker_proto_jt905, broker_proto_jt32960,
     broker_proto_jtactive].

protos() -> [sl651, hj212, dlt376, dlt645, jt808, jt1078, jt809, jt905,
             jt32960, jtactive].

replying() -> [sl651, hj212].

app_for(sl651)  -> broker_proto_sl651;
app_for(hj212)  -> broker_proto_hj212;
app_for(dlt376) -> broker_proto_dlt376;
app_for(dlt645) -> broker_proto_dlt645;
app_for(jt808)  -> broker_proto_jt808;
app_for(jt1078) -> broker_proto_jt1078;
app_for(jt809)  -> broker_proto_jt809;
app_for(jt905)  -> broker_proto_jt905;
app_for(jt32960) -> broker_proto_jt32960;
app_for(jtactive) -> broker_proto_jtactive.

%% One golden single-frame vector per front end (avoids multi-frame vectors).
single_variant(sl651)  -> <<"timing_etx">>;
single_variant(hj212)  -> <<"upload_cn2011_flag5">>;
single_variant(dlt376) -> <<"synth_l8">>;
single_variant(dlt645) -> <<"read_data">>;
single_variant(jt808)  -> <<"loc_2013">>;
single_variant(jt1078) -> <<"video_p">>;
single_variant(jt809)  -> <<"login_2011">>;
single_variant(jt905)  -> <<"location_0200">>;
single_variant(jt32960) -> <<"heartbeat_07">>;
single_variant(jtactive) -> <<"attachment_alarm_xlsx">>.

%%%_* Test 1: all front ends coexist on one kernel ---------------------------

all_front_ends_coexist_on_one_kernel(Config) ->
    Ports = boot(protos(), Config),
    Sock = maps:from_list([{Proto, connect(Port)} || {Proto, Port} <- Ports]),
    try
        %% Subscribe each front end to its exact golden destination.
        lists:foreach(fun(Proto) -> ok = subscribe(dest(variant(Proto))) end,
                      protos()),
        %% Send every front end's golden inbound concurrently.
        lists:foreach(fun(Proto) ->
                              ok = gen_tcp:send(maps:get(Proto, Sock), inbound(variant(Proto)))
                      end, protos()),
        %% Replaying front ends answer on their own socket with the exact reply.
        lists:foreach(fun(Proto) ->
                              case reply(variant(Proto)) of
                                  none ->
                                      case Proto of
                                          jt1078 -> gen_tcp:close(maps:get(Proto, Sock)); % flush
                                          _ -> ok
                                      end;
                                  Expected ->
                                      ?assertEqual(Expected, recv(maps:get(Proto, Sock)))
                              end
                          end, replying()),
        %% Ten distinct namespaces, ten publishes, no cross-talk.
        drain_destinations([dest(variant(Proto)) || Proto <- protos()], length(protos())),
        maps:foreach(fun(_P, S) -> close_quiet(S) end, Sock)
    after
        stop_all()
    end.

%%%_* Test 2: reply -> socket isolation under concurrency ------------------

reply_isolation_under_concurrency(Config) ->
    Ports = boot(replying(), Config),
    Port = maps:from_list(Ports),
    try
        %% Three concurrent clients per replying front end, each with a DISTINCT
        %% identifier so a misrouted reply is detectable. Frames are re-encoded
        %% so the CRC stays valid for the varied identifier. (HJ 212 encode emits
        %% the cached `segment`, so the QN is varied by rebuilding that segment;
        %% SL651 encode rebuilds from the frame map, so a station override sticks.)
        HJ212 = [client(hj212, maps:get(hj212, Port), QN,
                        fun(P) -> hj212_varied(P, QN) end,
                        fun() -> <<"QN=", QN/binary>> end)
                 || QN <- [<<"20240101123045123">>, <<"20240101123045124">>,
                           <<"20240101123045125">>]],
        SL651 = [client(sl651, maps:get(sl651, Port), St,
                        fun(F) -> sl651_codec:encode(F#{station := St}) end,
                        fun() -> St end)
                 || St <- [<<"01235">>, <<"01236">>, <<"01237">>]],
        Clients = HJ212 ++ SL651,
        %% Send on all ten sockets first -> fully overlapping in-flight replies.
        lists:foreach(fun(C) -> ok = gen_tcp:send(sock(C), frame(C)) end, Clients),
        %% Each client must receive the reply echoing ITS OWN identifier.
        lists:foreach(
          fun(C) ->
                  R = recv(sock(C)),
                  ?assertNotEqual(nomatch, binary:match(R, needle(C)))
          end, Clients),
        lists:foreach(fun(C) -> close_quiet(sock(C)) end, Clients)
    after
        stop_all()
    end.

%% One client: #{proto, sock, frame, needle}.
client(Proto, Port, _Id, FrameFun, NeedleFun) ->
    S = connect(Port),
    #{proto => Proto, sock => S, frame => FrameFun(codec_decode(Proto)), needle => NeedleFun()}.

sock(C) -> maps:get(sock, C).
frame(C) -> maps:get(frame, C).
needle(C) -> maps:get(needle, C).

codec_decode(hj212) -> {ok, P, <<>>} = hj212_codec:decode(inbound(variant(hj212))), P;
codec_decode(sl651) -> {ok, F, <<>>} = sl651_codec:decode(inbound(variant(sl651))), F.

%% Rebuild the HJ 212 data segment with a varied QN (same length -> length and
%% CRC stay valid); encode emits the segment, so the field alone is not enough.
hj212_varied(P, QN) ->
    QN0 = maps:get(qn, P),
    NewSeg = binary:replace(maps:get(segment, P),
                            <<"QN=", QN0/binary>>, <<"QN=", QN/binary>>),
    hj212_codec:encode(P#{segment := NewSeg, qn := QN}).

%%%_* Boot ------------------------------------------------------------------

%% Boot one shared kernel with the named front ends listening on ephemeral
%% ports. Returns [{Proto, Port}].
boot(Which, Config) ->
    stop_all(),
    DataDir = filename:join([?config(priv_dir, Config), "data"]),
    ok = filelib:ensure_dir(filename:join([DataDir, "x"])),
    configure_kernel(DataDir),
    lists:foreach(fun setup_app/1, Which),
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = create_partitions(),
    %% First front end brings up ranch + deps; the rest start against those.
    lists:foreach(
      fun(Proto) -> {ok, _} = application:ensure_all_started(app_for(Proto), temporary) end,
      Which),
    [{Proto, start_listener(Proto, free_port())} || Proto <- Which].

start_listener(Proto, Port) ->
    App = app_for(Proto),
    _ = application:stop(App),
    ok = application:set_env(App, listeners, [#{port => Port, ref => {Proto, ct}}]),
    ok = application:start(App),
    Port.

setup_app(Proto) ->
    App = app_for(Proto),
    ok = application:set_env(App, enabled, true),
    ok = application:set_env(App, idle_timeout_ms, 1000),
    ok = application:set_env(App, listeners, []),
    apply_extra_env(Proto).

apply_extra_env(sl651) -> application:set_env(broker_proto_sl651, confirm_uplink, true);
apply_extra_env(hj212) -> application:set_env(broker_proto_hj212, respond_uplink, true);
apply_extra_env(_) -> ok.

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
                   broker_proto_jt809, broker_proto_jt905, broker_proto_jt32960,
                   broker_proto_jtactive,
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

connect(Port) ->
    {ok, S} = gen_tcp:connect({127,0,0,1}, Port, [binary, {active, false}]),
    S.

recv(S) ->
    {ok, B} = gen_tcp:recv(S, 0, 3000),
    B.

close_quiet(S) ->
    try gen_tcp:close(S) catch _:_ -> ok end.

subscribe(Dest) ->
    {ok, _} = broker_subscription:join(shared, Dest, <<"mfe-live">>, Dest, 0,
                                       <<"t0">>, #{anchor => tail}),
    {ok, undefined} = broker_subscription:attach(<<"mfe-live">>, self(), false),
    ok.

%%%_* Golden-artifact access -------------------------------------------------

variant(Proto) ->
    maps:get(single_variant(Proto), maps:get(Proto, conformance_golden:vectors())).

inbound(V) -> binary:decode_hex(iolist_to_binary(maps:get("inbound_hex", V))).

dest(V) -> iolist_to_binary(maps:get("destination", V)).

reply(V) ->
    case maps:get("outbound_reply_hex", V) of
        null -> none;
        Hex -> binary:decode_hex(iolist_to_binary(Hex))
    end.

drain_destinations(Expected, Count) -> drain(Count, [], Expected).

drain(0, Acc, Expected) ->
    ?assertEqual(lists:sort(Expected), lists:sort(Acc));
drain(N, Acc, Expected) ->
    receive
        {broker_deliver, _, _, _, {_, _, #broker_message{destination = D, payload = P}}}
            when is_binary(P) ->
                drain(N - 1, [D | Acc], Expected)
    after 5000 -> ct:fail({missing_deliveries, Expected, Acc})
    end.

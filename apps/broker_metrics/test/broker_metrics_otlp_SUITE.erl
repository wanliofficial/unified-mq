%% @doc Gap #3: the OTLP/HTTP metrics export layer.
%%
%% Two kinds of coverage. The payload/encoder cases are pure (an explicit
%% snapshot, clock and config in, an OTLP JSON term out) so the wire shape is
%% pinned without a socket. The export cases drive `export_once/1' against an
%% in-process HTTP collector stub and assert what actually went over the wire:
%% the method/path, `application/json', an OTLP body, extra headers, a non-2xx
%% status surfacing as an error, and a refused connection not crashing the
%% caller. A periodic-push case starts the real gen_server to prove the timer
%% loop, and a config case pins the plaintext-http guard.
-module(broker_metrics_otlp_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("stdlib/include/assert.hrl").
-include_lib("common_test/include/ct.hrl").

-define(STUB, broker_metrics_otlp_stub).
-define(START, 1_700_000_000_000_000_000).
-define(NOW, 1_700_000_060_000_000_000).

all() ->
    [payload_has_resource_scope_and_metrics,
     counter_is_cumulative_and_monotonic,
     gauge_has_no_sum,
     histogram_buckets_align_with_otlp,
     encode_roundtrips_as_json,
     payload_uses_the_metrics_epoch_as_start_time,
     export_posts_otlp_json_to_the_endpoint,
     export_sends_configured_headers,
     export_reports_a_non_2xx_status,
     export_does_not_crash_when_the_collector_is_down,
     export_once_honours_disabled,
     start_link_refuses_an_invalid_interval,
     start_link_refuses_remote_plaintext_http,
     loopback_plaintext_is_allowed_and_remote_needs_optin,
     defaults_are_off,
     started_exporter_pushes_on_its_interval].

init_per_suite(Config) ->
    _ = application:ensure_all_started(inets),
    _ = broker_metrics:init(),
    Config.

end_per_suite(_Config) ->
    ok.

init_per_testcase(_Case, Config) ->
    _ = ets:whereis(?STUB) =/= undefined andalso ets:delete(?STUB),
    ets:new(?STUB, [named_table, public, set]),
    ets:insert(?STUB, [{requests, 0}, {status, 200}]),
    {ok, LSock} = gen_tcp:listen(0, [binary, {active, false}, {reuseaddr, true},
                                     {ip, {127, 0, 0, 1}}, {packet, raw}]),
    {ok, Port} = inet:port(LSock),
    Srv = spawn_link(fun() -> accept_loop(LSock) end),
    [{lsock, LSock}, {port, Port}, {srv, Srv} | Config].

end_per_testcase(_Case, Config) ->
    _ = gen_tcp:close(proplists:get_value(lsock, Config)),
    case proplists:get_value(srv, Config) of
        undefined -> ok;
        Pid -> unlink(Pid)
    end,
    _ = ets:whereis(?STUB) =/= undefined andalso ets:delete(?STUB),
    ok.

%%%_* Payload shape (pure) -------------------------------------------------

payload_has_resource_scope_and_metrics(_Config) ->
    P = broker_metrics_otlp:payload(snapshot(), types(), ?START, meta()),
    #{<<"resourceMetrics">> :=
          [#{<<"resource">> := #{<<"attributes">> := Attrs},
             <<"scopeMetrics">> :=
                 [#{<<"scope">> := #{<<"name">> := <<"broker_metrics">>,
                                     <<"version">> := _},
                   <<"metrics">> := Metrics}]}]} = P,
    ?assertEqual([<<"svc">>], attr_values(<<"service.name">>, Attrs)),
    %% One metric entry per snapshot key.
    ?assertEqual(lists:sort(maps:keys(snapshot())),
                 lists:sort([binary_to_atom(maps:get(<<"name">>, M), utf8)
                             || M <- Metrics])),
    ok.

counter_is_cumulative_and_monotonic(_Config) ->
    M = find_metric(<<"publish_total">>),
    #{<<"sum">> := #{<<"aggregationTemporality">> := 2,
                     <<"isMonotonic">> := true,
                     <<"dataPoints">> := [DP]}} = M,
    ?assertEqual(<<"7">>, maps:get(<<"asInt">>, DP)),
    ?assertEqual(int(?START), maps:get(<<"startTimeUnixNano">>, DP)),
    ?assertEqual(int(?NOW), maps:get(<<"timeUnixNano">>, DP)),
    ok.

gauge_has_no_sum(_Config) ->
    M = find_metric(<<"connections_current">>),
    ?assertMatch(#{<<"gauge">> := #{<<"dataPoints">> := [_]}}, M),
    ?assertEqual(error, maps:find(<<"sum">>, M)),
    ok.

histogram_buckets_align_with_otlp(_Config) ->
    %% buckets: [{100,1},{500,0},{1000,1},{infinity,0}] -> 3 bounds, 4 counts.
    M = find_metric(<<"publish_latency_us">>),
    #{<<"unit">> := <<"us">>,
      <<"histogram">> := #{<<"aggregationTemporality">> := 2,
                           <<"dataPoints">> := [DP]}} = M,
    ?assertEqual(<<"2">>, maps:get(<<"count">>, DP)),
    ?assertEqual(1500, maps:get(<<"sum">>, DP)),
    ?assertEqual([<<"1">>, <<"0">>, <<"1">>, <<"0">>],
                 maps:get(<<"bucketCounts">>, DP)),
    ?assertEqual([100, 500, 1000], maps:get(<<"explicitBounds">>, DP)),
    %% Invariant the format requires: bucketCounts length = bounds + 1.
    ?assertEqual(length(maps:get(<<"explicitBounds">>, DP)) + 1,
                 length(maps:get(<<"bucketCounts">>, DP))),
    ok.

encode_roundtrips_as_json(_Config) ->
    Meta = meta(),
    Term = broker_metrics_otlp:payload(snapshot(), types(), ?START, Meta),
    Bin = broker_metrics_otlp:encode(snapshot(), types(), ?START, Meta),
    ?assert(is_binary(Bin)),
    ?assertEqual(Term, json:decode(Bin)),
    ok.

payload_uses_the_metrics_epoch_as_start_time(_Config) ->
    Epoch = broker_metrics:start_time_unix_nano(),
    ?assert(is_integer(Epoch)),
    ?assertEqual(Epoch, broker_metrics:start_time_unix_nano()),
    P = broker_metrics_otlp:payload(#{publish_total => 1}, #{publish_total => counter},
                                    Epoch, meta()),
    [M] = metrics_of(P),
    [DP] = data_points(M),
    ?assertEqual(int(Epoch), maps:get(<<"startTimeUnixNano">>, DP)),
    ok.

%%%_* Export over a real socket -------------------------------------------

export_posts_otlp_json_to_the_endpoint(Config) ->
    Cfg = cfg(Config),
    ?assertEqual(ok, broker_metrics_otlp:export_once(Cfg)),
    wait_requests(1),
    #{method := <<"POST">>, path := Path, content_type := CT, body := Body} = last_request(),
    ?assertEqual(<<"/v1/metrics">>, Path),
    ?assertMatch(<<"application/json", _/binary>>, CT),
    #{<<"resourceMetrics">> := [_]} = json:decode(Body),
    ok.

export_sends_configured_headers(Config) ->
    Cfg = (cfg(Config))#{headers => #{<<"x-otlp-token">> => <<"secret">>}},
    ?assertEqual(ok, broker_metrics_otlp:export_once(Cfg)),
    wait_requests(1),
    #{headers := Headers} = last_request(),
    ?assertEqual(<<"secret">>, header(<<"x-otlp-token">>, Headers)),
    ok.

export_reports_a_non_2xx_status(Config) ->
    ets:insert(?STUB, {status, 500}),
    Cfg = cfg(Config),
    ?assertMatch({error, {http_status, 500, _}},
                 broker_metrics_otlp:export_once(Cfg)),
    ok.

export_does_not_crash_when_the_collector_is_down(Config) ->
    Port = closed_port(),
    Cfg = (cfg(Config))#{endpoint => endpoint(Port)},
    ?assertMatch({error, _}, broker_metrics_otlp:export_once(Cfg)),
    ok.

export_once_honours_disabled(_Config) ->
    Saved = application:get_env(broker_metrics, otlp, '$unset'),
    try
        ok = application:set_env(broker_metrics, otlp, #{enabled => false}),
        ?assertEqual({error, disabled}, broker_metrics_otlp:export_once()),
        ?assertEqual(0, requests())
    after
        restore_env(Saved)
    end,
    ok.

%%%_* Config gating -------------------------------------------------------

start_link_refuses_an_invalid_interval(_Config) ->
    ?assertMatch({error, {invalid_otlp_config, {interval_ms, positive_integer}}},
                 broker_metrics_otlp:start_link(#{enabled => true, interval_ms => 0})),
    ok.

start_link_refuses_remote_plaintext_http(_Config) ->
    Cfg = #{enabled => true,
            endpoint => <<"http://collector.example.com:4318/v1/metrics">>},
    ?assertMatch({error, {invalid_otlp_config,
                          {plaintext_http_not_allowed, _}}},
                 broker_metrics_otlp:start_link(Cfg)),
    ok.

loopback_plaintext_is_allowed_and_remote_needs_optin(_Config) ->
    ?assertMatch({ok, #{scheme := "http", host := "127.0.0.1"}},
                 broker_metrics_otlp:validate_config(
                   #{endpoint => <<"http://127.0.0.1:4318/v1/metrics">>})),
    ?assertMatch({error, {plaintext_http_not_allowed, _}},
                 broker_metrics_otlp:validate_config(
                   #{endpoint => <<"http://collector.example.com:4318/v1/metrics">>})),
    ?assertMatch({ok, #{scheme := "http"}},
                 broker_metrics_otlp:validate_config(
                   #{endpoint => <<"http://collector.example.com:4318/v1/metrics">>,
                     allow_http => true})),
    ?assertMatch({ok, #{scheme := "https"}},
                 broker_metrics_otlp:validate_config(
                   #{endpoint => <<"https://collector.example.com:4318/v1/metrics">>})),
    ok.

defaults_are_off(_Config) ->
    #{enabled := false} = broker_metrics_otlp:default_config(),
    ?assertMatch({ok, #{enabled := false}}, broker_metrics_otlp:validate_config(#{})),
    ok.

started_exporter_pushes_on_its_interval(Config) ->
    Cfg = (cfg(Config))#{interval_ms => 50},
    {ok, Pid} = broker_metrics_otlp:start_link(Cfg),
    try
        wait_requests(1),
        ?assertMatch(#{method := <<"POST">>}, last_request())
    after
        gen_server:stop(Pid)
    end,
    ok.

%%%_* Fixtures / helpers ---------------------------------------------------

snapshot() ->
    #{publish_total => 7,
      connections_current => 3,
      publish_latency_us => #{count => 2, sum => 1500,
                              buckets => [{100, 1}, {500, 0}, {1000, 1},
                                          {infinity, 0}]}}.

types() ->
    #{publish_total => counter,
      connections_current => gauge,
      publish_latency_us => histogram}.

meta() ->
    #{service_name => <<"svc">>,
      service_instance_id => <<"node1">>,
      scope_name => <<"broker_metrics">>,
      scope_version => <<"0.1.0">>,
      now_nano => ?NOW}.

int(N) -> integer_to_binary(N).

cfg(Config) ->
    #{enabled => true,
      endpoint => endpoint(?config(port, Config)),
      interval_ms => 60000,
      timeout_ms => 2000,
      service_name => <<"unified-mq">>,
      headers => #{},
      allow_http => true,
      tls_verify => true,
      cacerts => undefined}.

endpoint(Port) ->
    iolist_to_binary([<<"http://127.0.0.1:">>, integer_to_binary(Port),
                      <<"/v1/metrics">>]).

metrics_of(#{<<"resourceMetrics">> := [#{<<"scopeMetrics">> :=
                                            [#{<<"metrics">> := Metrics}]}]}) ->
    Metrics.

find_metric(Name) ->
    [M] = [M || M <- metrics_of(broker_metrics_otlp:payload(
                                    snapshot(), types(), ?START, meta())),
                maps:get(<<"name">>, M) =:= Name],
    M.

data_points(#{<<"sum">> := #{<<"dataPoints">> := DP}}) -> DP;
data_points(#{<<"gauge">> := #{<<"dataPoints">> := DP}}) -> DP;
data_points(#{<<"histogram">> := #{<<"dataPoints">> := DP}}) -> DP.

attr_values(Key, Attrs) ->
    [maps:get(<<"stringValue">>, maps:get(<<"value">>, A))
     || A <- Attrs, maps:get(<<"key">>, A) =:= Key].

closed_port() ->
    {ok, L} = gen_tcp:listen(0, [binary, {active, false}, {ip, {127, 0, 0, 1}}]),
    {ok, P} = inet:port(L),
    ok = gen_tcp:close(L),
    P.

%%%_* HTTP collector stub --------------------------------------------------

accept_loop(LSock) ->
    case gen_tcp:accept(LSock) of
        {ok, Sock} ->
            handle(Sock),
            _ = gen_tcp:close(Sock),
            accept_loop(LSock);
        {error, _} ->
            ok
    end.

handle(Sock) ->
    try read_http(Sock, <<>>) of
        {Head, Body} ->
            ets:update_counter(?STUB, requests, 1),
            ets:insert(?STUB, {last, #{method => method(Head),
                                       path => path(Head),
                                       headers => headers(Head),
                                       content_type => header(<<"content-type">>,
                                                              headers(Head)),
                                       body => Body}}),
            respond(Sock)
    catch
        _:_ -> ok
    end.

read_http(Sock, Acc) ->
    case binary:split(Acc, <<"\r\n\r\n">>) of
        [Head, Rest] ->
            Len = content_length(Head),
            {Head, read_body(Sock, Rest, Len)};
        [_] ->
            {ok, More} = gen_tcp:recv(Sock, 0, 5000),
            read_http(Sock, <<Acc/binary, More/binary>>)
    end.

read_body(_Sock, Acc, Len) when byte_size(Acc) >= Len ->
    binary:part(Acc, 0, Len);
read_body(Sock, Acc, Len) ->
    {ok, More} = gen_tcp:recv(Sock, 0, 5000),
    read_body(Sock, <<Acc/binary, More/binary>>, Len).

content_length(Head) ->
    case header(<<"content-length">>, headers(Head)) of
        undefined -> 0;
        Bin -> binary_to_integer(Bin)
    end.

method(Head) ->
    [Line | _] = binary:split(Head, <<"\r\n">>),
    [Method, _Path, _Version] = binary:split(Line, <<" ">>, [global]),
    Method.

path(Head) ->
    [Line | _] = binary:split(Head, <<"\r\n">>),
    [_Method, Path, _Version] = binary:split(Line, <<" ">>, [global]),
    Path.

headers(Head) ->
    [_First | Lines] = binary:split(Head, <<"\r\n">>, [global]),
    maps:from_list(
      lists:filtermap(
        fun(Line) ->
                case binary:split(Line, <<":">>) of
                    [K, V] -> {true, {lower(trim(K)), trim(V)}};
                    _ -> false
                end
        end, Lines)).

header(Name, Headers) ->
    maps:get(Name, Headers, undefined).

lower(B) -> string:lowercase(B).
trim(B) -> string:trim(B).

respond(Sock) ->
    Status = case ets:lookup(?STUB, status) of
                 [{status, S}] -> S;
                 [] -> 200
             end,
    Body = <<"{}">>,
    Resp = ["HTTP/1.1 ", integer_to_list(Status), " ", reason(Status), "\r\n",
            "Content-Type: application/json\r\n",
            "Content-Length: ", integer_to_list(byte_size(Body)), "\r\n",
            "Connection: close\r\n\r\n", Body],
    _ = gen_tcp:send(Sock, Resp),
    ok.

reason(200) -> "OK";
reason(500) -> "Internal Server Error";
reason(_) -> "Error".

last_request() ->
    [{last, Req}] = ets:lookup(?STUB, last),
    Req.

requests() ->
    case ets:lookup(?STUB, requests) of
        [{requests, N}] -> N;
        [] -> 0
    end.

wait_requests(Min) ->
    wait_requests(Min, 4000).

wait_requests(Min, Left) when Left =< 0 ->
    ?assertEqual(Min, requests());
wait_requests(Min, Left) ->
    case requests() >= Min of
        true -> ok;
        false -> timer:sleep(20), wait_requests(Min, Left - 20)
    end.

restore_env('$unset') -> application:unset_env(broker_metrics, otlp);
restore_env(Value) -> application:set_env(broker_metrics, otlp, Value).
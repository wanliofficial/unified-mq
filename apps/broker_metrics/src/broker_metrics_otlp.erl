%% @doc OTLP/HTTP metrics exporter (gap #3: the export layer over
%% `broker_metrics', ADR-016).
%%
%% `broker_metrics' owns a frozen, closed key set and exposes it through
%% `snapshot/0'; `broker_admin_http:metrics_text/0' renders the same snapshot
%% as Prometheus text for **pull** scraping. Until now there was no push egress.
%% This module is that egress: a periodic, off-hot-path push of the snapshot to
%% an OpenTelemetry collector over OTLP/HTTP.
%%
%% Why OTLP/HTTP + JSON and not protobuf: the repo carries no protobuf
%% dependency and ADR-016 asks for "no external dependency". OTLP/HTTP defines
%% a JSON encoding (`http/json') that a collector accepts exactly like the
%% protobuf body, and `json' is OTP's stdlib module -- so this adds a protocol
%% bridge, not a dependency. The wire shape is `ExportMetricsServiceRequest' in
%% proto3 JSON form (`resourceMetrics' -> `scopeMetrics' -> `metrics').
%%
%% Boundaries this module keeps:
%%   * Off by default. The `broker_metrics_sup' child is present only when
%%     `{broker_metrics, [{otlp, #{enabled => true, ...}}]}' is set, so a
%%     deployment that does not export never pays for `inets'.
%%   * Node-local and in-memory, like the metrics it carries. No clustering, no
%%     persistence: a restart just re-registers the same cumulative series.
%%   * Never on the write path and never able to fail the node: `export/1'
%%     catches everything and reports a failed push as `{error, Reason}'. The
%%     metrics write path is untouched.
%%   * Cumulative temporality. The values are monotonic counters / live gauges /
%%     accumulating histograms, so points are CUMULATIVE and counters are
%%     monotonic. `startTimeUnixNano' is the metrics epoch from
%%     `broker_metrics:start_time_unix_nano/0', not the exporter's start, so a
%%     collector computes a correct rate across exporter restarts.
%%
%% The config map (app env `broker_metrics.otlp'):
%%
%%   #{enabled => boolean(),                        %% default false
%%     endpoint => binary(),                        %% default loopback :4318/v1/metrics
%%     interval_ms => pos_integer(),                %% default 60000
%%     timeout_ms => pos_integer(),                 %% default 5000
%%     service_name => binary(),                    %% default <<"unified-mq">>
%%     headers => #{binary() => binary()},          %% default #{} (e.g. auth)
%%     allow_http => boolean(),                     %% default false; plaintext only for loopback
%%     tls_verify => boolean(),                     %% default true (https only)
%%     cacerts => [binary()]}                      %% default OTP trust store (https only)
-module(broker_metrics_otlp).
-behaviour(gen_server).

-export([start_link/0, start_link/1]).
-export([export_once/0, export_once/1, validate_config/1, default_config/0,
         payload/4, encode/4]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2,
         code_change/3]).

-include_lib("kernel/include/logger.hrl").

-define(DEFAULT_ENDPOINT, <<"http://127.0.0.1:4318/v1/metrics">>).
-define(MAX_ERROR_BODY, 256).

-record(st, {cfg :: map(),
             timer :: reference() | undefined}).

-type key_kind() :: counter | gauge | histogram.
-type snapshot() :: #{atom() => integer() | map()}.
-type meta() :: #{service_name := binary(),
                  service_instance_id := binary(),
                  scope_name := binary(),
                  scope_version := binary(),
                  now_nano := integer()}.

-export_type([meta/0]).

%%%_* Lifecycle -----------------------------------------------------------

%% @doc Start the periodic exporter from app env. Presence is decided by
%% `broker_metrics_sup' (`enabled => true'); this validates the rest and fails
%% loudly on a bad config so a typo cannot silently disable observability.
-spec start_link() -> {ok, pid()} | {error, term()}.
start_link() ->
    start_link(application:get_env(broker_metrics, otlp, #{})).

-spec start_link(map()) -> {ok, pid()} | {error, term()}.
start_link(Cfg0) ->
    %% Validate before spawning: a bad config then answers `{error, ...}` to the
    %% caller (and to the supervisor, which fails the boot loudly) instead of
    %% leaving a linked child that exited with a non-normal reason.
    case validate_config(Cfg0) of
        {ok, Cfg} ->
            gen_server:start_link({local, ?MODULE}, ?MODULE, Cfg, []);
        {error, Reason} ->
            {error, {invalid_otlp_config, Reason}}
    end.

init(Cfg) ->
    Timer = erlang:send_after(maps:get(interval_ms, Cfg), self(), export),
    {ok, #st{cfg = Cfg, timer = Timer}}.

handle_call(export_now, _From, #st{cfg = Cfg} = St) ->
    {reply, export(Cfg), St};
handle_call(_Req, _From, St) ->
    {reply, {error, unsupported}, St}.

handle_cast(_Msg, St) ->
    {noreply, St}.

handle_info(export, #st{cfg = Cfg} = St) ->
    _ = export(Cfg),
    Timer = erlang:send_after(maps:get(interval_ms, Cfg), self(), export),
    {noreply, St#st{timer = Timer}};
handle_info(_Other, St) ->
    {noreply, St}.

terminate(_Reason, #st{timer = undefined}) ->
    ok;
terminate(_Reason, #st{timer = Timer}) ->
    _ = erlang:cancel_timer(Timer),
    ok.

code_change(_OldVsn, St, _Extra) ->
    {ok, St}.

%%%_* Public export --------------------------------------------------------

%% @doc Export the current snapshot once, using app env config. Honours
%% `enabled': a disabled exporter answers `{error, disabled}' rather than
%% pushing to a placeholder endpoint. The periodic loop only runs when the sup
%% started this child (which requires `enabled => true'), so this is only the
%% "someone asked explicitly" path.
-spec export_once() -> ok | {error, term()}.
export_once() ->
    case validate_config(application:get_env(broker_metrics, otlp, #{})) of
        {ok, #{enabled := false}} -> {error, disabled};
        {ok, Cfg} -> export(Cfg);
        {error, Reason} -> {error, Reason}
    end.

%% @doc Export once with an explicit config map (tests, or a forced flush). The
%% `enabled' flag is not consulted here: an explicit call is an explicit push.
-spec export_once(map()) -> ok | {error, term()}.
export_once(Cfg0) when is_map(Cfg0) ->
    case validate_config(Cfg0) of
        {ok, Cfg} -> export(Cfg);
        {error, Reason} -> {error, Reason}
    end.

%% Internal push. Wrapped so a collector outage, a bad cert, or an unexpected
%% crash inside encoding can never take the exporting process (and therefore
%% the metrics app) down.
export(Cfg) ->
    try
        Snapshot = broker_metrics:snapshot(),
        Types = broker_metrics:key_types(),
        Start = broker_metrics:start_time_unix_nano(),
        Body = encode(Snapshot, Types, Start, meta(Cfg)),
        case post(Cfg, Body) of
            ok ->
                ok;
            {error, Reason} = Error ->
                ?LOG_WARNING("broker_metrics_otlp: push to ~ts failed: ~p",
                             [maps:get(endpoint, Cfg), Reason]),
                Error
        end
    catch
        Class:CrashReason:Stack ->
            ?LOG_WARNING("broker_metrics_otlp: export crashed ~p:~p ~p",
                         [Class, CrashReason, Stack]),
            {error, {Class, CrashReason}}
    end.

%%%_* OTLP payload (pure) --------------------------------------------------

%% @doc Build the OTLP/HTTP JSON term for a snapshot. Pure: all inputs are
%% explicit, so the wire shape can be tested without a socket or a clock.
%%
%% proto3 JSON rules this honours: 64-bit integers (`count', `sum' when it is
%% integer, `timeUnixNano', `startTimeUnixNano', `bucketCounts', `asInt') are
%% **strings**; doubles (`explicitBounds') are numbers; enums are their numeric
%% value (`2' = AGGREGATION_TEMPORALITY_CUMULATIVE).
-spec payload(snapshot(), #{atom() => key_kind()}, integer(), meta()) -> map().
payload(Snapshot, Types, StartNano, Meta) ->
    Now = maps:get(now_nano, Meta, erlang:system_time(nanosecond)),
    Metrics = [metric(Name, maps:get(Name, Types, gauge),
                      maps:get(Name, Snapshot), StartNano, Now)
               || Name <- lists:sort(maps:keys(Snapshot))],
    #{<<"resourceMetrics">> =>
          [#{<<"resource">> => #{<<"attributes">> => resource_attrs(Meta)},
             <<"scopeMetrics">> =>
                 [#{<<"scope">> => #{<<"name">> => maps:get(scope_name, Meta),
                                     <<"version">> => maps:get(scope_version, Meta)},
                    <<"metrics">> => Metrics}]}]}.

%% @doc Encode the payload as OTLP/HTTP JSON bytes.
-spec encode(snapshot(), #{atom() => key_kind()}, integer(), meta()) -> binary().
encode(Snapshot, Types, StartNano, Meta) ->
    iolist_to_binary(json:encode(payload(Snapshot, Types, StartNano, Meta))).

metric(Name, counter, Value, Start, Now) when is_integer(Value) ->
    #{<<"name">> => atom_to_binary(Name, utf8),
      <<"sum">> => #{<<"dataPoints">> =>
                         [#{<<"asInt">> => int(Value),
                            <<"startTimeUnixNano">> => int(Start),
                            <<"timeUnixNano">> => int(Now)}],
                     <<"aggregationTemporality">> => 2,
                     <<"isMonotonic">> => true}};
metric(Name, gauge, Value, _Start, Now) when is_integer(Value) ->
    #{<<"name">> => atom_to_binary(Name, utf8),
      <<"gauge">> => #{<<"dataPoints">> =>
                           [#{<<"asInt">> => int(Value),
                              <<"timeUnixNano">> => int(Now)}]}};
metric(Name, histogram, #{count := Count, sum := Sum, buckets := Buckets},
       Start, Now) ->
    {Bounds, Counts} = split_buckets(Buckets),
    #{<<"name">> => atom_to_binary(Name, utf8),
      <<"unit">> => unit(Name),
      <<"histogram">> =>
          #{<<"dataPoints">> =>
                [#{<<"count">> => int(Count),
                   <<"sum">> => Sum,
                   <<"bucketCounts">> => [int(C) || C <- Counts],
                   <<"explicitBounds">> => Bounds,
                   <<"startTimeUnixNano">> => int(Start),
                   <<"timeUnixNano">> => int(Now)}],
            <<"aggregationTemporality">> => 2}};
metric(Name, _Kind, _Value, _Start, _Now) ->
    %% A kind/value mismatch is a programming error, not a wire format; keep the
    %% metric present (as zero) rather than dropping it silently from the export.
    #{<<"name">> => atom_to_binary(Name, utf8),
      <<"gauge">> => #{<<"dataPoints">> =>
                           [#{<<"asInt">> => int(0),
                              <<"timeUnixNano">> => int(0)}]}}.

%% `broker_metrics' reports per-slot (non-cumulative) bucket counts: slot 0 is
%% `<= B0', slot i is `(B(i-1), B(i)]', and the last slot is `+Inf'. That is
%% exactly OTLP's `bucketCounts' (n+1 entries) paired with `explicitBounds'
%% (n entries) -- so no cumulative summation is needed here (unlike the
%% Prometheus renderer, whose buckets ARE cumulative).
split_buckets(Buckets) ->
    {Bounds, Counts} =
        lists:foldl(
          fun({infinity, C}, {Bs, Cs}) -> {Bs, Cs ++ [C]};
             ({B, C}, {Bs, Cs}) -> {Bs ++ [B], Cs ++ [C]}
          end, {[], []}, Buckets),
    {Bounds, Counts}.

unit(Name) ->
    case lists:suffix("_us", atom_to_list(Name)) of
        true -> <<"us">>;
        false -> <<"1">>
    end.

resource_attrs(Meta) ->
    lists:filtermap(
      fun({K, V}) ->
              case kv(K, V) of
                  skip -> false;
                  Attr -> {true, Attr}
              end
      end,
      [{<<"service.name">>, maps:get(service_name, Meta)},
       {<<"service.instance.id">>, maps:get(service_instance_id, Meta)},
       {<<"telemetry.sdk.language">>, <<"erlang">>}]).

kv(_Key, <<>>) ->
    skip;
kv(Key, Value) when is_binary(Value) ->
    #{<<"key">> => Key,
      <<"value">> => #{<<"stringValue">> => Value}}.

%% OTLP timestamps and 64-bit integers travel as decimal strings.
int(N) when is_integer(N) ->
    integer_to_binary(N).

meta(Cfg) ->
    #{service_name => maps:get(service_name, Cfg),
      service_instance_id => atom_to_binary(node(), utf8),
      scope_name => <<"broker_metrics">>,
      scope_version => scope_version(),
      now_nano => erlang:system_time(nanosecond)}.

scope_version() ->
    case application:get_key(broker_metrics, vsn) of
        {ok, Vsn} when is_list(Vsn) -> list_to_binary(Vsn);
        _ -> <<"0.1.0">>
    end.

%%%_* Config --------------------------------------------------------------

-spec default_config() -> map().
default_config() ->
    #{enabled => false,
      endpoint => ?DEFAULT_ENDPOINT,
      interval_ms => 60000,
      timeout_ms => 5000,
      service_name => <<"unified-mq">>,
      headers => #{},
      allow_http => false,
      tls_verify => true,
      cacerts => undefined}.

%% @doc Validate and normalise a config map, filling defaults. Returns
%% `{error, Reason}' for anything that would make the exporter a silent no-op
%% (unknown scheme, non-positive interval, wrong header type, ...).
-spec validate_config(map()) -> {ok, map()} | {error, term()}.
validate_config(Cfg) when is_map(Cfg) ->
    Merged = maps:merge(default_config(), Cfg),
    case endpoint_parts(maps:get(endpoint, Merged)) of
        {ok, #{scheme := Scheme, host := Host}} ->
            case http_allowed(Scheme, Host, maps:get(allow_http, Merged)) of
                true -> validate_fields(Merged, Scheme, Host);
                false -> {error, {plaintext_http_not_allowed, maps:get(endpoint, Merged)}}
            end;
        {error, Reason} ->
            {error, Reason}
    end;
validate_config(Other) ->
    {error, {invalid_config, Other}}.

validate_fields(Cfg, Scheme, Host) ->
    Checks =
        [{interval_ms, fun(V) -> is_integer(V) andalso V > 0 end, positive_integer},
         {timeout_ms, fun(V) -> is_integer(V) andalso V > 0 end, positive_integer},
         {service_name, fun is_binary/1, binary},
         {headers, fun valid_headers/1, header_map},
         {tls_verify, fun is_boolean/1, boolean},
         {cacerts, fun valid_cacerts/1, cacert_list}],
    case first_invalid(Checks, Cfg) of
        {Cfg, ok} ->
            {ok, #{enabled => maps:get(enabled, Cfg) =:= true,
                   endpoint => maps:get(endpoint, Cfg),
                   scheme => Scheme,
                   host => Host,
                   interval_ms => maps:get(interval_ms, Cfg),
                   timeout_ms => maps:get(timeout_ms, Cfg),
                   service_name => maps:get(service_name, Cfg),
                   headers => maps:get(headers, Cfg),
                   allow_http => maps:get(allow_http, Cfg) =:= true,
                   tls_verify => maps:get(tls_verify, Cfg),
                   cacerts => maps:get(cacerts, Cfg)}};
        {_Cfg, {error, {Field, Want}}} ->
            {error, {Field, Want}}
    end.

first_invalid([], Cfg) ->
    {Cfg, ok};
first_invalid([{Field, Pred, Want} | Rest], Cfg) ->
    case Pred(maps:get(Field, Cfg)) of
        true -> first_invalid(Rest, Cfg);
        false -> {Cfg, {error, {Field, Want}}}
    end.

valid_headers(Headers) when is_map(Headers) ->
    lists:all(fun({K, V}) -> is_binary(K) andalso is_binary(V) end,
              maps:to_list(Headers));
valid_headers(_) ->
    false.

valid_cacerts(undefined) -> true;
valid_cacerts(List) -> is_list(List) andalso lists:all(fun is_binary/1, List).

%% Accept `https' anywhere; accept plaintext `http' only for a loopback
%% collector (a sidecar/agent on the same host) or when explicitly allowed. A
%% remote plaintext endpoint would ship metrics across the network in the clear.
http_allowed("https", _Host, _Allow) ->
    true;
http_allowed("http", Host, Allow) ->
    Allow =:= true orelse is_loopback(Host);
http_allowed(_Other, _Host, _Allow) ->
    false.

is_loopback("127.0.0.1") -> true;
is_loopback("localhost") -> true;
is_loopback("::1") -> true;
is_loopback("[::1]") -> true;
is_loopback(_) -> false.

endpoint_parts(Endpoint) when is_binary(Endpoint), Endpoint =/= <<>> ->
    try uri_string:parse(Endpoint) of
        #{scheme := Scheme0, host := Host0} ->
            {ok, #{scheme => string:lowercase(str(Scheme0)),
                   host => str(Host0)}};
        _ ->
            %% `uri_string:parse/1' answers either a map or `{error, Type, Info}'
            %% (and may throw); anything that is not a scheme+host map is invalid.
            {error, {invalid_endpoint, Endpoint}}
    catch
        _:_ ->
            {error, {invalid_endpoint, Endpoint}}
    end;
endpoint_parts(Other) ->
    {error, {invalid_endpoint, Other}}.

str(V) when is_binary(V) -> binary_to_list(V);
str(V) when is_list(V) -> V;
str(_) -> "".

%%%_* Transport ------------------------------------------------------------

post(Cfg, Body) ->
    Uri = binary_to_list(maps:get(endpoint, Cfg)),
    Timeout = maps:get(timeout_ms, Cfg),
    %% The 4-tuple's `ContentType' supplies `content-type: application/json';
    %% adding it to `Headers' too would send the header twice.
    Headers = extra_headers(Cfg),
    HttpOpts = [{timeout, Timeout}, {connect_timeout, Timeout},
                {autoredirect, false}] ++ tls_http_opts(Cfg),
    ReqOpts = [{body_format, binary}],
    try httpc:request(post, {Uri, Headers, "application/json", Body},
                      HttpOpts, ReqOpts) of
        {ok, {{_, Status, _}, _RespHeaders, _RespBody}}
          when Status >= 200, Status < 300 ->
            ok;
        {ok, {{_, Status, _}, _RespHeaders, RespBody}} ->
            {error, {http_status, Status, head(RespBody)}};
        {error, Reason} ->
            {error, Reason}
    catch
        Class:Reason ->
            {error, {Class, Reason}}
    end.

extra_headers(Cfg) ->
    maps:fold(fun(K, V, Acc) -> [{str(K), str(V)} | Acc] end, [], maps:get(headers, Cfg)).

tls_http_opts(#{scheme := "https"} = Cfg) ->
    [{ssl, ssl_opts(Cfg)}];
tls_http_opts(_Cfg) ->
    [].

ssl_opts(Cfg) ->
    case maps:get(tls_verify, Cfg) of
        false ->
            [{verify, verify_none}];
        true ->
            [{verify, verify_peer}, {depth, 3},
             {customize_hostname_check,
              [{match_fun, public_key:pkix_verify_hostname_match_fun(https)}]}
             | cacerts_opts(maps:get(cacerts, Cfg))]
    end.

cacerts_opts(undefined) ->
    case default_cacerts() of
        [] -> [];
        Certs -> [{cacerts, Certs}]
    end;
cacerts_opts(Certs) when is_list(Certs) ->
    [{cacerts, Certs}].

default_cacerts() ->
    try public_key:cacerts_get() of
        Certs -> Certs
    catch
        _:_ -> []
    end.

head(Body) when is_binary(Body), byte_size(Body) > ?MAX_ERROR_BODY ->
    binary:part(Body, 0, ?MAX_ERROR_BODY);
head(Body) ->
    Body.
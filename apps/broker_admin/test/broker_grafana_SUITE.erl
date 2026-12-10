%% @doc Gap #3 remainder: the shipped Grafana dashboard.
%%
%% The dashboard is an artifact, but an artifact that silently drifts from the
%% metric surface is worse than none. This suite is the guard: it decodes the
%% real JSON and asserts (1) every PromQL `expr' references only metrics that
%% `broker_metrics:key_types/0' actually exports, and (2) every exported key is
%% visualized at least once. Renaming or adding a metric without touching the
%% dashboard therefore fails the build.
%%
%% The route is checked too: it serves the file verbatim as `application/json'
%% and rejects non-GET.
-module(broker_grafana_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() ->
    [dashboard_is_well_formed,
     every_query_references_an_exported_metric,
     every_exported_metric_is_visualized,
     route_serves_the_dashboard].

init_per_suite(Config) ->
    %% The route's only prerequisite is the auth token; default it to empty so
    %% a token left over from another suite cannot turn this into a 401.
    application:set_env(broker_admin, token, <<>>),
    Config.

end_per_suite(_Config) ->
    ok.

%% `broker_metrics:key_types/0' keys are atoms; the metric tokens parsed out of
%% PromQL are binaries, so normalise the registry to binary keys once.
known_metrics() ->
    maps:from_list([{atom_to_binary(K, utf8), T}
                    || {K, T} <- maps:to_list(broker_metrics:key_types())]).

dashboard_is_well_formed(_Config) ->
    Map = broker_grafana:dashboard(),
    #{<<"title">> := Title, <<"panels">> := Panels} = Map,
    ?assertEqual(<<"unified-mq broker">>, Title),
    ?assert(length(Panels) >= 1),
    %% Every panel has a unique id and at least one target with an expr.
    Ids = [maps:get(<<"id">>, P) || P <- Panels],
    ?assertEqual(length(Ids), length(lists:usort(Ids))),
    [?assertMatch(#{<<"targets">> := [#{<<"expr">> := _} | _]}, P) || P <- Panels],
    %% A `${datasource}' template keeps it portable across Prometheus instances.
    #{<<"templating">> := #{<<"list">> := Vars}} = Map,
    ?assert(lists:any(fun(V) -> maps:get(<<"name">>, V) =:= <<"datasource">> end, Vars)),
    ok.

every_query_references_an_exported_metric(_Config) ->
    Known = known_metrics(),
    Refs = referenced_metrics(),
    Unknown = [R || R <- Refs, not maps:is_key(R, Known)],
    ?assertEqual([], Unknown).

every_exported_metric_is_visualized(_Config) ->
    Known = maps:keys(known_metrics()),
    Refs = referenced_metrics(),
    Missing = [K || K <- Known, not lists:member(K, Refs)],
    ?assertEqual([], Missing).

route_serves_the_dashboard(_Config) ->
    {200, CType, Body} = broker_admin_http:handle(
                           get, <<"/api/v1/grafana-dashboard">>, #{}, <<>>),
    ?assertEqual(<<"application/json">>, CType),
    #{<<"title">> := <<"unified-mq broker">>} = json:decode(iolist_to_binary(Body)),
    {405, _, _} = broker_admin_http:handle(
                    post, <<"/api/v1/grafana-dashboard">>, #{}, <<>>),
    ok.

%%%_* Helpers ---------------------------------------------------------------

%% Unique, normalised metric names across every target expr in the dashboard.
referenced_metrics() ->
    Known = known_metrics(),
    lists:usort(lists:flatmap(fun(Expr) -> metric_refs(Expr, Known) end, exprs())).

exprs() ->
    collect_exprs(broker_grafana:dashboard()).

collect_exprs(T) when is_map(T) ->
    lists:flatmap(
      fun({<<"expr">>, V}) when is_binary(V) -> [V];
         ({_K, V}) -> collect_exprs(V)
      end, maps:to_list(T));
collect_exprs(L) when is_list(L) ->
    lists:flatmap(fun collect_exprs/1, L);
collect_exprs(_) ->
    [].

%% Extract identifiers from one PromQL expression and keep only those that name
%% a metric: drop query functions and keywords (`rate', `histogram_quantile',
%% `sum', `by', `le', ...), the `$__rate_interval' range token and numeric
%% bucket bounds, then normalise a histogram suffix (`_bucket'/`_count'/`_sum')
%% back to its base key.
metric_refs(Expr, Known) ->
    Tokens = re:split(Expr, "[^A-Za-z0-9_]+", [{return, binary}]),
    lists:filtermap(fun(T) -> ref(T, Known) end, Tokens).

ref(<<>>, _Known) ->
    false;
ref(Token, Known) ->
    case is_stop(Token) of
        true -> false;
        false -> {true, normalize(Token, Known)}
    end.

normalize(Token, Known) ->
    case maps:get(Token, Known, undefined) of
        undefined -> normalize_suffix(Token, Known);
        _Type -> Token
    end.

normalize_suffix(Token, Known) ->
    case strip_hist_suffix(Token) of
        {Base, _Suffix} ->
            case maps:get(Base, Known, undefined) of
                histogram -> Base;
                _ -> Token
            end;
        none ->
            Token
    end.

strip_hist_suffix(Token) ->
    case has_suffix(Token, <<"_bucket">>) of
        true -> {drop_suffix(Token, <<"_bucket">>), <<"_bucket">>};
        false ->
            case has_suffix(Token, <<"_count">>) of
                true -> {drop_suffix(Token, <<"_count">>), <<"_count">>};
                false ->
                    case has_suffix(Token, <<"_sum">>) of
                        true -> {drop_suffix(Token, <<"_sum">>), <<"_sum">>};
                        false -> none
                    end
            end
    end.

has_suffix(Bin, Suffix) ->
    SB = byte_size(Bin), SS = byte_size(Suffix),
    SB >= SS andalso binary:part(Bin, SB - SS, SS) =:= Suffix.

drop_suffix(Bin, Suffix) ->
    binary:part(Bin, 0, byte_size(Bin) - byte_size(Suffix)).

is_stop(Token) ->
    lists:member(Token, [<<"rate">>, <<"irate">>, <<"increase">>,
                         <<"histogram_quantile">>, <<"sum">>, <<"avg">>,
                         <<"max">>, <<"min">>, <<"count">>, <<"by">>,
                         <<"without">>, <<"on">>, <<"ignoring">>,
                         <<"group_left">>, <<"group_right">>, <<"offset">>,
                         <<"le">>, <<"bool">>, <<"and">>, <<"or">>,
                         <<"unless">>, <<"inf">>, <<"nan">>])
        orelse is_all_digits(Token)
        orelse starts_with_underscore(Token).

is_all_digits(<<>>) ->
    false;
is_all_digits(Bin) ->
    lists:all(fun(C) -> C >= $0 andalso C =< $9 end, binary_to_list(Bin)).

starts_with_underscore(<<$_, _/binary>>) -> true;
starts_with_underscore(_) -> false.
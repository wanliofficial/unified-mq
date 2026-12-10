%% @doc The Grafana dashboard shipped with the broker (gap #3 remainder).
%%
%% `GET /metrics' already exposes the closed Prometheus key set; an operator
%% still has to build panels by hand. This module ships a curated dashboard that
%% visualizes **every** exported metric, so a fresh install has a working view
%% without designing one. The JSON lives under `priv/grafana/' and is loaded from
%% there rather than embedded as an Erlang term, so it can be imported straight
%% into Grafana and diffed as a plain artifact.
%%
%% The dashboard is templated on a `${datasource}' Prometheus variable, so it is
%% portable across environments. `broker_grafana_SUITE' is the drift guard: it
%% asserts every `expr' references a real key from `broker_metrics:key_types/0'
%% and that every key is visualized -- adding or renaming a metric without
%% touching the dashboard fails the suite.
-module(broker_grafana).

-export([json/0, dashboard/0, path/0]).

-define(DASHBOARD, "grafana/unified-mq.json").

%% @doc The dashboard file as bytes, ready to serve or write to disk.
-spec json() -> {ok, binary()} | {error, term()}.
json() ->
    case file:read_file(path()) of
        {ok, Bin} -> {ok, Bin};
        {error, Reason} -> {error, Reason}
    end.

%% @doc The dashboard as a decoded map (the shape the tests inspect).
-spec dashboard() -> map().
dashboard() ->
    case json() of
        {ok, Bin} -> json:decode(Bin);
        {error, Reason} -> erlang:error({grafana_dashboard_unavailable, Reason})
    end.

%% @doc Absolute path to the dashboard file.
-spec path() -> file:filename_all().
path() ->
    filename:join(priv_dir(), ?DASHBOARD).

priv_dir() ->
    case code:priv_dir(broker_admin) of
        Dir when is_list(Dir) ->
            Dir;
        {error, _} ->
            %% A bare checkout that has not been assembled into a lib dir:
            %% resolve relative to this module's beam (…/ebin/.. = app root).
            filename:join([filename:dirname(code:which(?MODULE)), "..", "priv"])
    end.
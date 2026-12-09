%% @doc Supervisor for the periodic reporter (ADR-016 §16.4).
%%
%% The metrics themselves live in counters/atomics, not in a process; the only
%% child is the report loop, and it is absent when `report_interval_ms' is 0.
-module(broker_metrics_sup).
-behaviour(supervisor).

-export([start_link/0, init/1]).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

init([]) ->
    Interval = application:get_env(broker_metrics, report_interval_ms, 60000),
    Children =
        report_child(Interval) ++ otlp_child(),
    {ok, {#{strategy => one_for_one, intensity => 5, period => 10}, Children}}.

report_child(0) ->
    [];
report_child(Ms) when is_integer(Ms), Ms > 0 ->
    [#{id => broker_metrics_server,
       start => {broker_metrics_server, start_link, [Ms]},
       restart => permanent,
       shutdown => 5000,
       type => worker,
       modules => [broker_metrics_server]}];
report_child(Other) ->
    %% Fail loudly: a typo in the interval must not silently disable
    %% observability on a node the gate report depends on.
    erlang:error({invalid_report_interval_ms, Other}).

%% The OTLP/HTTP push exporter (gap #3) is absent unless explicitly enabled, so
%% a deployment that never pushes to a collector does not start the exporter
%% process (its own config validation then fails loudly if enabled but broken).
otlp_child() ->
    case application:get_env(broker_metrics, otlp, #{}) of
        #{enabled := true} ->
            [#{id => broker_metrics_otlp,
               start => {broker_metrics_otlp, start_link, []},
               restart => permanent,
               shutdown => 5000,
               type => worker,
               modules => [broker_metrics_otlp]}];
        _ ->
            []
    end.

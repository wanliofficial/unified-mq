%% @doc Kafka consumer lag (K-14): the gap between a group's committed offset
%% and the log's high watermark, plus the node-wide gauge that makes it
%% observable.
%%
%% Two surfaces:
%%   * `lag/3' — per-group detail, `[#{topic, partition, committed, high, lag}]'.
%%     Exposed to callers as `kafka_group:lag/3' (the coordinator owns the
%%     offsets); the high-watermark lookups run in the caller, not inside the
%%     coordinator's message loop.
%%   * `kafka_consumer_lag_max' — one scalar gauge (ADR-016 closed key set, no
%%     labels) carrying the worst lag on the node. This gen_server refreshes it
%%     every `lag_report_interval_ms' (default 5000).
%%
%% ISR / under-replicated metrics are deliberately absent: this is a single-node
%% broker with replication factor 1 (K-16, permanently out of scope), so every
%% partition is trivially in-sync and none is ever under-replicated.
%%
%% The high watermark is the destination-relative log end, which is exactly
%% `kafka_topic_index:count/2'. A cold index may answer `{warming, P}'; we retry
%% briefly and otherwise report `undefined' rather than a wrong number. Lag is a
%% diagnostic, and the next reporter tick will pick the index up.
-module(kafka_lag).

-behaviour(gen_server).

-export([start_link/0, lag/3, max_lag/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2,
         code_change/3]).

-define(DEFAULT_INTERVAL_MS, 5000).
%% Bounded wait for a warming index on an explicit query: at most 50 ms per
%% `{Topic, Partition}' before it answers `undefined'.
-define(HW_RETRIES, 5).
-define(HW_RETRY_MS, 10).

%%%_* API ------------------------------------------------------------------

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

%% @doc Per-group lag for the group's committed offsets. `Topics' is `all' or
%% `[{Topic, [Partition]}]', like `kafka_group:fetch_offsets/3'. Partitions with
%% no committed offset (returned as `-1') are omitted: there is nothing to
%% measure against.
-spec lag(binary(), binary(), all | [{binary(), [integer()]}]) -> [map()].
lag(Tenant, Group, Topics) ->
    Entries = kafka_group:fetch_offsets(Tenant, Group, Topics),
    [entry(T, P, O) || {T, P, O, _Metadata} <- Entries, O >= 0].

%% @doc The largest lag across every committed offset on the node, or 0 when
%% there is nothing to measure. Backs `kafka_consumer_lag_max'.
-spec max_lag() -> non_neg_integer().
max_lag() ->
    lists:foldl(fun entry_max/2, 0, kafka_group:all_committed()).

entry_max({_Tenant, _Group, Topic, Partition, Committed}, Acc)
  when Committed >= 0 ->
    case high_watermark(Topic, Partition) of
        undefined -> Acc;
        High -> max(Acc, max(0, High - Committed))
    end;
entry_max(_Other, Acc) ->
    Acc.

entry(Topic, Partition, Committed) ->
    High = high_watermark(Topic, Partition),
    #{topic => Topic,
      partition => Partition,
      committed => Committed,
      high => High,
      lag => lag_value(High, Committed)}.

lag_value(undefined, _Committed) -> undefined;
lag_value(High, Committed) when High > Committed -> High - Committed;
lag_value(_High, _Committed) -> 0.

%% The logical end of `kafka/<Topic>' inside a physical partition is the
%% destination-relative count, i.e. the next offset a consumer would read.
high_watermark(Topic, Partition) ->
    Destination = <<"kafka/", Topic/binary>>,
    high_watermark(Destination, Partition, ?HW_RETRIES).

high_watermark(Destination, Partition, Retries) ->
    try kafka_topic_index:count(Partition, Destination) of
        {ok, High} ->
            High;
        {warming, _} when Retries > 0 ->
            timer:sleep(?HW_RETRY_MS),
            high_watermark(Destination, Partition, Retries - 1);
        _ ->
            undefined
    catch
        exit:_ -> undefined
    end.

%%%_* gen_server -----------------------------------------------------------

init([]) ->
    Interval = application:get_env(broker_proto_kafka, lag_report_interval_ms,
                                   ?DEFAULT_INTERVAL_MS),
    erlang:send_after(Interval, self(), tick),
    {ok, #{interval => Interval}}.

handle_call(_Req, _From, State) ->
    {reply, {error, unsupported}, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info(tick, #{interval := Interval} = State) ->
    %% Observability must never take the reporter (or the node) down: a missing
    %% metrics service or a transient index failure just skips this tick.
    _ = try broker_metrics:gauge(kafka_consumer_lag_max, max_lag())
        catch _:_ -> ok
        end,
    erlang:send_after(Interval, self(), tick),
    {noreply, State};
handle_info(_Other, State) ->
    {noreply, State}.

terminate(_Reason, _State) ->
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

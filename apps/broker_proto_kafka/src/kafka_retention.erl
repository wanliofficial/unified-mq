%% @doc Kafka-side log retention (K-10), driven by a tick and by the storage
%% GC hook.
%%
%% The problem this closes (design `docs/design/k10-kafka-retention.md'): a
%% broker partition is shared by every protocol, so `wal_gc' only ever deletes
%% when `broker_subscription' cursors advance `committed', and Kafka Fetch does
%% neither. A pure-Kafka partition therefore grows without bound, and a shared
%% partition can have its prefix deleted under the K-08 index's feet.
%%
%% Two entry points, one order of operations:
%%
%%   * `install_hook/0' installs the generic `wal_gc' pre-delete hook so any
%%     path that is about to unlink segments first moves the index's logical
%%     base (and persists it) out of the way.
%%   * The tick computes, per partition, a safe cut that is the minimum of the
%%     policy boundary and the *durable* safety ceiling, then advances the
%%     index base, raises `committed' only on partitions with no subscription
%%     cursor, and finally truncates.
%%
%% The order matters and is not interchangeable: the base is persisted *before*
%% the records disappear, so a crash in between leaves a consistent, if
%% slightly larger, log.
%%
%% Size retention is deliberately not re-implemented here: bytes belong to the
%% whole shared partition, so `broker_storage.retention.max_bytes' stays the
%% policy and this module only makes sure `committed' is not the thing pinning
%% Kafka-only partitions.
-module(kafka_retention).

-behaviour(gen_server).

-include_lib("broker_core/include/broker_message.hrl").

-export([start_link/0, install_hook/0, uninstall_hook/0,
         before_delete/2, sweep/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2,
         code_change/3]).

-define(PAGE, 256).
-define(DEFAULT_CHECK_INTERVAL_MS, 60000).
%% A time-boundary scan walks the whole partition once per tick. It is not on a
%% request path, so the cost is bounded by the interval instead.

-record(st, {interval :: pos_integer(), ms :: non_neg_integer(),
             timer :: reference() | undefined}).

%%%_* Public API ---------------------------------------------------------

%% Installed by `init/1' and erased by `terminate/2'. The index worker always
%% runs, so the hook is always present: it is what makes the index base durable
%% before *any* deletion path (`wal_gc' policy or the Kafka time sweep) unlinks
%% segments. With no retention configured it is simply never called.
-spec install_hook() -> ok.
install_hook() ->
    persistent_term:put({broker_storage, before_truncate},
                        fun(P, Before) -> before_delete(P, Before) end),
    ok.

-spec uninstall_hook() -> ok.
uninstall_hook() ->
    _ = persistent_term:erase({broker_storage, before_truncate}),
    ok.

%% `wal_gc' calls this before it unlinks anything (design §4.1). `ok' means the
%% index base is durable at or past `Before'; an error makes the sweep skip the
%% partition, which is the only safe answer when the index is warming or down.
-spec before_delete(partition_id(), offset()) -> ok | {error, term()}.
before_delete(P, Before) ->
    try kafka_topic_index:advance_base(P, Before) of
        ok -> ok;
        {error, _} = Error -> Error
    catch
        exit:_ -> {error, index_unavailable}
    end.

%% One sweep, safe to call from tests and an operator console.
-spec sweep() -> ok.
sweep() ->
    case whereis(?MODULE) of
        undefined -> ok;
        Pid -> gen_server:call(Pid, sweep, 30000)
    end.

%%%_* gen_server ---------------------------------------------------------

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

init([]) ->
    Enabled = application:get_env(broker_proto_kafka, retention_enabled, false),
    Ms = application:get_env(broker_proto_kafka, retention_ms, 0),
    Interval = case Enabled andalso Ms > 0 of
                   true ->
                       application:get_env(broker_proto_kafka,
                                           retention_check_interval_ms,
                                           ?DEFAULT_CHECK_INTERVAL_MS);
                   false ->
                       0
               end,
    %% The pre-delete hook is installed whenever the index runs, independent of
    %% the time policy: `wal_gc' may still delete on its own schedule, and the
    %% index base must move first or the survivors renumber.
    ok = install_hook(),
    {ok, schedule(#st{interval = Interval, ms = Ms}, Interval)}.

handle_call(sweep, _From, St) ->
    {reply, do_sweep(St#st.ms), St};
handle_call(_Req, _From, St) ->
    {reply, {error, unsupported}, St}.

handle_cast(_Msg, St) ->
    {noreply, St}.

handle_info(tick, St) ->
    ok = do_sweep(St#st.ms),
    {noreply, schedule(St, St#st.interval)};
handle_info(_Msg, St) ->
    {noreply, St}.

terminate(_Reason, _St) ->
    _ = uninstall_hook(),
    ok.

code_change(_OldVsn, St, _Extra) ->
    {ok, St}.

%%%_* Sweep --------------------------------------------------------------

do_sweep(Ms) when Ms =< 0 ->
    ok;
do_sweep(Ms) ->
    Now = erlang:system_time(millisecond),
    lists:foreach(fun(P) -> sweep_partition(P, Now, Ms) end,
                  broker_queue:partition_ids()),
    ok.

sweep_partition(P, Now, Ms) ->
    case broker_queue:watermarks(P) of
        {ok, Committed, High} when High > 1 ->
            case safety_ceiling(P, Committed) of
                skip ->
                    ok;
                Ceiling ->
                    TimeCut = time_cut(P, Now - Ms, High),
                    Cut0 = lists:min([High, Ceiling, TimeCut]),
                    case Cut0 > max(base_phys(P), 1) of
                        false ->
                            ok;
                        true ->
                            cut(P, Cut0)
                    end
            end;
        _ ->
            ok
    end.

%% The durable ceiling (design §4): `committed + 1' while any subscription
%% cursor exists, the high watermark on a partition nothing else reads. The
%% *durable* `committed' is deliberate -- the in-memory cursor may run ahead of
%% what is on disk, and deleting past the durable point would let a crash rewind
%% a cursor below the deleted prefix (a consumer would then miss records it
%% should still see). A partition we cannot even ask about is skipped.
safety_ceiling(P, Committed) ->
    case broker_subscription:min_cursor(P) of
        none ->
            {ok, _C, High} = broker_queue:watermarks(P),
            High;
        {error, _} ->
            skip;
        {ok, _M} ->
            Committed + 1
    end.

cut(P, Cut0) ->
    %% Raise `committed' first, but only up to what the policy allows: it is
    %% monotone and the storage guard would refuse a lower value anyway, so the
    %% effective ceiling is read back rather than assumed.
    _ = maybe_advance_committed(P, Cut0),
    {ok, Committed, _High} = broker_queue:watermarks(P),
    Cut = erlang:min(Cut0, Committed + 1),
    case Cut > max(base_phys(P), 1) of
        false ->
            ok;
        true ->
            case kafka_topic_index:advance_base(P, Cut) of
                ok ->
                    _ = broker_queue:truncate(P, Cut),
                    ok;
                {error, _Reason} ->
                    %% The base is not durable: the log must not shrink past a
                    %% state the index cannot vouch for. The next tick retries.
                    logger:warning("kafka retention skipped partition ~p cut ~p: ~p",
                                   [P, Cut, _Reason]),
                    ok
            end
    end.

maybe_advance_committed(P, Cut0) ->
    case broker_queue:watermarks(P) of
        {ok, C, _High} when Cut0 - 1 > C ->
            try broker_queue:advance_committed(P, Cut0 - 1) of
                ok -> ok;
                {error, _} -> ok
            catch
                _:_ -> ok
            end;
        _ ->
            ok
    end.

base_phys(P) ->
    case kafka_topic_index:log_base(P) of
        {ok, B} -> B;
        {error, _} -> 0
    end.

%% First physical offset of a record that is *not* expired for every Kafka
%% destination in the partition. A destination with no surviving record (all
%% expired) contributes nothing, so it cannot pull the cut backwards. When every
%% destination is fully expired the whole partition is deletable (`High').
time_cut(P, Cutoff, High) ->
    case scan_destinations(P, 0, High, Cutoff, #{}) of
        Map when map_size(Map) =:= 0 ->
            High;
        Map ->
            maps:fold(fun(_D, Phys, Acc) -> erlang:min(Phys, Acc) end, High, Map)
    end.

scan_destinations(_P, From, High, _Cutoff, Acc) when From >= High ->
    Acc;
scan_destinations(P, From, High, Cutoff, Acc) ->
    case broker_queue:read_from(P, From, ?PAGE) of
        {ok, [], _Next} ->
            Acc;
        {ok, Page, Next} ->
            Next1 = case Next > From of true -> Next; false -> From + ?PAGE end,
            scan_destinations(P, Next1, High, Cutoff,
                              first_fresh(Page, Cutoff, Acc));
        {error, _} ->
            Acc
    end.

%% Record the first physical position per destination whose `created_at' is at
%% or after the cutoff. Foreign tenants count the same way: the cutoff is a
%% physical property of the shared log, not of a topic.
first_fresh([], _Cutoff, Acc) ->
    Acc;
first_fresh([{Abs, Msg} | Rest], Cutoff, Acc) ->
    D = Msg#broker_message.destination,
    case maps:is_key(D, Acc) orelse Msg#broker_message.created_at < Cutoff of
        true -> first_fresh(Rest, Cutoff, Acc);
        false -> first_fresh(Rest, Cutoff, Acc#{D => Abs})
    end.

%%%_* Schedule -----------------------------------------------------------

schedule(St, Interval) when is_integer(Interval), Interval > 0 ->
    St#st{timer = erlang:send_after(Interval, self(), tick)};
schedule(St, _Interval) ->
    St#st{timer = undefined}.

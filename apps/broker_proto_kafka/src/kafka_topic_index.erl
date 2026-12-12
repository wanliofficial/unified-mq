%% @doc Incremental logical-offset index for Kafka topics (K-08).
%%
%% A broker partition is shared by every topic and protocol, but a Kafka
%% consumer's offset must be "the Nth record of *this* destination in the
%% partition". Before this module every Fetch, Produce and latest-offset query
%% counted that from physical offset 0, so the cost grew with the whole log.
%%
%% This process drains each partition **once, in physical order**, and keeps a
%% per-destination counter plus two sparse charts:
%%
%%   * `anchors'  maps `{Partition, Destination, Logical}' -> Physical, written
%%     every `?ANCHOR_INTERVAL' matching records. Fetch uses it to jump from a
%%     logical offset to a physical one in O(log n + one interval).
%%   * `checkpoints' maps `{Partition, Destination, Physical}' -> Count, written
%%     every `?CHECKPOINT_INTERVAL' physical records. Produce's base offset
%%     (`count_before/3') reads at most one interval of records from the
%%     nearest checkpoint instead of the whole partition.
%%
%% The counter is always "records below `cursor'", so the offset space is
%% monotonic: it is assigned in append order and never recomputed, unlike the
%% old derive-by-scan scheme. That is what lets K-10 delete a prefix without
%% shifting the offsets above it: `advance_base/2' pins the per-destination
%% counts at the new log start ("records before this physical offset"), and the
%% surviving records keep the offsets they were given.
%%
%% Design and trade-offs: `docs/design/k08-kafka-offset-index.md'.
%%
%% The process is deliberately Kafka-local: `broker_storage''s behavior is
%% frozen by ADR-011 §11.1, and a storage callback would affect every protocol.
%% All reads go through `broker_queue:read_from/3' (so cross-node routing is
%% unchanged); if the process is absent or restarts, `kafka_conn' falls back to
%% the old full scan and only the performance changes, never the answers.
-module(kafka_topic_index).

-behaviour(gen_server).

-include_lib("broker_core/include/broker_message.hrl").

-export([start_link/0, start_link/1]).
-export([fetch/5, count/2, count_before/3, advance_base/2, set_floor/3,
         logical_start/2, log_base/1, stats/0, reset/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2,
         code_change/3]).

-export_type([options/0]).

%% Anchor/checkpoint spacing. 256 keeps both charts a few thousand entries per
%% million records and bounds every lookup to one physical page's worth of
%% re-scanning.
-define(ANCHOR_INTERVAL, 256).
-define(CHECKPOINT_INTERVAL, 256).
-define(PAGE, 256).
-define(CALL_TIMEOUT, 30000).

%% Drain budget. A cold index on a large log would otherwise drain the whole
%% partition inside one `handle_call', blocking every connection for minutes on
%% a 1M-record partition (observed: >30 s, the gen_server call timed out). Calls
%% therefore stop after one chunk and answer `{warming, P}'; `kafka_conn' falls
%% back to the full scan for that request (same answer, old cost) while a
%% background chain keeps draining in chunks. `?DRAIN_CHAIN_MAX' bounds one
%% chain so an append rate higher than the drain rate cannot peg a scheduler
%% forever; the next query restarts it.
-define(DRAIN_CHUNK, 4096).
-define(DRAIN_CHAIN_MAX, 32).

-define(CURSOR, kafka_topic_index_cursor).
-define(COUNT, kafka_topic_index_count).
-define(ANCHORS, kafka_topic_index_anchors).
-define(CHECKPOINTS, kafka_topic_index_checkpoints).
-define(BASE, kafka_topic_index_base).
-define(BASE_PHYS, kafka_topic_index_base_phys).
-define(FLOORS, kafka_topic_index_floors).
-define(STATS, kafka_topic_index_stats).

%% State file schema: `#{version => 1, partitions => #{P => Part}}' where
%% `Part = #{base_phys, bases, floors}'. One small file for the whole node;
%% written only by `advance_base/2' and `set_floor/3'.
-define(STATE_VERSION, 1).

-type reader() :: fun((partition_id(), offset(), pos_integer()) ->
                          {ok, [{offset(), #broker_message{}}], offset()}
                              | {error, term()}).
-type high() :: fun((partition_id()) ->
                        {ok, offset(), offset()} | {error, term()}).
-type options() :: #{reader => reader(), high => high(),
                     drain_chunk => pos_integer(),
                     state_path => file:filename_all() | undefined}.

-record(st, {reader :: reader(), high :: high(),
             chunk = ?DRAIN_CHUNK :: pos_integer(),
             state_path :: file:filename_all() | undefined,
             draining = #{} :: #{partition_id() => true}}).

%%%_* API ----------------------------------------------------------------

%% @doc Production entry point: the durable base/floor file lives under the
%% broker's `data_dir', beside (but outside) the WAL that `wal_gc' scans.
start_link() ->
    start_link(#{state_path => default_state_path()}).

%% @doc `Options' lets the unit suite inject a log and a state path. With no
%% `state_path' the process is purely in-memory (the pre-K-10 behaviour).
-spec start_link(options()) -> {ok, pid()} | {error, term()}.
start_link(Options) ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, Options, []).

%% @doc Tenant-filtered entries from logical `From', at most `Limit' payload
%% bytes (always at least one record). `Total' is the destination count at the
%% snapshot the call drained to; the caller keeps the existing
%% `OFFSET_OUT_OF_RANGE' decision (it knows the Kafka error code).
%%
%% A cold index on a large log answers `{warming, Partition}' instead of
%% blocking for the whole drain; `kafka_conn' falls back to its full scan for
%% that request while a background chain catches the index up.
-spec fetch(partition_id(), binary(), binary() | undefined, integer(),
            pos_integer()) ->
               {ok, non_neg_integer(), [{offset(), #broker_message{}}]}
                   | {warming, partition_id()}
                   | {error, term()}.
fetch(Partition, Destination, Tenant, From, Limit) ->
    gen_server:call(?MODULE,
                    {fetch, Partition, Destination, Tenant, From, Limit},
                    ?CALL_TIMEOUT).

-spec count(partition_id(), binary()) ->
               {ok, non_neg_integer()} | {warming, partition_id()}
                   | {error, term()}.
count(Partition, Destination) ->
    gen_server:call(?MODULE, {count, Partition, Destination}, ?CALL_TIMEOUT).

%% @doc Logical offset of the first destination record at or after `Physical'.
%% Produce uses it for `base_offset' without scanning the whole partition.
-spec count_before(partition_id(), binary(), offset()) ->
                      {ok, non_neg_integer()} | {warming, partition_id()}
                          | {error, term()}.
count_before(Partition, Destination, Physical) ->
    gen_server:call(?MODULE,
                    {count_before, Partition, Destination, Physical},
                    ?CALL_TIMEOUT).

%% @doc Move the retention base to `Physical' (K-10 hand-off). Called **before**
%% the segments below it are deleted, while the records are still readable: the
%% per-destination counts at that point are pinned as the new logical base, so a
%% later rebuild does not renumber the surviving records.
-spec advance_base(partition_id(), offset()) ->
                      ok | {error, term()}.
advance_base(Partition, Physical) ->
    gen_server:call(?MODULE, {advance_base, Partition, Physical}, ?CALL_TIMEOUT).

%% @doc `DeleteRecords(21)' floor for one destination (K-10). The value is
%% clamped to `[logical_start, high]' and persisted before ETS changes, so a
%% restart still reports the same low watermark. It never deletes physical
%% records: that is the retention driver's job, once every topic agrees.
-spec set_floor(partition_id(), binary(), integer()) ->
                   {ok, non_neg_integer()} | {warming, partition_id()}
                       | {error, term()}.
set_floor(Partition, Destination, Offset) ->
    gen_server:call(?MODULE,
                    {set_floor, Partition, Destination, Offset},
                    ?CALL_TIMEOUT).

%% @doc Effective logical start: `max(base count, DeleteRecords floor)'. No
%% drain: this is the boundary the caller must compare a Fetch offset against,
%% and the base/floor are already known (loaded from disk on restart).
-spec logical_start(partition_id(), binary()) ->
                       {ok, non_neg_integer()} | {error, term()}.
logical_start(Partition, Destination) ->
    gen_server:call(?MODULE, {logical_start, Partition, Destination},
                    ?CALL_TIMEOUT).

%% @doc The durable physical base for a partition, i.e. the first physical
%% offset the index still accounts for. `wal_gc' uses it to decide whether a
%% cut would actually move anything.
-spec log_base(partition_id()) -> {ok, offset()} | {error, term()}.
log_base(Partition) ->
    gen_server:call(?MODULE, {log_base, Partition}, ?CALL_TIMEOUT).

-spec stats() -> map().
stats() ->
    gen_server:call(?MODULE, stats).

-spec reset() -> ok.
reset() ->
    gen_server:call(?MODULE, reset).

%%%_* gen_server ---------------------------------------------------------

init(Options) ->
    create_tables(),
    StatePath = maps:get(state_path, Options, undefined),
    case load_state(StatePath) of
        ok ->
            {ok, #st{reader = maps:get(reader, Options, fun default_reader/3),
                     high = maps:get(high, Options, fun default_high/1),
                     chunk = maps:get(drain_chunk, Options, ?DRAIN_CHUNK),
                     state_path = StatePath}};
        {error, Reason} ->
            %% Silently starting empty would renumber every surviving offset
            %% (the file is the only record of what was already deleted).
            {stop, {index_state_unreadable, StatePath, Reason}}
    end.

handle_call({fetch, P, D, Tenant, From, Limit}, _From, St) ->
    case drain(P, infinity, St#st.chunk, St) of
        ok ->
            Total = destination_count(P, D),
            Start = logical_start_value(P, D),
            Reply =
                case From < Start orelse From > Total of
                    true -> {error, offset_out_of_range};
                    false -> collect(P, D, Tenant, From, Total, Limit, St)
                end,
            bump(lookups),
            {reply, Reply, St};
        {more, P} ->
            {reply, {warming, P}, ensure_draining(P, St)};
        {error, _} = Error ->
            {reply, Error, St}
    end;
handle_call({count, P, D}, _From, St) ->
    case drain(P, infinity, St#st.chunk, St) of
        ok ->
            bump(lookups),
            {reply, {ok, destination_count(P, D)}, St};
        {more, P} ->
            {reply, {warming, P}, ensure_draining(P, St)};
        {error, _} = Error ->
            {reply, Error, St}
    end;
handle_call({count_before, P, D, Physical}, _From, St) ->
    Reply =
        case drain(P, Physical, St#st.chunk, St) of
            ok ->
                case cursor(P) =< Physical of
                    %% Drained exactly to the boundary (or the log ends before
                    %% it): the running count *is* the count before it.
                    true -> {ok, destination_count(P, D)};
                    false -> {ok, checkpoint_count_before(P, D, Physical, St)}
                end;
            {more, P} ->
                {warming, P};
            {error, _} = Error ->
                Error
        end,
    case Reply of
        {warming, P} ->
            {reply, Reply, ensure_draining(P, St)};
        _ ->
            bump(lookups),
            {reply, Reply, St}
    end;
handle_call({advance_base, P, Physical}, _From, St) ->
    case drain(P, infinity, St#st.chunk, St) of
        ok ->
            {reply, do_advance_base(P, Physical, St), St};
        {more, P} ->
            {reply, {error, warming_up}, ensure_draining(P, St)};
        {error, _} = Error ->
            {reply, Error, St}
    end;
handle_call({set_floor, P, D, Requested}, _From, St) ->
    case drain(P, infinity, St#st.chunk, St) of
        ok ->
            {reply, do_set_floor(P, D, Requested, St), St};
        {more, P} ->
            {reply, {warming, P}, ensure_draining(P, St)};
        {error, _} = Error ->
            {reply, Error, St}
    end;
handle_call({logical_start, P, D}, _From, St) ->
    {reply, {ok, logical_start_value(P, D)}, St};
handle_call({log_base, P}, _From, St) ->
    {reply, {ok, base_phys(P)}, St};
handle_call(stats, _From, St) ->
    {reply, read_stats(), St};
handle_call(reset, _From, St) ->
    lists:foreach(fun(T) -> ets:delete_all_objects(T) end,
                  [?CURSOR, ?COUNT, ?ANCHORS, ?CHECKPOINTS, ?BASE, ?BASE_PHYS,
                   ?FLOORS, ?STATS]),
    reset_stats(),
    _ = case St#st.state_path of
            undefined -> ok;
            Path -> file:delete(Path)
        end,
    {reply, ok, St#st{draining = #{}}};
handle_call(_Req, _From, St) ->
    {reply, {error, unsupported}, St}.

handle_cast(_Msg, St) ->
    {noreply, St}.

handle_info({drain, P, Left}, #st{draining = D} = St) ->
    case drain(P, infinity, St#st.chunk, St) of
        ok ->
            {noreply, St#st{draining = maps:remove(P, D)}};
        {more, P} when Left > 1 ->
            erlang:send_after(0, self(), {drain, P, Left - 1}),
            {noreply, St};
        {more, P} ->
            %% Give the next query a chance to restart the chain instead of
            %% spinning when appends keep outrunning the drain.
            {noreply, St#st{draining = maps:remove(P, D)}};
        {error, _} ->
            {noreply, St#st{draining = maps:remove(P, D)}}
    end;
handle_info(_Msg, St) ->
    {noreply, St}.

terminate(_Reason, _St) ->
    ok.

code_change(_OldVsn, St, _Extra) ->
    {ok, St}.

%%%_* Drain --------------------------------------------------------------

%% Read every record below `Target' that has not been read yet, in physical
%% order, but stop after `Budget' records and return `{more, P}'. Appends that
%% land after the captured High are left for the next call; `Target' can also be
%% a Produce boundary (`FirstPhysical'), which is how base_offset is counted
%% without counting the batch itself.
drain(_P, Target, _Budget, _St) when Target =< 0 ->
    ok;
drain(P, Target0, Budget, #st{high = High0} = St) ->
    case High0(P) of
        {ok, _Committed, High} ->
            drain_to(P, min(Target0, High), Budget, St);
        {error, _} = Error ->
            Error
    end.

drain_to(P, Target, Budget, St) ->
    case cursor(P) of
        Cursor when Cursor >= Target ->
            ok;
        Cursor ->
            case (St#st.reader)(P, Cursor, ?PAGE) of
                {ok, [], _Next} ->
                    %% A gap (compaction/tombstones) or the high watermark was
                    %% reached; `Target' records the furthest point known not to
                    %% hold this partition's records, so the next call resumes
                    %% after it instead of re-reading the gap.
                    ets:insert(?CURSOR, {P, Target}),
                    ok;
                {ok, Page, Next} ->
                    {Applied, LastAbs} = apply_page(P, Page, Target),
                    ets:update_counter(?STATS, scanned, Applied, {scanned, 0}),
                    Next1 = next_cursor(Cursor, Next, LastAbs, Target),
                    ets:insert(?CURSOR, {P, Next1}),
                    case Next1 > Cursor of
                        false ->
                            {error, {non_advancing_read, Cursor, Next1}};
                        true ->
                            Budget1 = Budget - Applied,
                            case Budget1 =< 0 andalso Next1 < Target of
                                true -> {more, P};
                                false -> drain_to(P, Target, Budget1, St)
                            end
                    end;
                {error, _} = Error ->
                    Error
            end
    end.

next_cursor(_Cursor, _Next, undefined, Target) ->
    Target;
next_cursor(_Cursor, _Next, LastAbs, Target) when LastAbs + 1 >= Target ->
    Target;
next_cursor(_Cursor, Next, _LastAbs, _Target) ->
    Next.

apply_page(P, Page, Target) ->
    apply_page(P, Page, Target, 0, undefined).

apply_page(_P, [], _Target, Applied, LastAbs) ->
    {Applied, LastAbs};
apply_page(_P, [{Abs, _Msg} | _Rest], Target, Applied, LastAbs)
  when Abs >= Target ->
    {Applied, LastAbs};
apply_page(P, [{Abs, Msg} | Rest], Target, Applied, _LastAbs) ->
    index_record(P, Abs, Msg),
    apply_page(P, Rest, Target, Applied + 1, Abs).

index_record(P, Abs, #broker_message{destination = D}) ->
    K = destination_count(P, D),
    case K rem ?ANCHOR_INTERVAL of
        0 -> ets:insert(?ANCHORS, {{P, D, K}, Abs});
        _ -> ok
    end,
    ets:insert(?COUNT, {{P, D}, K + 1}),
    case (Abs + 1) rem ?CHECKPOINT_INTERVAL of
        0 -> checkpoint(P, Abs + 1);
        _ -> ok
    end,
    ok.

%% Snapshot every destination's count at physical `C'. Records at or after `C'
%% are not counted yet, so `count_before(C')' for `C' =< C'' < C + interval'
%% needs at most one interval of re-scanning from here.
checkpoint(P, C) ->
    Counts = ets:foldl(fun({{P1, D}, K}, Acc) when P1 =:= P -> [{D, K} | Acc];
                           (_, Acc) -> Acc
                        end, [], ?COUNT),
    lists:foreach(fun({D, K}) -> ets:insert(?CHECKPOINTS, {{P, D, C}, K}) end,
                  Counts),
    ok.

%% Start one background drain chain for `P' if none is running. The chain is a
%% self-message (not `handle_continue') so queued callers are always served
%% between chunks; `?DRAIN_CHAIN_MAX' bounds it.
ensure_draining(P, #st{draining = D} = St) ->
    case maps:is_key(P, D) of
        true ->
            St;
        false ->
            erlang:send_after(0, self(), {drain, P, ?DRAIN_CHAIN_MAX}),
            St#st{draining = D#{P => true}}
    end.

%%%_* Fetch --------------------------------------------------------------

collect(P, D, Tenant, From, Total, Limit, St) ->
    {K0, Phys0} = anchor_for_logical(P, D, From),
    collect_loop(P, D, Tenant, From, Total, Limit, Phys0, K0, 0, [], St).

collect_loop(P, D, Tenant, From, Total, Limit, Phys, K, Bytes, Acc, St) ->
    case (St#st.reader)(P, Phys, ?PAGE) of
        {ok, [], _Next} ->
            {ok, Total, lists:reverse(Acc)};
        {ok, Page, Next} ->
            %% `fetched' is what a Fetch costs: physical records the index had
            %% to read (page-granular). It shows Fetch reads the anchor + window,
            %% not the whole partition.
            ets:update_counter(?STATS, fetched, length(Page), {fetched, 0}),
            case scan_page(Page, D, Tenant, From, Total, Limit, K, Bytes, Acc) of
                {done, Acc1, _K1, _Bytes1} ->
                    {ok, Total, lists:reverse(Acc1)};
                {continue, Acc1, K1, Bytes1} when Next > Phys ->
                    collect_loop(P, D, Tenant, From, Total, Limit, Next, K1,
                                 Bytes1, Acc1, St);
                {continue, _Acc1, _K1, _Bytes1} ->
                    {error, {non_advancing_read, Phys, Next}}
            end;
        {error, _} = Error ->
            Error
    end.

scan_page([], _D, _Tenant, _From, _Total, _Limit, K, Bytes, Acc) ->
    {continue, Acc, K, Bytes};
scan_page([{_Abs, Msg} | Rest], D, Tenant, From, Total, Limit, K, Bytes, Acc) ->
    case Msg#broker_message.destination =:= D of
        false ->
            scan_page(Rest, D, Tenant, From, Total, Limit, K, Bytes, Acc);
        true when K >= Total ->
            {done, Acc, K, Bytes};
        true ->
            Size = byte_size(Msg#broker_message.payload) + 64,
            Take = K >= From andalso
                   (Tenant =:= undefined orelse
                    Msg#broker_message.tenant_id =:= Tenant),
            case Take andalso Acc =/= [] andalso Bytes + Size > Limit of
                true ->
                    {done, Acc, K, Bytes};
                false ->
                    {Acc1, Bytes1} =
                        case Take of
                            true -> {[{K, Msg} | Acc], Bytes + Size};
                            false -> {Acc, Bytes}
                        end,
                    scan_page(Rest, D, Tenant, From, Total, Limit, K + 1,
                              Bytes1, Acc1)
            end
    end.

%%%_* Charts -------------------------------------------------------------

%% Nearest anchor at or before logical `From', or the retention base.
anchor_for_logical(P, D, From) ->
    {BaseK, BasePhys} = base(P, D),
    case ets:prev(?ANCHORS, {P, D, From + 1}) of
        {P, D, K0} = Key when K0 >= BaseK ->
            {K0, ets:lookup_element(?ANCHORS, Key, 2)};
        _ ->
            {BaseK, BasePhys}
    end.

%% Count of destination `D' strictly before physical `Physical', starting from
%% the nearest checkpoint and re-scanning at most one interval.
checkpoint_count_before(P, D, Physical, St) ->
    {BaseK, BasePhys} = base(P, D),
    case Physical =< BasePhys of
        true ->
            BaseK;
        false ->
            case ets:prev(?CHECKPOINTS, {P, D, Physical}) of
                {P, D, C0} = Key when C0 >= BasePhys ->
                    K0 = ets:lookup_element(?CHECKPOINTS, Key, 2),
                    K0 + count_range(P, D, C0, Physical, St);
                _ ->
                    BaseK + count_range(P, D, BasePhys, Physical, St)
            end
    end.

count_range(P, D, From, To, St) ->
    count_range(P, D, From, To, 0, St).

count_range(_P, _D, From, To, Acc, _St) when From >= To ->
    Acc;
count_range(P, D, From, To, Acc, St) ->
    case (St#st.reader)(P, From, ?PAGE) of
        {ok, [], _Next} ->
            Acc;
        {ok, Page, Next} ->
            Acc1 = count_page(Page, D, To, Acc),
            Next1 = range_next(Next, Page, From, To),
            case Next1 > From of
                true -> count_range(P, D, Next1, To, Acc1, St);
                false -> Acc1
            end;
        {error, _} ->
            Acc
    end.

range_next(Next, _Page, _From, To) when Next >= To ->
    To;
range_next(Next, _Page, _From, _To) ->
    Next.

count_page([], _D, _To, Acc) ->
    Acc;
count_page([{Abs, _} | _], _D, To, Acc) when Abs >= To ->
    Acc;
count_page([{_Abs, #broker_message{destination = D}} | Rest], D, To, Acc) ->
    count_page(Rest, D, To, Acc + 1);
count_page([_ | Rest], D, To, Acc) ->
    count_page(Rest, D, To, Acc).

%%%_* Base / totals -------------------------------------------------------

base(P, D) ->
    case ets:lookup(?BASE, {P, D}) of
        [{_, {K, Phys}}] ->
            {K, Phys};
        [] ->
            case ets:lookup(?BASE_PHYS, P) of
                [{_, Phys}] -> {0, Phys};
                [] -> {0, 0}
            end
    end.

floor(P, D) ->
    case ets:lookup(?FLOORS, {P, D}) of
        [{_, F}] -> F;
        [] -> 0
    end.

%% The low watermark Kafka reports and Fetch validates against.
logical_start_value(P, D) ->
    {BaseK, _Phys} = base(P, D),
    erlang:max(BaseK, floor(P, D)).

destination_count(P, D) ->
    case ets:lookup(?COUNT, {P, D}) of
        [{_, K}] -> K;
        [] -> 0
    end.

cursor(P) ->
    case ets:lookup(?CURSOR, P) of
        [{_, Cursor}] -> Cursor;
        [] -> 0
    end.

do_advance_base(P, Physical, St) ->
    case Physical >= base_phys(P) of
        false ->
            {error, {base_regression, P, {base_phys(P), Physical}}};
        true ->
            %% The caller has already drained to the high watermark, so the
            %% charts and counts cover every surviving record. Pin every
            %% destination's count at `Physical' *before* dropping the charts
            %% below it: the surviving records then keep their offsets.
            Dests = known_destinations(P),
            Bases = [{D, checkpoint_count_before(P, D, Physical, St)}
                     || D <- Dests, Physical > element(2, base(P, D))],
            Part = #{base_phys => Physical,
                     bases => maps:from_list(
                                [{D, K} || {D, K} <- Bases]),
                     floors => partition_floors(P)},
            Part1 = Part#{bases := maps:merge(maps:get(bases, Part),
                                              base_counts(P))},
            case persist_snapshot(St#st.state_path, P, Part1) of
                ok ->
                    commit_base(P, Physical, Bases),
                    ok;
                {error, _} = Error ->
                    Error
            end
    end.

base_phys(P) ->
    case ets:lookup(?BASE_PHYS, P) of
        [{_, Phys}] -> Phys;
        [] -> 0
    end.

%% Destinations seen in the log, plus any that only survive in the persisted
%% base/floor charts (a topic that has no live records after a truncation).
known_destinations(P) ->
    lists:usort(partition_destinations(P) ++ base_destinations(P) ++
                floor_destinations(P)).

partition_destinations(P) ->
    ets:foldl(fun({{P1, D}, _K}, Acc) when P1 =:= P -> [D | Acc];
                 (_, Acc) -> Acc
              end, [], ?COUNT).

base_destinations(P) ->
    [D || {{P1, D}, _} <- ets:tab2list(?BASE), P1 =:= P].

floor_destinations(P) ->
    [D || {{P1, D}, _} <- ets:tab2list(?FLOORS), P1 =:= P].

base_counts(P) ->
    maps:from_list([{D, K} || {{P1, D}, {K, _Phys}} <- ets:tab2list(?BASE),
                              P1 =:= P]).

partition_floors(P) ->
    maps:from_list([{D, F} || {{P1, D}, F} <- ets:tab2list(?FLOORS),
                              P1 =:= P]).

commit_base(P, Physical, Bases) ->
    lists:foreach(fun({D, K}) ->
                          ets:insert(?BASE, {{P, D}, {K, Physical}})
                  end, Bases),
    ets:insert(?BASE_PHYS, {P, Physical}),
    drop_below(P, Physical),
    ok.

%% DeleteRecords: clamp to [logical_start, high]. A request below the current
%% start is a no-op that returns the start (Kafka's low watermark is already
%% there); a request past the log end is clamped to the log end.
do_set_floor(P, D, Requested, St) ->
    Total = destination_count(P, D),
    Start = logical_start_value(P, D),
    New = erlang:min(erlang:max(Requested, Start), Total),
    case New > floor(P, D) of
        false ->
            {ok, Start};
        true ->
            Part = #{base_phys => base_phys(P),
                     bases => base_counts(P),
                     floors => maps:merge(partition_floors(P), #{D => New})},
            case persist_snapshot(St#st.state_path, P, Part) of
                ok ->
                    ets:insert(?FLOORS, {{P, D}, New}),
                    {ok, erlang:max(New, element(1, base(P, D)))};
                {error, _} = Error ->
                    Error
            end
    end.

drop_below(P, Physical) ->
    ets:select_delete(
      ?ANCHORS, [{{{P, '_', '_'}, '$1'}, [{'<', '$1', Physical}], [true]}]),
    ets:select_delete(
      ?CHECKPOINTS, [{{{P, '_', '$1'}, '_'}, [{'<', '$1', Physical}], [true]}]),
    ok.

%%%_* Tables / stats / defaults -------------------------------------------

create_tables() ->
    [ets:new(T, [named_table, set, protected]) ||
        T <- [?CURSOR, ?COUNT, ?BASE, ?BASE_PHYS, ?FLOORS, ?STATS]],
    [ets:new(T, [named_table, ordered_set, protected]) ||
        T <- [?ANCHORS, ?CHECKPOINTS]],
    reset_stats(),
    ok.

%%%_* Durable base / floor (K-10) -----------------------------------------

%% One small term file for the whole node. `advance_base/2' and `set_floor/3'
%% rewrite it atomically *before* touching ETS, because the file is the only
%% record of what was already deleted: losing it renumbers every survivor.
%% `wal_gc' never scans this directory (`<data_dir>/kafka_index'), the same
%% separation `kafka_offset_store' relies on.
default_state_path() ->
    DataDir = application:get_env(broker_storage, data_dir, "data"),
    filename:join([DataDir, "kafka_index", "state"]).

load_state(undefined) ->
    ok;
load_state(Path) ->
    case file:read_file(Path) of
        {error, enoent} ->
            ok;
        {ok, Bin} ->
            try
                case binary_to_term(Bin, [safe]) of
                    #{version := ?STATE_VERSION, partitions := Parts}
                      when is_map(Parts) ->
                        load_partitions(Parts);
                    Other ->
                        {error, {unexpected_state, Other}}
                end
            catch
                Class:Reason ->
                    {error, {Class, Reason}}
            end;
        {error, Reason} ->
            {error, Reason}
    end.

load_partitions(Parts) ->
    maps:foreach(fun(P, Part) -> load_partition(P, Part) end, Parts),
    ok.

load_partition(P, #{base_phys := Phys, bases := Bases, floors := Floors}) ->
    true = ets:insert(?BASE_PHYS, {P, Phys}),
    %% Restart resumes at the pinned physical base, not at 0: the records below
    %% it are either deleted or logically gone, and `COUNT' starts at the base
    %% count so the next record keeps its original logical offset.
    true = ets:insert(?CURSOR, {P, Phys}),
    maps:foreach(fun(D, K) ->
                         true = ets:insert(?BASE, {{P, D}, {K, Phys}}),
                         true = ets:insert(?COUNT, {{P, D}, K})
                 end, Bases),
    maps:foreach(fun(D, F) ->
                         true = ets:insert(?FLOORS, {{P, D}, F})
                 end, Floors),
    ok;
load_partition(_P, Other) ->
    error({bad_partition_state, Other}).

persist_snapshot(undefined, _P, _Part) ->
    %% The unit suite injects a log with no durable path; keep it in memory.
    ok;
persist_snapshot(Path, P, Part) ->
    Snapshot = #{version => ?STATE_VERSION,
                 partitions => maps:merge(all_partition_snapshots(),
                                           #{P => Part})},
    atomic_write(Path, term_to_binary(Snapshot, [compressed])).

all_partition_snapshots() ->
    Ps = lists:usort([P || {P, _} <- ets:tab2list(?BASE_PHYS)] ++
                          [P || {{P, _}, _} <- ets:tab2list(?BASE)] ++
                          [P || {{P, _}, _} <- ets:tab2list(?FLOORS)]),
    maps:from_list([{P, partition_snapshot(P)} || P <- Ps]).

partition_snapshot(P) ->
    #{base_phys => base_phys(P),
      bases => base_counts(P),
      floors => partition_floors(P)}.

atomic_write(Path, Bin) ->
    Tmp = Path ++ ".tmp",
    case filelib:ensure_dir(Path) of
        ok ->
            case file:open(Tmp, [write, raw, binary]) of
                {ok, Fd} ->
                    Result = write_and_sync(Fd, Bin),
                    _ = file:close(Fd),
                    finish_write(Result, Tmp, Path);
                {error, _} = Error ->
                    Error
            end;
        {error, _} = Error ->
            Error
    end.

write_and_sync(Fd, Bin) ->
    case file:write(Fd, Bin) of
        ok -> file:sync(Fd);
        {error, _} = Error -> Error
    end.

finish_write(ok, Tmp, Path) ->
    case file:rename(Tmp, Path) of
        ok ->
            sync_dir(filename:dirname(Path)),
            ok;
        {error, _} = Error ->
            _ = file:delete(Tmp),
            Error
    end;
finish_write({error, _} = Error, Tmp, _Path) ->
    _ = file:delete(Tmp),
    Error.

%% A directory fsync is best effort: not every platform/filesystem allows it,
%% but on the ones that do it is what makes the rename itself durable.
sync_dir(Dir) ->
    case file:open(Dir, [read, raw]) of
        {ok, Fd} ->
            _ = file:sync(Fd),
            _ = file:close(Fd),
            ok;
        {error, _} ->
            ok
    end.

reset_stats() ->
    ets:insert(?STATS, [{scanned, 0}, {lookups, 0}, {fetched, 0}]),
    ok.

bump(Key) ->
    ets:update_counter(?STATS, Key, 1, {Key, 0}),
    ok.

read_stats() ->
    maps:from_list(ets:tab2list(?STATS)).

default_reader(P, From, Limit) ->
    try broker_queue:read_from(P, From, Limit)
    catch
        Class:Reason -> {error, {read_crashed, {Class, Reason}}}
    end.

default_high(P) ->
    try broker_queue:watermarks(P)
    catch
        Class:Reason -> {error, {watermarks_crashed, {Class, Reason}}}
    end.

%% K-08 benchmark: full scan vs warmed index, over a large shared broker
%% partition with 3 destinations and 2 tenants interleaved.
%%
%% Not part of the test suite. Run from the repo root:
%%   erl -noshell -pa _build/test/lib/*/ebin \
%%       -eval '{ok,_,B}=compile:file("test/protocol-compatibility/kafka/bench/k08_topic_index_bench.erl",[binary,return_errors]), code:load_binary(k08_topic_index_bench,"test/protocol-compatibility/kafka/bench/k08_topic_index_bench.erl",B), k08_topic_index_bench:main(100000), init:stop(0).'

-module(k08_topic_index_bench).
-export([main/1]).

-include_lib("broker_core/include/broker_message.hrl").

-define(PART, 0).
-define(A, <<"kafka/a">>).
-define(T1, <<"t1">>).
-define(FETCH_LIMIT, (1 bsl 20)).            %% 1 MiB, like max.partition.fetch.bytes
-define(PAYLOAD_BYTES, 100).

main(N) ->
    prep(),
    T0 = erlang:monotonic_time(microsecond),
    fill(N),
    T1 = erlang:monotonic_time(microsecond),
    io:format("appended ~p records in ~.3f s (~.1f us/rec)~n",
              [N, (T1 - T0) / 1.0e6, (T1 - T0) / N]),
    report_watermarks(N),

    %% --- Old path: full physical scan to count destination A ---------------
    {ScanUs, _} = time(fun() -> scan_count(?A) end),
    io:format("~nfull scan count over ~p records: ~p us~n", [N, ScanUs]),

    %% --- New path: bounded cold start, then warm --------------------------
    %% The first call must answer quickly with `{warming, P}' instead of
    %% blocking for the whole drain (the pre-fix behavior timed out at 30 s on
    %% 1M records).
    {FirstUs, FirstResult} =
        time(fun() -> kafka_topic_index:fetch(?PART, ?A, ?T1, 0, ?FETCH_LIMIT) end),
    io:format("~ncold first call: ~p us -> ~p~n",
              [FirstUs, element(1, FirstResult)]),
    {ColdUs, WarmCalls, TotalA} =
        time_until_warm(?A, 0),
    io:format("cold catch-up (calls + background): ~p us over ~p calls (total A = ~p)~n",
              [ColdUs, WarmCalls, TotalA]),

    %% Warm fetches, each bounded by a realistic `max.partition.fetch.bytes'
    %% (1 MiB of payload) rather than "collect the whole log".  `scanned' is
    %% the index's own physical-record counter, so the delta proves the index
    %% reads only the anchor + the window, not the partition.
    io:format("~nwarm index fetches (limit ~p bytes):~n", [?FETCH_LIMIT]),
    Offsets = [0, TotalA div 4, TotalA div 2, max(0, TotalA - 1000)],
    lists:foreach(fun(From) -> report_fetch(From) end, Offsets),

    %% --- Produce base offset: count_before vs full scan ------------------
    {ok, _Committed, High} = broker_queue:watermarks(?PART),
    {CbUs, _} = time(fun() -> kafka_topic_index:count_before(?PART, ?A, High) end),
    {CntUs, _} = time(fun() -> kafka_topic_index:count(?PART, ?A) end),
    {ScanUs2, _} = time(fun() -> scan_count(?A) end),
    io:format("count_before(High) index: ~p us   count (latest) index: ~p us   full scan: ~p us~n",
              [CbUs, CntUs, ScanUs2]),

    Mem = erlang:memory(),
    io:format("~nmemory total: ~p bytes~n", [proplists:get_value(total, Mem)]),
    io:format("index stats: ~p~n", [kafka_topic_index:stats()]),
    ok.

%% One warm Fetch: report wall time, rows returned, and the index's `scanned'
%% delta (physical records the index actually read for this call).
report_fetch(From) ->
    #{fetched := F0} = kafka_topic_index:stats(),
    {Us, Result} =
        time(fun() -> kafka_topic_index:fetch(?PART, ?A, undefined, From, ?FETCH_LIMIT) end),
    #{fetched := F1} = kafka_topic_index:stats(),
    case Result of
        {ok, _, Got} ->
            io:format("  from ~8w: ~8w us  ~6w rows  read ~w physical~n",
                      [From, Us, length(Got), F1 - F0]);
        Other ->
            io:format("  from ~8w: ~8w us  ~p~n", [From, Us, Other])
    end.

%% time/1 returns {Microseconds, Result}.
time(F) ->
    T0 = erlang:monotonic_time(microsecond),
    R = F(),
    {erlang:monotonic_time(microsecond) - T0, R}.

%% Drain (via `count') until the index catches up, counting calls. The first
%% call may return `{warming, P}'; the background chain also drains between
%% calls. `count' does not collect entries, so this measures drain cost only.
time_until_warm(Destination, Calls) ->
    T0 = erlang:monotonic_time(microsecond),
    loop_warm(Destination, Calls, T0).

loop_warm(Destination, Calls, T0) ->
    case kafka_topic_index:count(?PART, Destination) of
        {warming, _} ->
            loop_warm(Destination, Calls + 1, T0);
        {ok, Total} ->
            {erlang:monotonic_time(microsecond) - T0, Calls + 1, Total}
    end.

%% Full physical scan, counting destination A (what the pre-K-08 count did).
scan_count(Dest) ->
    {ok, _Committed, High} = broker_queue:watermarks(?PART),
    scan(?PART, 0, High, Dest, 0, 0).

scan(_P, From, High, _D, _K, Acc) when From >= High ->
    Acc;
scan(P, From, High, D, K, Acc) ->
    {ok, Page, Next} = broker_queue:read_from(P, From, 256),
    {K1, Acc1} = scan_page(Page, D, K, Acc),
    Next1 = case Next > From of true -> Next; false -> From + length(Page) end,
    scan(P, Next1, High, D, K1, Acc1).

scan_page([], _D, K, Acc) -> {K, Acc};
scan_page([{_, #broker_message{destination = D}} | Rest], D, K, Acc) ->
    scan_page(Rest, D, K + 1, Acc);
scan_page([_ | Rest], D, K, Acc) ->
    scan_page(Rest, D, K, Acc).

fill(N) ->
    lists:foreach(fun(I) -> append(dest(I), tenant(I), payload(I)) end,
                  lists:seq(1, N)).

%% Fixed 100-byte payload: a byte-bounded Fetch then returns a realistic number
%% of rows instead of "every record in the log".
payload(I) ->
    <<I:32, (binary:copy(<<"x">>, ?PAYLOAD_BYTES - 4))/binary>>.

append(Destination, Tenant, Payload) ->
    Msg = #broker_message{message_id = integer_to_binary(erlang:unique_integer([positive, monotonic])),
                          tenant_id = Tenant, destination = Destination,
                          partition_id = ?PART, payload = Payload,
                          payload_encoding = raw, headers = #{}, proto_meta = #{},
                          persistence = durable, reliability = os_buffer,
                          created_at = 1, expires_at = undefined, event = undefined},
    {ok, _} = broker_queue:append(?PART, Msg, os_buffer).

dest(N) when N rem 3 =:= 0 -> <<"kafka/c">>;
dest(N) when N rem 3 =:= 1 -> ?A;
dest(_) -> <<"kafka/b">>.

tenant(N) when N rem 5 =:= 0 -> <<"t2">>;
tenant(_) -> ?T1.

report_watermarks(N) ->
    {ok, C, H} = broker_queue:watermarks(?PART),
    io:format("watermarks: committed=~p high=~p (requested ~p)~n", [C, H, N]).

prep() ->
    DataDir = "/tmp/opencode/k08_bench_data",
    _ = os:cmd("rm -rf " ++ DataDir),
    _ = application:load(broker_storage),
    _ = application:load(broker_router),
    _ = application:load(broker_queue),
    ok = application:set_env(broker_storage, backend, broker_storage_wal),
    ok = application:set_env(broker_storage, data_dir, DataDir),
    ok = application:set_env(broker_storage, wal, #{require_durable_fs => false}),
    ok = application:set_env(broker_queue, partitions, 1),
    ok = application:set_env(broker_router, partitions, 1),
    {ok, _} = application:ensure_all_started(broker_storage),
    ok = broker_queue:create_partition(?PART),
    {ok, _} = application:ensure_all_started(broker_queue),
    {ok, Pid} = kafka_topic_index:start_link(),
    unlink(Pid),
    ok.
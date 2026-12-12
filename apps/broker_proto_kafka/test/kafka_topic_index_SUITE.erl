%% @doc Unit tests for `kafka_topic_index', the K-08 logical-offset index.
%%
%% The index is exercised against a real `broker_queue' partition: the whole
%% point of K-08 is that a broker partition is shared by every topic, so a
%% fake log would not catch the interleaving bugs that matter. Each case appends
%% `#broker_message{}' records directly (as another protocol would) and then
%% checks the index against a straightforward full-scan reference.
-module(kafka_topic_index_SUITE).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("broker_core/include/broker_message.hrl").

-export([all/0, init_per_suite/1, end_per_suite/1,
         init_per_testcase/2, end_per_testcase/2]).
-export([interleaved_topics_keep_destination_offsets_stable/1,
         count_before_matches_physical_boundary/1,
         fetch_reads_only_new_records_after_warmup/1,
         anchor_lookup_returns_the_same_entries_as_full_scan/1,
         fetch_reads_only_the_window_not_the_partition/1,
         tenant_filter_advances_offset_without_delivering/1,
         advance_base_keeps_offsets_after_a_simulated_truncation/1,
         advance_base_survives_a_restart_without_renumbering/1,
         a_failed_base_persist_leaves_the_live_index_untouched/1,
         delete_records_floor_survives_a_restart_and_bounds_fetch/1,
         advance_base_refuses_to_move_backwards/1,
         cold_drain_reports_warming_then_catches_up/1]).

-define(PARTITION, 0).
-define(A, <<"kafka/a">>).
-define(B, <<"kafka/b">>).
-define(T1, <<"t1">>).
-define(T2, <<"t2">>).

all() ->
    [interleaved_topics_keep_destination_offsets_stable,
     count_before_matches_physical_boundary,
     fetch_reads_only_new_records_after_warmup,
     anchor_lookup_returns_the_same_entries_as_full_scan,
     fetch_reads_only_the_window_not_the_partition,
     tenant_filter_advances_offset_without_delivering,
     advance_base_keeps_offsets_after_a_simulated_truncation,
     advance_base_survives_a_restart_without_renumbering,
     a_failed_base_persist_leaves_the_live_index_untouched,
     delete_records_floor_survives_a_restart_and_bounds_fetch,
     advance_base_refuses_to_move_backwards,
     cold_drain_reports_warming_then_catches_up].

end_per_suite(_Config) ->
    stop_all(),
    ok.

%% Load every app before any `set_env`: loading an app after a `set_env` makes
%% it take the `.app' file's env, so `partitions' would silently go back to 4.
init_per_suite(Config) ->
    _ = application:load(broker_storage),
    _ = application:load(broker_router),
    _ = application:load(broker_queue),
    Config.

init_per_testcase(Case, Config) ->
    stop_all(),
    DataDir = filename:join([?config(priv_dir, Config), atom_to_list(Case), "data"]),
    ok = application:set_env(broker_storage, backend, broker_storage_wal),
    ok = application:set_env(broker_storage, data_dir, DataDir),
    ok = application:set_env(broker_storage, wal, #{require_durable_fs => false}),
    ok = application:set_env(broker_queue, partitions, 1),
    ok = application:set_env(broker_router, partitions, 1),
    {ok, _} = application:ensure_all_started(broker_storage),
    %% H8: partitions are created out of band, before the queue boots (it only
    %% recovers, and a missing partition is a loud startup failure).
    ok = broker_queue:create_partition(?PARTITION),
    {ok, _} = application:ensure_all_started(broker_queue),
    {ok, Pid} = kafka_topic_index:start_link(),
    unlink(Pid),
    [{data_dir, DataDir} | Config].

end_per_testcase(_Case, _Config) ->
    stop_all(),
    ok.

%%%_* Cases --------------------------------------------------------------

%% Two topics interleaved in one partition: each destination's logical offsets
%% must be its own 0,1,2,... sequence, and Fetch must pick the right records.
interleaved_topics_keep_destination_offsets_stable(_Config) ->
    Writes = [{?A, ?T1, <<"a0">>}, {?B, ?T1, <<"b0">>},
              {?A, ?T1, <<"a1">>}, {?B, ?T1, <<"b1">>},
              {?A, ?T1, <<"a2">>}],
    [append(D, T, P) || {D, T, P} <- Writes],
    {ok, 3} = kafka_topic_index:count(?PARTITION, ?A),
    {ok, 2} = kafka_topic_index:count(?PARTITION, ?B),
    {ok, 3, AEntries} = kafka_topic_index:fetch(?PARTITION, ?A, ?T1, 0, 1 bsl 20),
    ?assertEqual([{0, <<"a0">>}, {1, <<"a1">>}, {2, <<"a2">>}],
                 [{K, payload(M)} || {K, M} <- AEntries]),
    {ok, 2, BEntries} = kafka_topic_index:fetch(?PARTITION, ?B, ?T1, 0, 1 bsl 20),
    ?assertEqual([{0, <<"b0">>}, {1, <<"b1">>}],
                 [{K, payload(M)} || {K, M} <- BEntries]).

%% Produce's base offset: the count of destination records strictly before a
%% physical boundary. The index must agree with counting from zero, even when
%% the index has already drained past the boundary.
count_before_matches_physical_boundary(_Config) ->
    Offsets = [append(?A, ?T1, integer_to_binary(I)) || I <- lists:seq(1, 8)],
    %% Drain past every boundary first: the index is now ahead of each check.
    {ok, _} = kafka_topic_index:count(?PARTITION, ?A),
    lists:foreach(
      fun({Boundary, Expected}) ->
              {ok, Expected} =
                  kafka_topic_index:count_before(?PARTITION, ?A, Boundary)
      end,
      lists:zip(Offsets, lists:seq(0, 7))),
    {ok, 8} = kafka_topic_index:count_before(?PARTITION, ?A, 1 bsl 30).

%% Warm the index once, then append a little: the second query must only read
%% the new records (the `scanned' counter proves it), not re-scan the prefix.
fetch_reads_only_new_records_after_warmup(_Config) ->
    [append(?A, ?T1, integer_to_binary(I)) || I <- lists:seq(1, 500)],
    {ok, 500, _} = kafka_topic_index:fetch(?PARTITION, ?A, ?T1, 0, 1 bsl 20),
    #{scanned := Warm} = kafka_topic_index:stats(),
    ?assertEqual(500, Warm),
    [append(?A, ?T1, <<"tail">>) || _ <- lists:seq(1, 7)],
    {ok, 507, _} = kafka_topic_index:fetch(?PARTITION, ?A, ?T1, 500, 1 bsl 20),
    #{scanned := AfterTail} = kafka_topic_index:stats(),
    ?assertEqual(7, AfterTail - Warm).

%% Random offsets (fixed seed) must return exactly what a full scan returns.
anchor_lookup_returns_the_same_entries_as_full_scan(_Config) ->
    _ = rand:seed(exsss, {17, 29, 43}),
    [append(dest(N), tenant(N), integer_to_binary(N)) || N <- lists:seq(1, 400)],
    lists:foreach(
      fun(_) ->
              Destination = dest(rand:uniform(400)),
              Tenant = tenant(rand:uniform(400)),
              From = rand:uniform(120) - 1,
              Limit = rand:uniform(512),
              {ok, Total, Got} =
                  kafka_topic_index:fetch(?PARTITION, Destination, Tenant, From,
                                          Limit),
              {ok, RefTotal, Ref} =
                  reference_fetch(Destination, Tenant, From, Limit),
              ?assertEqual(RefTotal, Total),
              ?assertEqual([{K, payload(M)} || {K, M} <- Ref],
                           [{K, payload(M)} || {K, M} <- Got])
      end, lists:seq(1, 60)).

%% A bounded Fetch must start at the nearest anchor and read only the records
%% around the requested window -- not re-scan the whole partition. `fetched' is
%% the index's physical-record counter, so it proves the jump directly: reading
%% one logical record in the middle of a 4000-record partition must touch only a
%% page or two, not 4000 records.
fetch_reads_only_the_window_not_the_partition(_Config) ->
    [append(dest(N), tenant(N), integer_to_binary(N)) || N <- lists:seq(1, 4000)],
    {ok, _} = kafka_topic_index:count(?PARTITION, ?A),
    #{fetched := Before} = kafka_topic_index:stats(),
    %% Logical 500 of A sits around physical 2500; one tiny record only.
    {ok, 2000, [{500, _}]} =
        kafka_topic_index:fetch(?PARTITION, ?A, undefined, 500, 1),
    #{fetched := After} = kafka_topic_index:stats(),
    Read = After - Before,
    ?assert(Read > 0),
    %% A page or two around the anchor, never the 4000-record partition.
    ?assert(Read < 2000).

%% A foreign tenant's destination match consumes a logical offset but is not
%% delivered: the consumer sees a hole and the offsets stay shared.
tenant_filter_advances_offset_without_delivering(_Config) ->
    append(?A, ?T1, <<"one">>),
    append(?A, ?T2, <<"hidden">>),
    append(?A, ?T1, <<"two">>),
    {ok, 3, Entries} = kafka_topic_index:fetch(?PARTITION, ?A, ?T1, 0, 1 bsl 20),
    ?assertEqual([{0, <<"one">>}, {2, <<"two">>}],
                 [{K, payload(M)} || {K, M} <- Entries]),
    {ok, 3, All} = kafka_topic_index:fetch(?PARTITION, ?A, undefined, 0, 1 bsl 20),
    ?assertEqual([0, 1, 2], [K || {K, _} <- All]).

%% K-10 contract: after the retention base moves forward, the surviving
%% records keep their offsets and new records continue from the same space.
advance_base_keeps_offsets_after_a_simulated_truncation(_Config) ->
    Offsets = [append(?A, ?T1, integer_to_binary(I)) || I <- lists:seq(1, 6)],
    Boundary = lists:nth(4, Offsets),          % keep records 4..6
    ok = kafka_topic_index:advance_base(?PARTITION, Boundary),
    {ok, 6} = kafka_topic_index:count(?PARTITION, ?A),
    %% Offsets below the new base are gone; the first surviving record is 3.
    {ok, 3} = kafka_topic_index:count_before(?PARTITION, ?A, Boundary),
    {ok, 6, Tail} = kafka_topic_index:fetch(?PARTITION, ?A, ?T1, 3, 1 bsl 20),
    ?assertEqual([{3, <<"4">>}, {4, <<"5">>}, {5, <<"6">>}],
                 [{K, payload(M)} || {K, M} <- Tail]),
    append(?A, ?T1, <<"7">>),
    {ok, 7, _} = kafka_topic_index:fetch(?PARTITION, ?A, ?T1, 6, 1 bsl 20).

%% K-10's load-bearing invariant: the base is on disk before the records are
%% gone. The physical log is deliberately left intact here (no truncate), so the
%% only way the restarted index can still start at 3 is by loading the file.
advance_base_survives_a_restart_without_renumbering(Config) ->
    Offsets = [append(?A, ?T1, integer_to_binary(I)) || I <- lists:seq(1, 6)],
    Boundary = lists:nth(4, Offsets),
    ok = kafka_topic_index:advance_base(?PARTITION, Boundary),
    Path = state_path(Config),
    ?assert(filelib:is_regular(Path)),
    restart_index(#{state_path => Path}),
    %% Nothing was physically deleted, yet the logical start is the pinned
    %% base: the restart must not count records 1..3 again.
    {ok, 1} = broker_queue:log_start(?PARTITION),
    {ok, 3} = kafka_topic_index:logical_start(?PARTITION, ?A),
    {ok, 6} = kafka_topic_index:count(?PARTITION, ?A),
    {ok, 6, Tail} = kafka_topic_index:fetch(?PARTITION, ?A, ?T1, 3, 1 bsl 20),
    ?assertEqual([{3, <<"4">>}, {4, <<"5">>}, {5, <<"6">>}],
                 [{K, payload(M)} || {K, M} <- Tail]),
    append(?A, ?T1, <<"7">>),
    {ok, 7, _} = kafka_topic_index:fetch(?PARTITION, ?A, ?T1, 6, 1 bsl 20).

%% Persist-before-commit: a state file that cannot be written must leave the
%% live index exactly as it was. Otherwise a later crash would forget the base
%% while the log had already moved on.
a_failed_base_persist_leaves_the_live_index_untouched(Config) ->
    Offsets = [append(?A, ?T1, integer_to_binary(I)) || I <- lists:seq(1, 6)],
    Boundary = lists:nth(4, Offsets),
    Path = filename:join([?config(priv_dir, Config), "blocked", "state"]),
    ok = filelib:ensure_dir(Path),
    restart_index(#{state_path => Path}),
    %% A directory where the state file should be makes the final rename fail
    %% (`eisdir'); the temp file itself is writable, so the failure is the
    %% atomic commit step, not an earlier permission check.
    ok = file:make_dir(Path),
    {error, _} = kafka_topic_index:advance_base(?PARTITION, Boundary),
    {ok, 0} = kafka_topic_index:logical_start(?PARTITION, ?A),
    {ok, 6, Entries} = kafka_topic_index:fetch(?PARTITION, ?A, ?T1, 0,
                                               1 bsl 20),
    ?assertEqual(6, length(Entries)).

%% DeleteRecords(21) is a logical floor. It survives a restart, clamps to the
%% live range, and makes a Fetch below it an out-of-range answer rather than an
%% empty batch (which a consumer would spin on).
delete_records_floor_survives_a_restart_and_bounds_fetch(Config) ->
    [append(?A, ?T1, integer_to_binary(I)) || I <- lists:seq(1, 5)],
    {ok, 5} = kafka_topic_index:count(?PARTITION, ?A),
    {ok, 3} = kafka_topic_index:set_floor(?PARTITION, ?A, 3),
    {ok, 3} = kafka_topic_index:logical_start(?PARTITION, ?A),
    ?assertEqual({error, offset_out_of_range},
                 kafka_topic_index:fetch(?PARTITION, ?A, ?T1, 2, 1 bsl 20)),
    {ok, 5, Tail} = kafka_topic_index:fetch(?PARTITION, ?A, ?T1, 3, 1 bsl 20),
    ?assertEqual([3, 4], [K || {K, _} <- Tail]),
    %% A lower request cannot un-delete; a higher one stops at the log end.
    {ok, 3} = kafka_topic_index:set_floor(?PARTITION, ?A, 1),
    {ok, 5} = kafka_topic_index:set_floor(?PARTITION, ?A, 99),
    {ok, 5} = kafka_topic_index:logical_start(?PARTITION, ?A),
    Path = state_path(Config),
    ?assert(filelib:is_regular(Path)),
    restart_index(#{state_path => Path}),
    {ok, 5} = kafka_topic_index:logical_start(?PARTITION, ?A),
    ?assertEqual({error, offset_out_of_range},
                 kafka_topic_index:fetch(?PARTITION, ?A, ?T1, 4, 1 bsl 20)).

%% The physical base is monotonic: moving it back would make deleted offsets
%% visible again on a backend that still has the records.
advance_base_refuses_to_move_backwards(_Config) ->
    Offsets = [append(?A, ?T1, integer_to_binary(I)) || I <- lists:seq(1, 6)],
    Boundary = lists:nth(4, Offsets),
    Earlier = lists:nth(2, Offsets),
    ok = kafka_topic_index:advance_base(?PARTITION, Boundary),
    {error, {base_regression, ?PARTITION, {Boundary, Earlier}}} =
        kafka_topic_index:advance_base(?PARTITION, Earlier),
    {ok, 3} = kafka_topic_index:logical_start(?PARTITION, ?A).

%% A cold index on a large log must not block one call for the whole drain.
%% With a small `drain_chunk' the first query answers `{warming, P}' instead of
%% the full result; the index then catches up (queries + background chain) and
%% the eventual answer is the complete, ordered destination sequence. This is
%% the 1M-record cold-start protection: the old unbounded drain exceeded the
%% 30 s `gen_server' call timeout and blocked every connection on the shared
%% process.
cold_drain_reports_warming_then_catches_up(_Config) ->
    N = 600,
    [append(?A, ?T1, integer_to_binary(I)) || I <- lists:seq(1, N)],
    restart_index(#{drain_chunk => 256}),
    ?assertMatch({warming, ?PARTITION},
                 kafka_topic_index:fetch(?PARTITION, ?A, ?T1, 0, 1 bsl 20)),
    {ok, N, Entries} = await_fetch(N, 50),
    ?assertEqual([{I - 1, integer_to_binary(I)} || I <- lists:seq(1, N)],
                 [{K, payload(M)} || {K, M} <- Entries]).

await_fetch(N, 0) ->
    ct:fail({never_caught_up, N});
await_fetch(N, Tries) ->
    case kafka_topic_index:fetch(?PARTITION, ?A, ?T1, 0, 1 bsl 20) of
        {ok, N, Entries} -> {ok, N, Entries};
        {warming, _} -> await_fetch(N, Tries - 1)
    end.

%% Replace the process started by `init_per_testcase' with one configured for
%% the test. The old process owns the ETS tables, so it must die first.
restart_index(Options) ->
    case whereis(kafka_topic_index) of
        undefined ->
            ok;
        Pid ->
            MRef = monitor(process, Pid),
            exit(Pid, shutdown),
            receive {'DOWN', MRef, _, _, _} -> ok after 1000 -> ok end
    end,
    {ok, NewPid} = kafka_topic_index:start_link(Options),
    unlink(NewPid),
    ok.

%%%_* Reference ----------------------------------------------------------

%% Full scan from physical 0, the pre-K-08 implementation, as an oracle.
reference_fetch(Destination, Tenant, From, Limit) ->
    {ok, _Committed, High} = broker_queue:watermarks(?PARTITION),
    Entries = collect(?PARTITION, 0, High, Destination, 0, []),
    Total = length(Entries),
    case From < 0 orelse From > Total of
        true ->
            {ok, Total, []};
        false ->
            Candidates = [{K, Msg} || {K, Msg} <- Entries, K >= From,
                                      Tenant =:= undefined orelse
                                      Msg#broker_message.tenant_id =:= Tenant],
            {ok, Total, take(Candidates, Limit, [], 0)}
    end.

collect(_P, From, High, _D, _K, Acc) when From >= High ->
    lists:reverse(Acc);
collect(P, From, High, D, K, Acc) ->
    {ok, Page, Next} = broker_queue:read_from(P, From, 256),
    {K1, Acc1} = collect_page(Page, D, K, Acc),
    Next1 = case Next > From of true -> Next; false -> From + length(Page) end,
    collect(P, Next1, High, D, K1, Acc1).

collect_page([], _D, K, Acc) ->
    {K, Acc};
collect_page([{_Abs, #broker_message{destination = D} = Msg} | Rest], D, K, Acc) ->
    collect_page(Rest, D, K + 1, [{K, Msg} | Acc]);
collect_page([_ | Rest], D, K, Acc) ->
    collect_page(Rest, D, K, Acc).

take([], _Limit, Acc, _Bytes) ->
    lists:reverse(Acc);
take([{_, Msg} = Entry | Rest], Limit, Acc, Bytes) ->
    Size = byte_size(payload(Msg)) + 64,
    case Acc =/= [] andalso Bytes + Size > Limit of
        true -> lists:reverse(Acc);
        false -> take(Rest, Limit, [Entry | Acc], Bytes + Size)
    end.

%%%_* Helpers ------------------------------------------------------------

state_path(Config) ->
    filename:join([?config(data_dir, Config), "kafka_index", "state"]).

append(Destination, Tenant, Payload) ->
    Msg = #broker_message{message_id = message_id(), tenant_id = Tenant,
                          destination = Destination, partition_id = ?PARTITION,
                          payload = Payload, payload_encoding = raw,
                          headers = #{}, proto_meta = #{}, persistence = durable,
                          reliability = fsync, created_at = 1,
                          expires_at = undefined, event = undefined},
    {ok, Offset} = broker_queue:append(?PARTITION, Msg, fsync),
    Offset.

payload(Msg) ->
    Msg#broker_message.payload.

dest(N) when N rem 2 =:= 0 -> ?B;
dest(_) -> ?A.

tenant(N) when N rem 3 =:= 0 -> ?T2;
tenant(_) -> ?T1.

message_id() ->
    integer_to_binary(erlang:unique_integer([positive, monotonic])).

stop_all() ->
    case whereis(kafka_topic_index) of
        undefined -> ok;
        Pid -> exit(Pid, shutdown)
    end,
    _ = application:stop(broker_queue),
    _ = application:stop(broker_router),
    _ = application:stop(broker_storage),
    _ = persistent_term:erase({broker_queue, router}),
    _ = persistent_term:erase({broker_queue, forward_timeout_ms}),
    _ = persistent_term:erase({broker_queue, replicator}),
    _ = persistent_term:erase({broker_queue, append_guard}),
    _ = persistent_term:erase({broker_subscription, owner}),
    cleanup_writers(),
    ok = application:set_env(broker_storage, backend, broker_storage_wal).

cleanup_writers() ->
    case whereis(broker_storage_wal_sup) of
        undefined ->
            ok;
        _Sup ->
            lists:foreach(
              fun({{wal_writer, _} = Id, _Child, _Type, _Modules}) ->
                      _ = supervisor:terminate_child(broker_storage_wal_sup, Id),
                      ok = supervisor:delete_child(broker_storage_wal_sup, Id);
                 (_) ->
                      ok
              end,
              supervisor:which_children(broker_storage_wal_sup))
    end.

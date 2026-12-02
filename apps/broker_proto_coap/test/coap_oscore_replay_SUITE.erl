%% @doc OSCORE replay windows and the store that owns them.
%%
%% The cases fall into two groups. The first pins the pure algebra in
%% `coap_oscore_replay': monotonic sequence numbers, out-of-order arrivals inside
%% the window, a repeat, and an arrival too old to be in the bitmap. The second
%% pins the *durability* contract, because the crash window in spec 8.3 is a
%% security parameter -- "at most `flush_advances - 1' accepted messages can be
%% lost" is only true if a test can show the unflushed tail really is lost, and a
%% flushed mark really is kept.
-module(coap_oscore_replay_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

-import(coap_oscore_replay, [new/1, accept/2, high/1, bits/1, window_size/1,
                             advances/1, reset_advances/1, piv_value/1,
                             export/1, import/2]).

-define(WINDOW, 32).

%% Two devices with distinct Sender IDs. Only the window algebra and the store's
%% bookkeeping are exercised here, so the key schedule can be the C.1 one.
-define(USER_A, <<"dev-a">>).
-define(USER_B, <<"dev-b">>).
-define(CTX_A, #{master_secret => "0102030405060708090a0b0c0d0e0f10",
                 master_salt   => "9e7ca92223786340",
                 id_context    => "",
                 local_id      => "01",
                 peer_id       => "aa",
                 replay_window => ?WINDOW,
                 name          => ?USER_A}).
-define(CTX_B, #{master_secret => "0f0e0d0c0b0a09080706050403020100",
                 master_salt   => "9e7ca92223786340",
                 id_context    => "",
                 local_id      => "02",
                 peer_id       => "bb",
                 replay_window => ?WINDOW,
                 name          => ?USER_B}).
%% The context lives in the record's `oscore' sub-map (ADR-037 D2), next to the
%% `password'/`token' shapes the other protocols use.
-define(USERS, [{?USER_A, #{oscore => maps:without([name], ?CTX_A)}},
                {?USER_B, #{oscore => maps:without([name], ?CTX_B)}}]).

all() -> [sequential_pivs_are_accepted,
          a_sequential_predecessor_is_a_replay,
          a_jump_within_the_window_keeps_the_older_bits,
          out_of_order_inside_the_window_is_accepted,
          a_seen_piv_outside_the_window_is_a_replay,
          a_repeat_is_a_replay,
          the_jump_past_the_high_water_mark_accepts_only_the_new_one,
          the_window_is_sized_and_capped,
          a_five_byte_piv_parses_and_a_larger_one_does_not,
          export_import_round_trips,
          reset_advances_clears_the_since_flush_counter,
          import_rejects_a_window_that_no_longer_fits,
          an_unflushed_tail_is_accepted_again_after_restart,
          a_flush_resets_the_amortisation_counter,
          a_flushed_piv_is_not_accepted_again_after_restart,
          a_corrupt_window_file_makes_the_context_unavailable,
          a_corrupt_window_is_not_recreated_on_flush,
          contexts_are_isolated_by_kid,
          rotating_the_master_secret_starts_a_fresh_window,
          a_duplicate_peer_id_fails_the_boot,
          an_invalid_context_fails_the_boot].

init_per_suite(Config0) ->
    Config = [{oscore_suite, true} | Config0],
    %% Another suite in the same CT node may already have loaded (and later
    %% stopped) broker_security; re-loading is a no-op, not a failure.
    _ = application:load(broker_security),
    ok = application:set_env(broker_security, users, ?USERS),
    Config.

end_per_suite(_Config) ->
    ok.

init_per_testcase(Case, Config0) ->
    %% The store is started with start_link, and a boot-time config error must be
    %% assertable as {error, {oscore_config, _}} rather than killing the test.
    process_flag(trap_exit, true),
    DataDir = filename:join([?config(priv_dir, Config0), atom_to_list(Case)]),
    ok = filelib:ensure_dir(filename:join([DataDir, "x"])),
    Config = [{data_dir, DataDir} | Config0],
    start_store(Config, #{mode => durable, flush_advances => 64}),
    Config.

end_per_testcase(_Case, Config) ->
    stop_store(Config),
    ok.

%%%_* Pure window algebra ---------------------------------------------------

sequential_pivs_are_accepted(_Config) ->
    S0 = new(?WINDOW),
    {ok, S1} = accept(20, S0),
    {ok, S2} = accept(21, S1),
    ?assertEqual(21, high(S2)),
    %% Bit 0 is the new high (21) and bit 1 is 20: advancing one step keeps the
    %% predecessor inside the window so replaying 20 must still fail.
    ?assertEqual(1 bor (1 bsl 1), bits(S2)),
    ?assertEqual(2, advances(S2)).

%% The regression the libcoap harness found: a *sequential* pair must not forget
%% the first one. Clearing the bitmap on every advance leaves only the newest PIV
%% defended, which is indistinguishable from a window of size 1.
a_sequential_predecessor_is_a_replay(_Config) ->
    S0 = new(?WINDOW),
    {ok, S1} = accept(20, S0),
    {ok, S2} = accept(21, S1),
    ?assertEqual({replay, S2}, accept(20, S2)).

%% A forward jump smaller than the window must also shift, not clear: 10 stays
%% seen, 12 was skipped and is still acceptable.
a_jump_within_the_window_keeps_the_older_bits(_Config) ->
    S0 = new(?WINDOW),
    {ok, S1} = accept(10, S0),
    {ok, S2} = accept(15, S1),
    ?assertEqual(1 bor (1 bsl 5), bits(S2)),
    ?assertEqual({replay, S2}, accept(10, S2)),
    {ok, _S3} = accept(12, S2).

out_of_order_inside_the_window_is_accepted(_Config) ->
    S0 = new(?WINDOW),
    {ok, S1} = accept(100, S0),
    {ok, S2} = accept(95, S1),
    ?assertEqual(100, high(S2)),
    %% Bit 0 marks the high-water mark (100); distance 5 adds bit 5.
    ?assertEqual(1 bor (1 bsl 5), bits(S2)).

a_seen_piv_outside_the_window_is_a_replay(_Config) ->
    S0 = new(4),
    {ok, S1} = accept(10, S0),
    ?assertEqual({replay, S1}, accept(5, S1)),
    ?assertEqual({replay, S1}, accept(10, S1)).

a_repeat_is_a_replay(_Config) ->
    S0 = new(?WINDOW),
    {ok, S1} = accept(7, S0),
    ?assertEqual({replay, S1}, accept(7, S1)).

the_jump_past_the_high_water_mark_accepts_only_the_new_one(_Config) ->
    S0 = new(?WINDOW),
    {ok, S1} = accept(10, S0),
    {ok, S2} = accept(1000, S1),
    ?assertEqual(1000, high(S2)),
    %% The old history is out of the bitmap: a PIV the window would have
    %% rejected an hour ago is now simply too old.
    ?assertEqual({replay, S2}, accept(10, S2)).

the_window_is_sized_and_capped(_Config) ->
    ?assertEqual(1, window_size(new(1))),
    ?assertEqual(63, window_size(new(63))),
    ?assertError(function_clause, new(64)),
    ?assertError(function_clause, new(0)).

a_five_byte_piv_parses_and_a_larger_one_does_not(_Config) ->
    ?assertEqual({ok, 0}, piv_value(<<0>>)),
    ?assertEqual({ok, 20}, piv_value(<<16#14>>)),
    ?assertEqual({ok, 1099511627775}, piv_value(<<255, 255, 255, 255, 255>>)),
    ?assertEqual(error, piv_value(<<>>)),
    ?assertEqual(error, piv_value(<<1, 2, 3, 4, 5, 6>>)).

export_import_round_trips(_Config) ->
    S0 = new(?WINDOW),
    {ok, S1} = accept(20, S0),
    {ok, S2} = accept(15, S1),
    %% `advances' is a lifetime counter for the flush policy, not wire state, so
    %% the round trip compares what the file actually promises: high + bitmap.
    {ok, S3} = import(export(S2), ?WINDOW),
    ?assertEqual(high(S2), high(S3)),
    ?assertEqual(bits(S2), bits(S3)),
    ?assertEqual(0, advances(S3)).

reset_advances_clears_the_since_flush_counter(_Config) ->
    S0 = new(?WINDOW),
    {ok, S1} = accept(20, S0),
    {ok, S2} = accept(21, S1),
    ?assertEqual(2, advances(S2)),
    %% The counter is "accepts since the last durable write", so a successful
    %% write zeroes it and the next flush is due after another window's worth.
    ?assertEqual(0, advances(reset_advances(S2))),
    ?assertEqual(21, high(reset_advances(S2))),
    ?assertEqual(bits(S2), bits(reset_advances(S2))).

import_rejects_a_window_that_no_longer_fits(_Config) ->
    %% A file written for a 32-slot window, loaded into an 8-slot context, would
    %% claim to remember messages the new configuration cannot represent.
    S0 = new(32),
    {ok, S1} = accept(20, S0),
    {ok, S2} = accept(10, S1),
    ?assertMatch({error, {inconsistent, _, _, _}}, import(export(S2), 8)).

%%%_* Persistence and the store ---------------------------------------------

an_unflushed_tail_is_accepted_again_after_restart(Config) ->
    %% flush_advances => 64: one accept must NOT reach disk, so a restart forgets
    %% it. This is spec 8.3 turned into an executable assertion rather than prose.
    Dir = ?config(data_dir, Config),
    ok = accept_at(Dir, ?USER_A, <<"20">>),
    restart_store(Config, #{mode => durable, flush_advances => 64}),
    ?assertEqual(ok, accept_at(Dir, ?USER_A, <<"20">>)).

a_flushed_piv_is_not_accepted_again_after_restart(Config) ->
    Dir = ?config(data_dir, Config),
    ok = accept_at(Dir, ?USER_A, <<"20">>),
    ok = accept_at(Dir, ?USER_A, <<"21">>),
    ?assertEqual(flush_at(Dir), ok),
    restart_store(Config, #{mode => durable, flush_advances => 1}),
    %% 21 is inside the window but was seen, so it is a replay after the restart.
    ?assertEqual({error, replay}, accept_at(Dir, ?USER_A, <<"21">>)),
    %% 22 is new and is accepted.
    ?assertEqual(ok, accept_at(Dir, ?USER_A, <<"22">>)).

%% The flush policy is "one durable write per `flush_advances' accepts", not
%% "one per accept once the counter first trips". A cumulative counter would
%% keep every later accept above the limit and fsync on each one -- ~5x slower
%% at the default 64, measured in docs/benchmarks/2026-12-02-s11e-oscore-capacity.md.
a_flush_resets_the_amortisation_counter(Config) ->
    Dir = ?config(data_dir, Config),
    restart_store(Config, #{mode => durable, flush_advances => 2}),
    %% PIVs are big-endian integers, so <<"20">> is not 20 but 16#3230.
    Piv21 = binary:decode_unsigned(<<"21">>),
    Piv23 = binary:decode_unsigned(<<"23">>),
    %% 20,21: the second accept reaches the limit, so both reach disk.
    ok = accept_at(Dir, ?USER_A, <<"20">>),
    ok = accept_at(Dir, ?USER_A, <<"21">>),
    ?assertEqual(Piv21, disk_high(Dir, ?USER_A)),
    %% 22 is the first accept after the flush: advances=1 < 2, so it must stay
    %% in memory. With the old cumulative counter this would fsync and write 22.
    ok = accept_at(Dir, ?USER_A, <<"22">>),
    ?assertEqual(Piv21, disk_high(Dir, ?USER_A)),
    %% 23 reaches 2 again and flushes both 22 and 23.
    ok = accept_at(Dir, ?USER_A, <<"23">>),
    ?assertEqual(Piv23, disk_high(Dir, ?USER_A)),
    ok.

a_corrupt_window_file_makes_the_context_unavailable(Config) ->
    Dir = ?config(data_dir, Config),
    ok = accept_at(Dir, ?USER_A, <<"20">>),
    ?assertEqual(flush_at(Dir), ok),
    corrupt_windows(Dir),
    stop_store(Config),
    {ok, Pid} = coap_oscore_store:start_link(store_opts(Dir, #{mode => durable,
                                                               flush_advances => 1})),
    ?assertMatch(#{?USER_A := {unavailable, _}}, coap_oscore_store:status(Pid)),
    ?assertEqual({error, unavailable}, accept_at(Dir, ?USER_A, <<"20">>)).

a_corrupt_window_is_not_recreated_on_flush(Config) ->
    Dir = ?config(data_dir, Config),
    ok = accept_at(Dir, ?USER_A, <<"20">>),
    ?assertEqual(flush_at(Dir), ok),
    corrupt_windows(Dir),
    stop_store(Config),
    {ok, Pid} = coap_oscore_store:start_link(store_opts(Dir, #{mode => durable,
                                                               flush_advances => 1})),
    ?assertEqual(ok, coap_oscore_store:flush(Pid)),
    %% The file is still the garbage an operator wrote: fail-closed means "ask a
    %% human", not "start over", which would silently lose replay protection.
    ?assertEqual({ok, <<"not a term">>}, read_back(Dir, ?USER_A)).

contexts_are_isolated_by_kid(Config) ->
    Dir = ?config(data_dir, Config),
    ok = accept_at(Dir, ?USER_A, <<"20">>),
    ok = accept_at(Dir, ?USER_B, <<"20">>),
    ?assertEqual(flush_at(Dir), ok),
    restart_store(Config, #{mode => durable, flush_advances => 1}),
    ?assertEqual({error, replay}, accept_at(Dir, ?USER_A, <<"20">>)),
    ?assertEqual({error, replay}, accept_at(Dir, ?USER_B, <<"20">>)),
    ?assertEqual(ok, accept_at(Dir, ?USER_A, <<"21">>)).

rotating_the_master_secret_starts_a_fresh_window(Config) ->
    %% Same username, new master secret: the fingerprint in the file name changes,
    %% so the new context does not inherit the old high-water mark and reject the
    %% client's restarted sequence numbers as replays.
    Dir = ?config(data_dir, Config),
    ok = accept_at(Dir, ?USER_A, <<"20">>),
    ?assertEqual(flush_at(Dir), ok),
    Rotated = [{?USER_A, #{oscore => maps:put(
                                      master_secret,
                                      "ff112233445566778899aabbccddeeff",
                                      maps:without([name], ?CTX_A))}},
               {?USER_B, #{oscore => maps:without([name], ?CTX_B)}}],
    stop_store(Config),
    {ok, Pid} = coap_oscore_store:start_link(store_opts(Dir, #{mode => durable,
                                                               flush_advances => 64,
                                                               users => Rotated})),
    ?assertEqual(ok, coap_oscore_store:accept(Pid, hex("aa"), hex(""), <<"20">>)).

a_duplicate_peer_id_fails_the_boot(Config0) ->
    Dir = ?config(data_dir, Config0),
    stop_store(Config0),
    Dupes = [{?USER_A, #{oscore => maps:without([name], ?CTX_A)}},
             {<<"dev-c">>, #{oscore =>
                               #{master_secret => "0102030405060708090a0b0c0d0e0f10",
                                 master_salt => "9e7ca92223786340",
                                 id_context => "", local_id => "01",
                                 peer_id => "aa", replay_window => ?WINDOW}}}],
    ?assertMatch({error, {oscore_config, {duplicate_peer_id, _}}},
                 coap_oscore_store:start_link(store_opts(Dir, #{users => Dupes}))),
    Config0.

an_invalid_context_fails_the_boot(Config0) ->
    Dir = ?config(data_dir, Config0),
    stop_store(Config0),
    Bad = [{?USER_A, #{oscore => maps:put(master_secret, "0011",
                                         maps:without([name], ?CTX_A))}}],
    ?assertMatch({error, {oscore_config, {bad_length, master_secret, _}}},
                 coap_oscore_store:start_link(store_opts(Dir, #{users => Bad}))),
    Config0.

%%%_* Helpers ---------------------------------------------------------------

hex(String) when is_list(String) ->
    binary:decode_hex(list_to_binary(String)).

start_store(Config, Over) ->
    stop_store(Config),
    {ok, _} = coap_oscore_store:start_link(
                store_opts(?config(data_dir, Config), Over)),
    ok.

stop_store(_Config) ->
    case whereis(coap_oscore_store) of
        undefined ->
            ok;
        Pid ->
            unlink(Pid),
            Ref = monitor(process, Pid),
            exit(Pid, shutdown),
            receive {'DOWN', Ref, process, Pid, _} -> ok after 5000 -> ok end
    end.

store_opts(Dir, Over) ->
    maps:merge(#{dir => Dir, mode => memory, flush_ms => 60000,
                 flush_advances => 64, users => ?USERS}, Over).

accept_at(_Dir, User, Piv) ->
    case whereis(coap_oscore_store) of
        undefined ->
            {error, no_store};
        Pid ->
            {ok, Ctx} = coap_oscore_context:from_map(user_ctx(User)),
            coap_oscore_store:accept(Pid, coap_oscore_context:peer_id(Ctx),
                                     coap_oscore_context:id_context(Ctx), Piv)
    end.

user_ctx(User) ->
    case User of
        ?USER_A -> ?CTX_A;
        ?USER_B -> ?CTX_B
    end.

flush_at(_Dir) ->
    case whereis(coap_oscore_store) of
        undefined -> {error, no_store};
        Pid -> coap_oscore_store:flush(Pid)
    end.

restart_store(Config, Over) ->
    stop_store(Config),
    {ok, _} = coap_oscore_store:start_link(
                store_opts(?config(data_dir, Config), Over)),
    ok.

corrupt_windows(Dir) ->
    Files = filelib:wildcard(filename:join(Dir, "*.window")),
    ?assert(Files =/= []),
    lists:foreach(fun(F) -> ok = file:write_file(F, <<"not a term">>) end, Files).

read_back(Dir, User) ->
    [Path] = filelib:wildcard(filename:join(Dir, b64url(User) ++ ".*.window")),
    file:read_file(Path).

%% The `high' the durable file currently promises. A missing file means "nothing
%% durably accepted yet", which the amortisation test never asks for.
disk_high(Dir, User) ->
    {ok, Bin} = read_back(Dir, User),
    {oscore_window, 1, High, _Bits} = binary_to_term(Bin),
    High.

b64url(Bin) ->
    binary_to_list(base64:encode(Bin, #{character_mode => urlsafe64,
                                        padding => false})).

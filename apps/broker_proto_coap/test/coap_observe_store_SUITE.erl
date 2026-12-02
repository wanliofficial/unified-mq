-module(coap_observe_store_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").

all() -> [write_then_all, reload_recovers_records, corrupt_file_makes_store_empty,
          checkpoint_updates_seq, put_survives_process_kill, delete_removes_and_persists].

init_per_suite(Config) -> Config.
end_per_suite(_Config) -> ok.
init_per_testcase(TC, Config) ->
    %% A leaked store from a failed earlier case must not block the next: kill
    %% it AND wait for the DOWN so the {local, coap_observe_store} name is free.
    case whereis(coap_observe_store) of
        undefined -> ok;
        P ->
            try unlink(P) catch _:_ -> ok end,
            Ref = monitor(process, P),
            exit(P, kill),
            receive {'DOWN', Ref, process, P, _} -> ok
            after 5000 -> ct:fail(leaked_store_did_not_die) end
    end,
    [{dir, filename:join([?config(priv_dir, Config), atom_to_list(TC), "data"])} | Config].
end_per_testcase(_TC, _Config) -> ok.

write_then_all(Config) ->
    Dir = ?config(dir, Config),
    {ok, Pid} = start(Dir, durable),
    Key = {endpoint, {{127,0,0,1},5000,<<"t">>}},
    Rec = coap_observe_registry:register(Key, #{dest => <<"a/b">>, tenant => <<"t1">>, max_age => 30}, 0, 1111),
    ok = coap_observe_store:put(Pid, Key, Rec),
    ?assertMatch({ok, _}, coap_observe_store:lookup(Pid, Key)),
    ?assertEqual([Key], maps:keys(coap_observe_store:all(Pid))),
    stop(Pid).

reload_recovers_records(Config) ->
    Dir = ?config(dir, Config),
    Key = {endpoint, {{127,0,0,1},5000,<<"t">>}},
    Rec = coap_observe_registry:register(Key, #{dest => <<"a/b">>, tenant => <<"t1">>, max_age => 30}, 0, 1111),
    {ok, Pid} = start(Dir, durable),
    ok = coap_observe_store:put(Pid, Key, Rec),
    ok = coap_observe_store:flush(Pid),
    stop(Pid),
    %% A fresh process reloads from disk: the observation is recovered.
    {ok, Pid2} = start(Dir, durable),
    ?assertMatch({ok, #{checkpointed_seq := 0}}, coap_observe_store:lookup(Pid2, Key)),
    stop(Pid2).

corrupt_file_makes_store_empty(Config) ->
    Dir = ?config(dir, Config),
    {ok, Pid} = start(Dir, durable),
    ok = coap_observe_store:flush(Pid),
    stop(Pid),
    FP = filename:join(Dir, "observes.ber"),
    ok = file:write_file(FP, <<255,255,0,1,"garbage">>),
    %% An unreadable file degrades to empty (clients re-register), never crashes boot.
    {ok, Pid2} = start(Dir, durable),
    ?assertEqual(#{}, coap_observe_store:all(Pid2)),
    stop(Pid2).

checkpoint_updates_seq(Config) ->
    Dir = ?config(dir, Config),
    Key = {endpoint, {{127,0,0,1},5000,<<"t">>}},
    Rec = coap_observe_registry:register(Key, #{dest => <<"a/b">>, tenant => <<"t1">>, max_age => 30}, 0, 1111),
    {ok, Pid} = start(Dir, durable),
    ok = coap_observe_store:put(Pid, Key, Rec),
    Rec2 = coap_observe_registry:checkpoint(Key, 9, Rec, 2222),
    ok = coap_observe_store:put(Pid, Key, Rec2),
    ok = coap_observe_store:flush(Pid),
    stop(Pid),
    {ok, Pid2} = start(Dir, durable),
    ?assertMatch({ok, #{checkpointed_seq := 9}}, coap_observe_store:lookup(Pid2, Key)),
    stop(Pid2).

put_survives_process_kill(Config) ->
    %% The crux: durability must NOT depend on terminate/2. Kill without it.
    Dir = ?config(dir, Config),
    Key = {endpoint, {{127,0,0,1},5000,<<"t">>}},
    Rec = coap_observe_registry:register(Key, #{dest => <<"a/b">>, tenant => <<"t1">>, max_age => 30}, 0, 1111),
    {ok, Pid} = start(Dir, durable),
    ok = coap_observe_store:put(Pid, Key, Rec),
    unlink(Pid),
    Ref = monitor(process, Pid),
    exit(Pid, kill),
    receive {'DOWN', Ref, process, Pid, _} -> ok after 5000 -> ct:fail(kill_timeout) end,
    {ok, Pid2} = start(Dir, durable),
    ?assertMatch({ok, #{checkpointed_seq := 0}}, coap_observe_store:lookup(Pid2, Key)),
    stop(Pid2).

delete_removes_and_persists(Config) ->
    Dir = ?config(dir, Config),
    Key = {endpoint, {{127,0,0,1},5000,<<"t">>}},
    Rec = coap_observe_registry:register(Key, #{dest => <<"a/b">>, tenant => <<"t1">>, max_age => 30}, 0, 1111),
    {ok, Pid} = start(Dir, durable),
    ok = coap_observe_store:put(Pid, Key, Rec),
    ok = coap_observe_store:delete(Pid, Key),
    ?assertEqual(error, coap_observe_store:lookup(Pid, Key)),
    stop(Pid),
    {ok, Pid2} = start(Dir, durable),
    ?assertEqual(error, coap_observe_store:lookup(Pid2, Key)),
    ?assertEqual(#{}, coap_observe_store:all(Pid2)),
    stop(Pid2).

%% --- helpers ---
start(Dir, Mode) ->
    coap_observe_store:start_link(#{dir => Dir, mode => Mode}).
stop(Pid) ->
    unlink(Pid),
    Ref = monitor(process, Pid),
    exit(Pid, shutdown),
    receive {'DOWN', Ref, process, Pid, _} -> ok
    after 5000 -> ct:fail(store_stop_timeout) end.

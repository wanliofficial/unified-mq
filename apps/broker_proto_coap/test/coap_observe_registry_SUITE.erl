-module(coap_observe_registry_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").

all() -> [register_then_lookup, deregister_removes, key_kinds_are_distinct,
          checkpoint_advances_seq, duplicate_register_is_idempotent,
          all_returns_all_records, checkpoint_regression_ignored].

init_per_suite(Config) -> Config.
end_per_suite(_Config) -> ok.
init_per_testcase(_TC, Config) -> Config.
end_per_testcase(_TC, _Config) -> ok.

register_then_lookup(_Config) ->
    Rec = coap_observe_registry:register(
            {endpoint, {{127,0,0,1}, 5000, <<"tok">>}},
            #{dest => <<"a/b">>, tenant => <<"t1">>, max_age => 30},
            0, 1111),
    ?assertEqual(0, maps:get(checkpointed_seq, Rec)),
    ?assertEqual(1111, maps:get(last_notified, Rec)),
    Map = coap_observe_registry:apply(#{}, {register, {endpoint, {{127,0,0,1}, 5000, <<"tok">>}}, Rec}),
    ?assertMatch({ok, _}, coap_observe_registry:lookup(
                             Map, {endpoint, {{127,0,0,1}, 5000, <<"tok">>}})).

deregister_removes(_Config) ->
    Key = {endpoint, {{127,0,0,1}, 5000, <<"tok">>}},
    Rec = coap_observe_registry:register(Key, #{dest => <<"a/b">>, tenant => <<"t1">>, max_age => 30}, 0, 1111),
    Map1 = coap_observe_registry:apply(#{}, {register, Key, Rec}),
    Map2 = coap_observe_registry:apply(Map1, {deregister, Key}),
    ?assertEqual(error, coap_observe_registry:lookup(Map2, Key)).

key_kinds_are_distinct(_Config) ->
    %% 同标识串在 principal 与 endpoint 两个命名空间互不碰撞。
    Rec = coap_observe_registry:register({principal, <<"alice">>},
            #{dest => <<"a/b">>, tenant => <<"t1">>, max_age => 30}, 0, 1111),
    Map = coap_observe_registry:apply(#{}, {register, {principal, <<"alice">>}, Rec}),
    ?assertEqual(error, coap_observe_registry:lookup(Map, {endpoint, {{127,0,0,1},1,<<"alice">>}})).

checkpoint_advances_seq(_Config) ->
    Key = {endpoint, {{127,0,0,1}, 5000, <<"tok">>}},
    Rec0 = coap_observe_registry:register(Key, #{dest => <<"a/b">>, tenant => <<"t1">>, max_age => 30}, 0, 1111),
    Rec1 = coap_observe_registry:checkpoint(Key, 7, Rec0, 1111),
    ?assertEqual(7, maps:get(checkpointed_seq, Rec1)),
    ?assertEqual(1111, maps:get(last_notified, Rec1)).

duplicate_register_is_idempotent(_Config) ->
    Key = {endpoint, {{127,0,0,1}, 5000, <<"tok">>}},
    R1 = coap_observe_registry:register(Key, #{dest => <<"a/b">>, tenant => <<"t1">>, max_age => 30}, 0, 1111),
    R2 = coap_observe_registry:register(Key, #{dest => <<"a/b">>, tenant => <<"t1">>, max_age => 60}, 5, 2222),
    M1 = coap_observe_registry:apply(#{}, {register, Key, R1}),
    M2 = coap_observe_registry:apply(M1, {register, Key, R2}),
    %% 同键覆盖，不是两条。
    ?assertEqual(1, maps:size(M2)),
    ?assertMatch({ok, #{max_age := 60}}, coap_observe_registry:lookup(M2, Key)).

all_returns_all_records(_Config) ->
    KeyA = {endpoint, {{127,0,0,1}, 5000, <<"tokA">>}},
    KeyB = {principal, <<"alice">>},
    RecA = coap_observe_registry:register(KeyA, #{dest => <<"a/b">>, tenant => <<"t1">>, max_age => 30}, 0, 1111),
    RecB = coap_observe_registry:register(KeyB, #{dest => <<"c/d">>, tenant => <<"t2">>, max_age => 45}, 0, 2222),
    Map = coap_observe_registry:apply(
            coap_observe_registry:apply(#{}, {register, KeyA, RecA}),
            {register, KeyB, RecB}),
    ?assertEqual(2, length(coap_observe_registry:all(Map))),
    ?assertEqual(lists:sort([KeyA, KeyB]),
                 lists:sort([K || {K, _} <- coap_observe_registry:all(Map)])).

checkpoint_regression_ignored(_Config) ->
    Key = {endpoint, {{127,0,0,1}, 5000, <<"tok">>}},
    Rec0 = coap_observe_registry:register(Key, #{dest => <<"a/b">>, tenant => <<"t1">>, max_age => 30}, 0, 1111),
    Rec7 = coap_observe_registry:checkpoint(Key, 7, Rec0, 1111),
    %% 回退的 Seq 是陈旧/重复检查点：忽略它，绝不回卷、绝不让通知器崩溃。
    ?assertEqual(Rec7, coap_observe_registry:checkpoint(Key, 3, Rec7, 9999)),
    ?assertEqual(7, maps:get(checkpointed_seq, coap_observe_registry:checkpoint(Key, 3, Rec7, 9999))),
    ?assertEqual(1111, maps:get(last_notified, coap_observe_registry:checkpoint(Key, 3, Rec7, 9999))).

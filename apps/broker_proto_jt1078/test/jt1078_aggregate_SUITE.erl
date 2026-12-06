%% @doc `jt1078_aggregate': per-{sim,channel,pt} frame accumulation, frame-
%% boundary emission (atomic/last/M), cap truncation, flush and stream limits.
-module(jt1078_aggregate_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() -> [atomic_frame_emits_immediately,
          split_frame_emits_on_last_piece,
          sim_hex_is_uppercase,
          distinct_keys_do_not_mix,
          cap_truncates_and_resets,
          flush_emits_pending,
          rejects_too_many_streams].

init_per_suite(Config) -> Config.
end_per_suite(_) -> ok.
init_per_testcase(_, Config) -> Config.
end_per_testcase(_, _) -> ok.

pkt(Overrides) ->
    Base = #{sim => <<16#01,16#12,16#34,16#56,16#78,16#10>>, channel => 1,
             pt => 98, data_type => 1, sn => 1, body => <<>>,
             subpackage => 0, m => true, timestamp => 1,
             last_iframe_interval => 0, last_frame_interval => 0},
    maps:merge(Base, Overrides).

atomic_frame_emits_immediately(_) ->
    State0 = jt1078_aggregate:new(1000, 64),
    P = pkt(#{body => <<1,2,3>>}),
    {emit, Blob, _State} = jt1078_aggregate:add(P, State0),
    ?assertEqual(<<1,2,3>>, maps:get(body, Blob)),
    ?assertEqual(1, maps:get(packet_count, Blob)),
    ?assertEqual(true, maps:get(frame_boundary, Blob)),
    ?assertEqual(false, maps:get(truncated, Blob)),
    ?assertEqual(<<16#01,16#12,16#34,16#56,16#78,16#10>>, maps:get(sim, Blob)),
    ?assertEqual(<<"011234567810">>, maps:get(sim_hex, Blob)),
    ?assertEqual(1, maps:get(channel, Blob)),
    ?assertEqual(98, maps:get(payload_type, Blob)).

split_frame_emits_on_last_piece(_) ->
    State0 = jt1078_aggregate:new(1000, 64),
    Sim = <<16#01,16#23,16#45,16#67,16#89,16#01>>,
    F1 = pkt(#{sim => Sim, channel => 2, data_type => 0, m => false,
               subpackage => 1, sn => 11, body => <<0,0,0,1,1,1>>}),
    F2 = pkt(#{sim => Sim, channel => 2, data_type => 0, m => false,
               subpackage => 2, sn => 12, body => <<2,2,2>>}),
    F3 = pkt(#{sim => Sim, channel => 2, data_type => 0, m => true,
               subpackage => 3, sn => 13, body => <<3,3,3>>}),
    {continue, S1} = jt1078_aggregate:add(F1, State0),
    {continue, S2} = jt1078_aggregate:add(F2, S1),
    {emit, Blob, S3} = jt1078_aggregate:add(F3, S2),
    ?assertEqual(<<0,0,0,1,1,1,2,2,2,3,3,3>>, maps:get(body, Blob)),
    ?assertEqual(3, maps:get(packet_count, Blob)),
    ?assertEqual(12, maps:get(bytes, Blob)),
    ?assertEqual(11, maps:get(sn_first, Blob)),
    ?assertEqual(13, maps:get(sn_last, Blob)),
    ?assertEqual(true, maps:get(frame_boundary, Blob)),
    %% The completed key is gone; flushing the rest yields nothing.
    ?assertMatch({[], _}, jt1078_aggregate:flush(S3)).

%% A SIM whose nibbles include A-F must render as uppercase hex; this is the
%% only case that catches a case-folding regression in hex_upper/1.
sim_hex_is_uppercase(_) ->
    State0 = jt1078_aggregate:new(1000, 64),
    P = pkt(#{sim => <<16#AB,16#CD,16#EF,16#01,16#23,16#45>>, body => <<1>>}),
    {emit, Blob, _} = jt1078_aggregate:add(P, State0),
    ?assertEqual(<<"ABCDEF012345">>, maps:get(sim_hex, Blob)).

distinct_keys_do_not_mix(_) ->
    State0 = jt1078_aggregate:new(1000, 64),
    V = pkt(#{pt => 98, data_type => 1, body => <<16#AA>>}),
    A = pkt(#{pt => 6, data_type => 3, body => <<16#BB>>}),
    {emit, VB, S1} = jt1078_aggregate:add(V, State0),
    {emit, AB, S2} = jt1078_aggregate:add(A, S1),
    ?assertEqual(<<16#AA>>, maps:get(body, VB)),
    ?assertEqual(<<16#BB>>, maps:get(body, AB)),
    ?assertEqual(98, maps:get(payload_type, VB)),
    ?assertEqual(6, maps:get(payload_type, AB)),
    ?assertMatch({[], _}, jt1078_aggregate:flush(S2)).

cap_truncates_and_resets(_) ->
    State0 = jt1078_aggregate:new(4, 64),
    P1 = pkt(#{m => false, subpackage => 2, body => <<1,2,3>>}),
    P2 = pkt(#{m => false, subpackage => 2, body => <<4,5,6>>}),
    {continue, S1} = jt1078_aggregate:add(P1, State0),
    {emit, Blob, S2} = jt1078_aggregate:add(P2, S1),
    ?assertEqual(<<1,2,3,4,5,6>>, maps:get(body, Blob)),
    ?assertEqual(true, maps:get(truncated, Blob)),
    ?assertEqual(false, maps:get(frame_boundary, Blob)),
    ?assertMatch({[], _}, jt1078_aggregate:flush(S2)).

flush_emits_pending(_) ->
    State0 = jt1078_aggregate:new(1000, 64),
    P = pkt(#{m => false, subpackage => 1, body => <<7,7>>}),
    {continue, S1} = jt1078_aggregate:add(P, State0),
    {Blobs, S2} = jt1078_aggregate:flush(S1),
    ?assertEqual(1, length(Blobs)),
    [Blob] = Blobs,
    ?assertEqual(<<7,7>>, maps:get(body, Blob)),
    ?assertEqual(false, maps:get(frame_boundary, Blob)),
    ?assertMatch({[], _}, jt1078_aggregate:flush(S2)).

rejects_too_many_streams(_) ->
    State0 = jt1078_aggregate:new(1000, 1),
    P1 = pkt(#{m => false, subpackage => 2, body => <<1>>}),
    {continue, S1} = jt1078_aggregate:add(P1, State0),
    P2 = (pkt(#{m => false, subpackage => 2, body => <<1>>}))
           #{sim => <<16#02,16#22,16#22,16#22,16#22,16#22>>},
    ?assertEqual({error, too_many_streams}, jt1078_aggregate:add(P2, S1)).
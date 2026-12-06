%% @doc `jt808_reassembly': split-packet accumulation by {phone,msg_id,seq},
%% piece-order-independent completion, pass-through of non-split packets and the
%% bound checks.
-module(jt808_reassembly_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() -> [non_split_passes_through,
          two_pieces_complete_in_order,
          two_pieces_complete_out_of_order,
          distinct_keys_do_not_mix,
          rejects_too_many_pieces,
          rejects_bad_piece_index,
          rejects_too_many_bytes].

init_per_suite(Config) -> Config.
end_per_suite(_) -> ok.
init_per_testcase(_, Config) -> Config.
end_per_testcase(_, _) -> ok.

phone() -> <<16#01,16#39,16#12,16#34,16#56,16#78>>.

piece(Index, Total, Body) ->
    #{version2019 => false, msg_id => 16#0200, body_attr => <<16#20, 16#07>>,
      phone => phone(), seq => 1, rsa => false,
      has_pkg => true, pkg_total => Total, pkg_seq => Index,
      body => Body, body_len => byte_size(Body), checksum => 0}.

non_split_passes_through(_) ->
    P = #{version2019 => false, msg_id => 16#0001, body_attr => <<0,4>>,
          phone => phone(), seq => 2, rsa => false, has_pkg => false,
          body => <<1,2,3,4>>, body_len => 4, checksum => 0},
    State = jt808_reassembly:new(8, 1000),
    ?assertMatch({complete, #{has_pkg := false, body := <<1,2,3,4>>}, _},
                 jt808_reassembly:add(P, State)).

two_pieces_complete_in_order(_) ->
    State0 = jt808_reassembly:new(8, 1000),
    {continue, State1} = jt808_reassembly:add(piece(1, 2, <<1,2,3>>), State0),
    {complete, Logical, State2} =
        jt808_reassembly:add(piece(2, 2, <<4,5,6>>), State1),
    ?assertEqual(<<1,2,3,4,5,6>>, maps:get(body, Logical)),
    ?assertEqual(false, maps:get(has_pkg, Logical)),
    ?assertEqual(true, maps:get(reassembled, Logical)),
    ?assertEqual(2, maps:get(pkg_pieces, Logical)),
    ?assertEqual(6, maps:get(body_len, Logical)),
    ?assertEqual(16#0200, maps:get(msg_id, Logical)),
    %% The completed key is gone, and a plain packet still passes.
    ?assertMatch({complete, #{has_pkg := false}, _},
                 jt808_reassembly:add(
                   #{has_pkg => false, body => <<>>}, State2)).

two_pieces_complete_out_of_order(_) ->
    State0 = jt808_reassembly:new(8, 1000),
    {continue, State1} = jt808_reassembly:add(piece(2, 2, <<4,5,6>>), State0),
    {complete, Logical, _} = jt808_reassembly:add(piece(1, 2, <<1,2,3>>), State1),
    ?assertEqual(<<1,2,3,4,5,6>>, maps:get(body, Logical)).

distinct_keys_do_not_mix(_) ->
    State0 = jt808_reassembly:new(8, 1000),
    A1 = (piece(1, 2, <<1,1,1>>))#{seq => 1},
    B1 = (piece(1, 2, <<2,2,2>>))#{seq => 2},
    {continue, S1} = jt808_reassembly:add(A1, State0),
    {continue, S2} = jt808_reassembly:add(B1, S1),
    %% Completing seq 1 must not pick up seq 2's first piece, and vice versa.
    {complete, A, _} = jt808_reassembly:add((piece(2, 2, <<9,9,9>>))#{seq => 1}, S2),
    {complete, B, _} = jt808_reassembly:add((piece(2, 2, <<8,8,8>>))#{seq => 2}, S2),
    ?assertEqual(<<1,1,1,9,9,9>>, maps:get(body, A)),
    ?assertEqual(<<2,2,2,8,8,8>>, maps:get(body, B)).

rejects_too_many_pieces(_) ->
    State = jt808_reassembly:new(2, 1000),
    ?assertEqual({error, too_many_pieces},
                 jt808_reassembly:add(piece(1, 3, <<1>>), State)).

rejects_bad_piece_index(_) ->
    State = jt808_reassembly:new(8, 1000),
    ?assertEqual({error, bad_piece_index},
                 jt808_reassembly:add(piece(0, 2, <<1>>), State)),
    ?assertEqual({error, bad_piece_index},
                 jt808_reassembly:add(piece(3, 2, <<1>>), State)).

rejects_too_many_bytes(_) ->
    State = jt808_reassembly:new(8, 4),
    ?assertEqual({error, too_many_bytes},
                 jt808_reassembly:add(piece(1, 2, <<1,2,3,4,5>>), State)).
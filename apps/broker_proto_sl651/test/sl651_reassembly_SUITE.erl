%% @doc `sl651_reassembly': M3 out-of-order, missing, duplicate and bounds.
-module(sl651_reassembly_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() -> [etb_continues, out_of_order_completes, missing_packets_reported,
          duplicate_packet_not_double_counted, too_large_rejected,
          complete_removes_entry].

init_per_suite(C) -> C.
end_per_suite(_) -> ok.
init_per_testcase(_, C) -> C.
end_per_testcase(_, _) -> ok.

f(Total, Number, Body, End) ->
    #{mode => hex, central => <<1>>,
      station => <<16#30,16#31,16#32,16#33,16#34>>,
      password => <<0,0>>, function => 16#32, direction => up,
      body => Body, transmission => m3,
      packet => #{total => Total, number => Number},
      end_of_text => End, crc => 0}.

entry_key() -> {<<1>>, <<16#30,16#31,16#32,16#33,16#34>>, 16#32}.

etb_continues(_) ->
    {continue, St} = sl651_reassembly:add(f(2, 1, <<"a">>, etb),
                                         sl651_reassembly:new(4096, 1024)),
    ?assert(maps:is_key(entry_key(), St)).

out_of_order_completes(_) ->
    S0 = sl651_reassembly:new(4096, 1024),
    {continue, S1} = sl651_reassembly:add(f(2, 2, <<"b">>, etb), S0),
    {complete, Body, S2} = sl651_reassembly:add(f(2, 1, <<"a">>, etx), S1),
    ?assertEqual(<<"ab">>, Body),
    ?assertNot(maps:is_key(entry_key(), S2)).

missing_packets_reported(_) ->
    S0 = sl651_reassembly:new(4096, 1024),
    {continue, S1} = sl651_reassembly:add(f(3, 1, <<"a">>, etb), S0),
    {missing, [3], _S2} = sl651_reassembly:add(f(3, 2, <<"b">>, etx), S1).

duplicate_packet_not_double_counted(_) ->
    S0 = sl651_reassembly:new(4096, 1024),
    {continue, S1} = sl651_reassembly:add(f(2, 1, <<"a">>, etb), S0),
    {continue, S2} = sl651_reassembly:add(f(2, 1, <<"a">>, etb), S1),
    {complete, <<"ab">>, _} = sl651_reassembly:add(f(2, 2, <<"b">>, etx), S2).

too_large_rejected(_) ->
    S0 = sl651_reassembly:new(2, 3),
    ?assertEqual({error, too_many_packets},
                 sl651_reassembly:add(f(3, 1, <<"a">>, etb), S0)),
    S1 = sl651_reassembly:new(2, 5),
    {continue, S2} = sl651_reassembly:add(f(2, 1, <<"abc">>, etb), S1),
    ?assertEqual({error, too_many_bytes},
                 sl651_reassembly:add(f(2, 2, <<"def">>, etb), S2)).

complete_removes_entry(_) ->
    S0 = sl651_reassembly:new(4096, 1024),
    {continue, S1} = sl651_reassembly:add(f(1, 1, <<"a">>, etb), S0),
    {complete, <<"a">>, S2} = sl651_reassembly:add(f(1, 1, <<"a">>, etx), S1),
    ?assertNot(maps:is_key(entry_key(), S2)).
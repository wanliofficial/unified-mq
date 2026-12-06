%% @doc `dlt645_codec': header/length encoding, arithmetic checksum, address and
%% data-domain (-0x33) parsing, round-trip encode, preamble handling.
-module(dlt645_codec_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() -> [checksum_known_sum,
          data_offset_roundtrip,
          decodes_read_data,
          decodes_read_address,
          decodes_response,
          decodes_with_preamble,
          rejects_bad_checksum,
          reports_more_when_truncated,
          rejects_bad_header,
          rejects_bad_second_header,
          encode_matches_read_data_vector,
          encode_matches_read_address_vector,
          encode_roundtrips].

init_per_suite(Config) -> Config.
end_per_suite(_) -> ok.
init_per_testcase(_, Config) -> Config.
end_per_testcase(_, _) -> ok.

%% addr 12 10 78 56 34 12, ctrl 0x11 (ReadData), decoded data 00 00 00 00,
%% encoded 33 33 33 33, checksum 0xE7 -> addr_bcd 12 34 56 78 10 12.
-define(READ_DATA, <<16#68,16#12,16#10,16#78,16#56,16#34,16#12,16#68,16#11,16#04,
                     16#33,16#33,16#33,16#33,16#E7,16#16>>).
%% addr 06 05 04 03 02 01, ctrl 0x13 (ReadAddress), empty data, checksum 0xF8.
-define(READ_ADDR, <<16#68,16#06,16#05,16#04,16#03,16#02,16#01,16#68,16#13,16#00,
                     16#F8,16#16>>).
%% Response: ctrl 0x91 (ReadData response), decoded data 00 00 00 00 78 56 34 12,
%% encoded 33 33 33 33 AB 89 67 45, checksum 0x4B.
-define(RESPONSE, <<16#68,16#12,16#10,16#78,16#56,16#34,16#12,16#68,16#91,16#08,
                    16#33,16#33,16#33,16#33,16#AB,16#89,16#67,16#45,16#4B,16#16>>).

checksum_known_sum(_) ->
    ?assertEqual(6, dlt645_codec:checksum(<<1,2,3>>)),
    ?assertEqual(0, dlt645_codec:checksum(<<16#FF, 1>>)).

data_offset_roundtrip(_) ->
    Data = <<0,0,0,0,16#78,16#56,16#34,16#12>>,
    Enc = dlt645_codec:encode_data(Data),
    ?assertEqual(<<16#33,16#33,16#33,16#33,16#AB,16#89,16#67,16#45>>, Enc),
    ?assertEqual(Data, dlt645_codec:decode_data(Enc)).

decodes_read_data(_) ->
    {ok, P, <<>>} = dlt645_codec:decode(?READ_DATA),
    ?assertEqual(<<16#12,16#10,16#78,16#56,16#34,16#12>>, maps:get(addr, P)),
    ?assertEqual(<<16#12,16#34,16#56,16#78,16#10,16#12>>, maps:get(addr_bcd, P)),
    ?assertEqual(16#11, maps:get(control, P)),
    ?assertEqual(4, maps:get(data_len, P)),
    ?assertEqual(<<0,0,0,0>>, maps:get(data, P)),
    ?assertEqual(16#E7, maps:get(checksum, P)),
    ?assertEqual(0, maps:get(preamble_len, P)).

decodes_read_address(_) ->
    {ok, P, <<>>} = dlt645_codec:decode(?READ_ADDR),
    ?assertEqual(<<16#06,16#05,16#04,16#03,16#02,16#01>>, maps:get(addr, P)),
    ?assertEqual(<<16#01,16#02,16#03,16#04,16#05,16#06>>, maps:get(addr_bcd, P)),
    ?assertEqual(16#13, maps:get(control, P)),
    ?assertEqual(0, maps:get(data_len, P)),
    ?assertEqual(<<>>, maps:get(data, P)),
    ?assertEqual(16#F8, maps:get(checksum, P)).

decodes_response(_) ->
    {ok, P, <<>>} = dlt645_codec:decode(?RESPONSE),
    ?assertEqual(16#91, maps:get(control, P)),
    ?assertEqual(8, maps:get(data_len, P)),
    ?assertEqual(<<0,0,0,0,16#78,16#56,16#34,16#12>>, maps:get(data, P)),
    ?assertEqual(16#4B, maps:get(checksum, P)).

decodes_with_preamble(_) ->
    Bin = <<16#FE,16#FE,16#FE,16#FE, ?READ_DATA/binary>>,
    {ok, P, <<>>} = dlt645_codec:decode(Bin),
    ?assertEqual(4, maps:get(preamble_len, P)),
    ?assertEqual(<<0,0,0,0>>, maps:get(data, P)).

rejects_bad_checksum(_) ->
    <<Head:14/binary, _Cs, 16#16>> = ?READ_DATA,
    ?assertEqual({error, bad_checksum},
                 dlt645_codec:decode(<<Head/binary, 0, 16#16>>)).

reports_more_when_truncated(_) ->
    Part = binary:part(?READ_DATA, 0, 5),
    ?assertEqual(more, dlt645_codec:frame_size(Part)),
    ?assertEqual(more, dlt645_codec:decode(Part)).

rejects_bad_header(_) ->
    ?assertEqual({error, bad_header}, dlt645_codec:frame_size(<<"xx">>)),
    ?assertEqual({error, bad_header}, dlt645_codec:decode(<<"xx">>)).

rejects_bad_second_header(_) ->
    ?assertEqual({error, bad_second_header},
                 dlt645_codec:frame_size(<<16#68, 0:72>>)).

encode_matches_read_data_vector(_) ->
    Map = #{addr => <<16#12,16#10,16#78,16#56,16#34,16#12>>,
            control => 16#11,
            data => <<0,0,0,0>>},
    ?assertEqual(?READ_DATA, dlt645_codec:encode(Map)).

encode_matches_read_address_vector(_) ->
    Map = #{addr => <<16#06,16#05,16#04,16#03,16#02,16#01>>,
            control => 16#13,
            data => <<>>},
    ?assertEqual(?READ_ADDR, dlt645_codec:encode(Map)).

encode_roundtrips(_) ->
    lists:foreach(
      fun(Frame) ->
              {ok, P, <<>>} = dlt645_codec:decode(Frame),
              ?assertEqual(Frame, dlt645_codec:encode(P))
      end, [?READ_DATA, ?READ_ADDR, ?RESPONSE]).
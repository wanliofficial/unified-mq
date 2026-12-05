%% @doc `sl651_codec' wire rules: SOH, id+length, STX/SYN packet info, CRC16,
%% end-of-text, round-trip encode, and ASCII mode.
-module(sl651_codec_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() -> [crc16_known_vector,
          decodes_a_hex_timing_report,
          decodes_m3_packet_info,
          rejects_bad_crc,
          reports_more_when_truncated,
          rejects_unknown_start,
          rejects_unknown_end,
          encode_roundtrips_hex,
          confirm_is_downlink_eot,
          encode_roundtrips_ascii,
          decodes_ascii_timing_report].

init_per_suite(Config) -> Config.
end_per_suite(_) -> ok.
init_per_testcase(_, Config) -> Config.
end_per_testcase(_, _) -> ok.

-define(TIMING, <<16#7e,16#7e,16#01,16#30,16#31,16#32,16#33,16#34,
                 16#00,16#00,16#32,16#00,16#03,16#02,
                 16#01,16#02,16#03,16#03,16#2c,16#7a>>).
-define(M3, <<16#7e,16#7e,16#01,16#30,16#31,16#32,16#33,16#34,
             16#00,16#00,16#32,16#00,16#03,16#16,
             16#00,16#20,16#01,16#01,16#02,16#03,16#17,16#e2,16#b2>>).
-define(ASCII, <<16#01, "01", "3031323334", "0000", "32", "0003", "02",
                 "010203", "03", "57B1">>).

crc16_known_vector(_) ->
    ?assertEqual(16#2c7a, sl651_codec:crc16(<<16#7e,16#7e,16#01,16#30,16#31,
                                             16#32,16#33,16#34,16#00,16#00,
                                             16#32,16#00,16#03,16#02,16#01,
                                             16#02,16#03,16#03>>)).

decodes_a_hex_timing_report(_) ->
    {ok, F, <<>>} = sl651_codec:decode(?TIMING),
    ?assertEqual(hex, maps:get(mode, F)),
    ?assertEqual(<<16#01>>, maps:get(central, F)),
    ?assertEqual(<<16#30,16#31,16#32,16#33,16#34>>, maps:get(station, F)),
    ?assertEqual(<<16#00,16#00>>, maps:get(password, F)),
    ?assertEqual(16#32, maps:get(function, F)),
    ?assertEqual(up, maps:get(direction, F)),
    ?assertEqual(m1_m2_m4, maps:get(transmission, F)),
    ?assertEqual(undefined, maps:get(packet, F)),
    ?assertEqual(<<16#01,16#02,16#03>>, maps:get(body, F)),
    ?assertEqual(etx, maps:get(end_of_text, F)),
    ?assertEqual(16#2c7a, maps:get(crc, F)).

decodes_m3_packet_info(_) ->
    {ok, F, <<>>} = sl651_codec:decode(?M3),
    ?assertEqual(m3, maps:get(transmission, F)),
    ?assertEqual(#{total => 2, number => 1}, maps:get(packet, F)),
    ?assertEqual(etb, maps:get(end_of_text, F)).

rejects_bad_crc(_) ->
    <<Head:18/binary, _BadCrc:2/binary>> = ?TIMING,
    ?assertEqual({error, bad_crc}, sl651_codec:decode(<<Head/binary, 0, 0>>)).

reports_more_when_truncated(_) ->
    Part = binary:part(?TIMING, 0, 10),
    ?assertMatch(more, sl651_codec:frame_size(Part)),
    ?assertEqual(more, sl651_codec:decode(Part)).

rejects_unknown_start(_) ->
    ?assertMatch({error, bad_start}, sl651_codec:frame_size(
        <<16#7e,16#7e,16#01,16#30,16#31,16#32,16#33,16#34,
          16#00,16#00,16#32,16#00,16#03,16#09>>)).

rejects_unknown_end(_) ->
    Body = <<16#7e,16#7e,16#01,16#30,16#31,16#32,16#33,16#34,16#00,16#00,
             16#32,16#00,16#03,16#02,16#01,16#02,16#03,16#99>>,
    Crc = sl651_codec:crc16(Body),
    ?assertEqual({error, bad_end}, sl651_codec:decode(<<Body/binary, Crc:16>>)).

encode_roundtrips_hex(_) ->
    {ok, F, <<>>} = sl651_codec:decode(?TIMING),
    ?assertEqual(?TIMING, sl651_codec:encode(F)).

confirm_is_downlink_eot(_) ->
    {ok, F, <<>>} = sl651_codec:decode(?TIMING),
    ?assertEqual(<<16#7e,16#7e,16#01,16#30,16#31,16#32,16#33,16#34,
                   16#00,16#00,16#32,16#80,16#00,16#02,16#04,
                   16#58,16#8a>>,
                 sl651_codec:confirm(F, eot)).

encode_roundtrips_ascii(_) ->
    {ok, F, <<>>} = sl651_codec:decode(?ASCII),
    ?assertEqual(?ASCII, sl651_codec:encode(F)).

decodes_ascii_timing_report(_) ->
    {ok, F, <<>>} = sl651_codec:decode(?ASCII),
    ?assertEqual(ascii, maps:get(mode, F)),
    ?assertEqual(up, maps:get(direction, F)),
    ?assertEqual(<<16#01,16#02,16#03>>, maps:get(body, F)),
    ?assertEqual(etx, maps:get(end_of_text, F)).
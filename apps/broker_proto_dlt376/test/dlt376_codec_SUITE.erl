%% @doc `dlt376_codec': header/length encoding, arithmetic checksum, address and
%% user-data parsing, round-trip encode, and the real go3761 sample frame.
-module(dlt376_codec_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() -> [checksum_known_sum,
          decodes_synthetic_frame,
          decodes_real_sample,
          preserves_length_flags,
          rejects_bad_checksum,
          reports_more_when_truncated,
          rejects_bad_header,
          rejects_bad_second_header,
          rejects_mismatched_length,
          rejects_length_too_short,
          encode_matches_synthetic_vector,
          encode_roundtrips].

init_per_suite(Config) -> Config.
end_per_suite(_) -> ok.
init_per_testcase(_, Config) -> Config.
end_per_testcase(_, _) -> ok.

%% control=0x41 a1=0x1234 a2=0x5678 a3=0x9A user_data=01 02 03 04, flags=0
-define(SYNTH_A, <<16#68,16#28,16#00,16#28,16#00,16#68,16#41,
                  16#12,16#34,16#56,16#78,16#9A, 16#01,16#02,16#03,16#04,
                  16#F9,16#16>>).
%% same payload, length_flags=2 (L16 = 0x2A)
-define(SYNTH_B, <<16#68,16#2A,16#00,16#2A,16#00,16#68,16#41,
                  16#12,16#34,16#56,16#78,16#9A, 16#01,16#02,16#03,16#04,
                  16#F9,16#16>>).
%% Real `datagramFromBaidu' from go3761 TestClient.go.
-define(SAMPLE_HEX, <<"68F600F60068A80361D7222209E2000001004757464B464B47413233000036313830200614"
                      "3032392E3131322E33313031333736313034300201140B00085919 1623005316">>).

sample() -> binary:decode_hex(iolist_to_binary([S || S <- binary_to_list(?SAMPLE_HEX), S =/= $\s])).

checksum_known_sum(_) ->
    ?assertEqual(6, dlt376_codec:checksum(<<1,2,3>>)),
    %% 0x100 wraps to 0
    ?assertEqual(0, dlt376_codec:checksum(<<16#FF, 1>>)).

decodes_synthetic_frame(_) ->
    {ok, P, <<>>} = dlt376_codec:decode(?SYNTH_A),
    ?assertEqual(10, maps:get(length, P)),
    ?assertEqual(0, maps:get(length_flags, P)),
    ?assertEqual(16#41, maps:get(control, P)),
    ?assertEqual(16#1234, maps:get(a1, P)),
    ?assertEqual(16#5678, maps:get(a2, P)),
    ?assertEqual(16#9A, maps:get(a3, P)),
    ?assertEqual(<<16#12,16#34,16#56,16#78,16#9A>>, maps:get(address, P)),
    ?assertEqual(<<1,2,3,4>>, maps:get(user_data, P)),
    ?assertEqual(1, maps:get(afn, P)),
    ?assertEqual(2, maps:get(seq, P)),
    ?assertEqual(16#F9, maps:get(checksum, P)).

decodes_real_sample(_) ->
    Bin = sample(),
    ?assertEqual(69, byte_size(Bin)),
    {ok, P, <<>>} = dlt376_codec:decode(Bin),
    ?assertEqual(61, maps:get(length, P)),
    ?assertEqual(2, maps:get(length_flags, P)),
    ?assertEqual(16#A8, maps:get(control, P)),
    ?assertEqual(<<16#03,16#61,16#D7,16#22,16#22>>, maps:get(address, P)),
    ?assertEqual(55, byte_size(maps:get(user_data, P))),
    ?assertEqual(16#09, maps:get(afn, P)),
    ?assertEqual(16#E2, maps:get(seq, P)),
    ?assertEqual(16#53, maps:get(checksum, P)).

preserves_length_flags(_) ->
    {ok, P, <<>>} = dlt376_codec:decode(?SYNTH_B),
    ?assertEqual(2, maps:get(length_flags, P)).

rejects_bad_checksum(_) ->
    <<Head:16/binary, _Cs, 16#16>> = ?SYNTH_A,
    ?assertEqual({error, bad_checksum},
                 dlt376_codec:decode(<<Head/binary, 0, 16#16>>)).

reports_more_when_truncated(_) ->
    Part = binary:part(?SYNTH_A, 0, 5),
    ?assertEqual(more, dlt376_codec:frame_size(Part)),
    ?assertEqual(more, dlt376_codec:decode(Part)).

rejects_bad_header(_) ->
    ?assertEqual({error, bad_header}, dlt376_codec:frame_size(<<"xx">>)),
    ?assertEqual({error, bad_header}, dlt376_codec:decode(<<"xx">>)).

rejects_bad_second_header(_) ->
    ?assertEqual({error, bad_second_header},
                 dlt376_codec:frame_size(<<16#68,16#28,16#00,16#28,16#00,16#00>>)).

rejects_mismatched_length(_) ->
    ?assertEqual({error, bad_length},
                 dlt376_codec:frame_size(<<16#68,16#28,16#00,16#29,16#00,16#68>>)).

rejects_length_too_short(_) ->
    %% L16 = 0 -> FLen = 0 < 6
    ?assertEqual({error, bad_length},
                 dlt376_codec:frame_size(<<16#68,0,0,0,0,16#68>>)).

encode_matches_synthetic_vector(_) ->
    Map = #{control => 16#41, a1 => 16#1234, a2 => 16#5678, a3 => 16#9A,
            user_data => <<1,2,3,4>>},
    ?assertEqual(?SYNTH_A, dlt376_codec:encode(Map)),
    ?assertEqual(?SYNTH_B, dlt376_codec:encode(Map#{length_flags => 2})).

encode_roundtrips(_) ->
    lists:foreach(
      fun(Frame) ->
              {ok, P, <<>>} = dlt376_codec:decode(Frame),
              ?assertEqual(Frame, dlt376_codec:encode(P))
      end, [?SYNTH_A, ?SYNTH_B, sample()]).
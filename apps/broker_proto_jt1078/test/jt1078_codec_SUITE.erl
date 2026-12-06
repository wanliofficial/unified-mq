%% @doc `jt1078_codec': media-packet length, field parsing for video / audio /
%% transparent data, the variable header layout, bad input, and encode
%% round-trips.
%%
%% Vectors were produced by a generator that mirrors the documented JT/T
%% 1078-2016 layout and cross-checked byte-for-byte against the SmallChi/JT1078
%% README example.
-module(jt1078_codec_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() -> [video_p_atomic,
          video_split_pieces,
          audio_atomic,
          transparent_data,
          header_lengths,
          packet_length_reports_more,
          rejects_bad_magic,
          rejects_bad_data_type,
          encode_matches_video_vector,
          encode_roundtrips_audio_and_transparent,
          sim_bytes_10_variant].

init_per_suite(Config) -> Config.
end_per_suite(_) -> ok.
init_per_testcase(_, Config) -> Config.
end_per_testcase(_, _) -> ok.

h(S) -> binary:decode_hex(list_to_binary(S)).

-define(VIDEO_P, "3031636481E20001011234567810011000000000000003E8028000280005000001AABB").
-define(SPLIT_I1, "303163648162000B012345678901020100000000000007D0000000000006000000010101").
-define(SPLIT_I2, "303163648162000C012345678901020200000000000007D0000000000003020202").
-define(SPLIT_I3, "3031636481E2000D012345678901020300000000000007D0000000000003030303").
-define(AUDIO, "303163648186000501123456781001300000000000000BB8000401020304").
-define(TRANSPARENT, "303163648180000601123456781001400003090909").

video_p_atomic(_) ->
    {ok, P, <<>>} = jt1078_codec:decode(h(?VIDEO_P)),
    ?assertEqual(<<16#30,16#31,16#63,16#64>>, maps:get(magic, P)),
    ?assertEqual(2, maps:get(v, P)),
    ?assertEqual(0, maps:get(p, P)),
    ?assertEqual(0, maps:get(x, P)),
    ?assertEqual(1, maps:get(cc, P)),
    ?assertEqual(true, maps:get(m, P)),
    ?assertEqual(98, maps:get(pt, P)),
    ?assertEqual(1, maps:get(sn, P)),
    ?assertEqual(<<16#01,16#12,16#34,16#56,16#78,16#10>>, maps:get(sim, P)),
    ?assertEqual(1, maps:get(channel, P)),
    ?assertEqual(1, maps:get(data_type, P)),
    ?assertEqual(0, maps:get(subpackage, P)),
    ?assertEqual(1000, maps:get(timestamp, P)),
    ?assertEqual(640, maps:get(last_iframe_interval, P)),
    ?assertEqual(40, maps:get(last_frame_interval, P)),
    ?assertEqual(5, maps:get(body_len, P)),
    ?assertEqual(<<0,0,1,16#AA,16#BB>>, maps:get(body, P)),
    ?assertEqual(30, maps:get(header_len, P)).

video_split_pieces(_) ->
    {ok, F1, <<>>} = jt1078_codec:decode(h(?SPLIT_I1)),
    ?assertEqual(false, maps:get(m, F1)),
    ?assertEqual(11, maps:get(sn, F1)),
    ?assertEqual(0, maps:get(data_type, F1)),
    ?assertEqual(1, maps:get(subpackage, F1)),
    ?assertEqual(<<16#01,16#23,16#45,16#67,16#89,16#01>>, maps:get(sim, F1)),
    ?assertEqual(2, maps:get(channel, F1)),
    ?assertEqual(<<0,0,0,1,1,1>>, maps:get(body, F1)),
    {ok, F2, <<>>} = jt1078_codec:decode(h(?SPLIT_I2)),
    ?assertEqual(2, maps:get(subpackage, F2)),
    ?assertEqual(12, maps:get(sn, F2)),
    {ok, F3, <<>>} = jt1078_codec:decode(h(?SPLIT_I3)),
    ?assertEqual(true, maps:get(m, F3)),
    ?assertEqual(3, maps:get(subpackage, F3)),
    ?assertEqual(13, maps:get(sn, F3)),
    ?assertEqual(2000, maps:get(timestamp, F3)).

audio_atomic(_) ->
    {ok, P, <<>>} = jt1078_codec:decode(h(?AUDIO)),
    ?assertEqual(3, maps:get(data_type, P)),
    ?assertEqual(6, maps:get(pt, P)),
    ?assertEqual(true, maps:get(m, P)),
    ?assertEqual(3000, maps:get(timestamp, P)),
    ?assertEqual(<<1,2,3,4>>, maps:get(body, P)),
    ?assertEqual(26, maps:get(header_len, P)),
    %% Audio carries no Last I Frame / Last Frame intervals.
    ?assertEqual(error, maps:find(last_iframe_interval, P)).

transparent_data(_) ->
    {ok, P, <<>>} = jt1078_codec:decode(h(?TRANSPARENT)),
    ?assertEqual(4, maps:get(data_type, P)),
    ?assertEqual(<<9,9,9>>, maps:get(body, P)),
    ?assertEqual(18, maps:get(header_len, P)),
    %% Transparent data carries neither timestamp nor intervals.
    ?assertEqual(error, maps:find(timestamp, P)),
    ?assertEqual(error, maps:find(last_iframe_interval, P)).

header_lengths(_) ->
    ?assertEqual({ok, 35}, jt1078_codec:packet_length(h(?VIDEO_P), 6)),
    ?assertEqual({ok, 30}, jt1078_codec:packet_length(h(?AUDIO), 6)),
    ?assertEqual({ok, 21}, jt1078_codec:packet_length(h(?TRANSPARENT), 6)).

packet_length_reports_more(_) ->
    Full = h(?VIDEO_P),
    %% Fewer than the 16 bytes needed to read the DataType byte.
    ?assertEqual(more, jt1078_codec:packet_length(binary:part(Full, 0, 10), 6)),
    %% Header is present but the body is not.
    ?assertEqual(more, jt1078_codec:decode(binary:part(Full, 0, 20), 6)).

rejects_bad_magic(_) ->
    ?assertEqual({error, bad_magic}, jt1078_codec:decode(<<"not-a-1078-packet">>, 6)),
    ?assertEqual({error, bad_magic}, jt1078_codec:decode(<<16#30,16#31,16#63,16#00>>, 6)).

rejects_bad_data_type(_) ->
    %% magic(4) + vpxcc + mpt + sn(2) + sim(6) + channel + dtype(0x50 => dt 5)
    Bin = <<16#30,16#31,16#63,16#64, 16#81, 16#80, 0, 0,
            0,0,0,0,0,0, 0, 16#50>>,
    ?assertEqual({error, bad_data_type}, jt1078_codec:packet_length(Bin, 6)).

encode_matches_video_vector(_) ->
    Map = #{sim => <<16#01,16#12,16#34,16#56,16#78,16#10>>,
            channel => 1, data_type => 1, subpackage => 0, pt => 98,
            m => true, sn => 1, timestamp => 1000,
            last_iframe_interval => 640, last_frame_interval => 40,
            body => <<0,0,1,16#AA,16#BB>>},
    ?assertEqual(h(?VIDEO_P), jt1078_codec:encode(Map)).

encode_roundtrips_audio_and_transparent(_) ->
    A = #{sim => <<16#01,16#12,16#34,16#56,16#78,16#10>>,
          channel => 1, data_type => 3, subpackage => 0, pt => 6,
          m => true, sn => 5, timestamp => 3000, body => <<1,2,3,4>>},
    ?assertEqual(h(?AUDIO), jt1078_codec:encode(A)),
    T = #{sim => <<16#01,16#12,16#34,16#56,16#78,16#10>>,
          channel => 1, data_type => 4, subpackage => 0, pt => 0,
          m => true, sn => 6, body => <<9,9,9>>},
    ?assertEqual(h(?TRANSPARENT), jt1078_codec:encode(T)).

sim_bytes_10_variant(_) ->
    %% Guangdong variant: SIM BCD[10]. Build with the codec's own encode, then
    %% decode at sim_bytes = 10 and confirm the SIM and body come back.
    Sim = <<16#08,16#60,16#12,16#34,16#56,16#78,16#90,16#12,16#34,16#56>>,
    Wire = jt1078_codec:encode(#{sim => Sim, channel => 2, data_type => 1,
                                 subpackage => 0, pt => 98, m => true, sn => 7,
                                 timestamp => 5000, last_iframe_interval => 1,
                                 last_frame_interval => 2, body => <<1,2,3>>}),
    {ok, P, <<>>} = jt1078_codec:decode(Wire, 10),
    ?assertEqual(Sim, maps:get(sim, P)),
    ?assertEqual(10, byte_size(maps:get(sim, P))),
    ?assertEqual(<<1,2,3>>, maps:get(body, P)),
    ?assertEqual(5000, maps:get(timestamp, P)).
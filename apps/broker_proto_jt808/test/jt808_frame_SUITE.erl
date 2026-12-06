%% @doc `jt808_frame': 0x7E-delimited TCP stream framing under coalescing,
%% splitting, noise, corrupt frames, stray delimiters and size limits.
-module(jt808_frame_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() -> [splits_two_frames_in_one_chunk,
          reassembles_a_frame_across_chunks,
          resyncs_after_garbage,
          drops_bad_checksum_and_keeps_next,
          reports_more_for_partial_frame,
          drops_stray_delimiter_past_max_frame,
          rejects_oversized_buffer].

init_per_suite(Config) -> Config.
end_per_suite(_) -> ok.
init_per_testcase(_, Config) -> Config.
end_per_testcase(_, _) -> ok.

-define(LOC2013, <<16#7E,16#02,16#00,16#00,16#0E,16#01,16#39,16#12,16#34,16#56,16#78,
                   16#00,16#01,
                   0,0,0,0,0,0,0,0,0,0,0,0,0,0,
                   16#3D,16#7E>>).
-define(BODY, <<0,0,0,0,0,0,0,0,0,0,0,0,0,0>>).

splits_two_frames_in_one_chunk(_) ->
    {Frames, Rest} = jt808_frame:push(
                       <<>>, <<?LOC2013/binary, ?LOC2013/binary>>, 8192, 65536),
    ?assertEqual(2, length(Frames)),
    ?assertEqual(<<>>, Rest),
    [?assertEqual(?BODY, maps:get(body, F)) || F <- Frames].

reassembles_a_frame_across_chunks(_) ->
    <<A:9/binary, B/binary>> = ?LOC2013,
    {[], Rest0} = jt808_frame:push(<<>>, A, 8192, 65536),
    {[P], <<>>} = jt808_frame:push(Rest0, B, 8192, 65536),
    ?assertEqual(?BODY, maps:get(body, P)).

resyncs_after_garbage(_) ->
    {[P], <<>>} = jt808_frame:push(<<16#DE,16#AD,16#BE,16#EF>>, ?LOC2013, 8192, 65536),
    ?assertEqual(?BODY, maps:get(body, P)).

drops_bad_checksum_and_keeps_next(_) ->
    N = byte_size(?LOC2013),
    <<Head:(N-2)/binary, _Cs, 16#7E>> = ?LOC2013,
    Bad = <<Head/binary, 16#00, 16#7E>>,
    {[P], <<>>} = jt808_frame:push(<<>>, <<Bad/binary, ?LOC2013/binary>>, 8192, 65536),
    ?assertEqual(?BODY, maps:get(body, P)).

reports_more_for_partial_frame(_) ->
    Partial = binary:part(?LOC2013, 0, 9),
    {[], Remainder} = jt808_frame:push(<<>>, Partial, 8192, 65536),
    %% First byte is the opening delimiter; the prefix is kept as remainder.
    ?assertEqual(Partial, Remainder).

drops_stray_delimiter_past_max_frame(_) ->
    %% A lone 0x7E with no partner within max_frame_bytes is dropped.
    Stray = <<16#7E, 16#AA, 16#AA, 16#AA, 16#AA, 16#AA>>,
    ?assertEqual({[], <<>>}, jt808_frame:push(<<>>, Stray, 4, 65536)).

rejects_oversized_buffer(_) ->
    Garbage = binary:copy(<<16#AA>>, 64),
    ?assertEqual({error, buffer_too_large},
                 jt808_frame:push(<<>>, Garbage, 8192, 32)).
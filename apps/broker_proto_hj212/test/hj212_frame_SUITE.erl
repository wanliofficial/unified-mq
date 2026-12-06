%% @doc `hj212_frame': TCP stream framing under coalescing, splitting, noise and
%% size limits.
-module(hj212_frame_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() -> [splits_two_frames_in_one_chunk,
          reassembles_a_frame_across_chunks,
          resyncs_after_garbage,
          drops_bad_crc_and_keeps_next,
          reports_more_for_partial_length,
          rejects_oversized_frame,
          drops_garbage_when_buffer_exceeds_limit].

init_per_suite(Config) -> Config.
end_per_suite(_) -> ok.
init_per_testcase(_, Config) -> Config.
end_per_testcase(_, _) -> ok.

-define(UPLOAD, <<"##0141QN=20240101123045123;ST=32;CN=2011;PW=123456;"
                  "MN=010000A8900016F000169DC0;Flag=5;CP=&&DataTime=20240101123045;"
                  "a21001-Rtd=25.40,a21001-Flag=N&&101F\r\n">>).

-define(SEGMENT, <<"QN=20240101123045123;ST=32;CN=2011;PW=123456;"
                   "MN=010000A8900016F000169DC0;Flag=5;CP=&&DataTime=20240101123045;"
                   "a21001-Rtd=25.40,a21001-Flag=N&&">>).

splits_two_frames_in_one_chunk(_) ->
    {Frames, Rest} = hj212_frame:push(<<>>, <<?UPLOAD/binary, ?UPLOAD/binary>>,
                                      4096),
    ?assertEqual(2, length(Frames)),
    ?assertEqual(<<>>, Rest).

reassembles_a_frame_across_chunks(_) ->
    <<A:7/binary, B/binary>> = ?UPLOAD,
    {[], Rest0} = hj212_frame:push(<<>>, A, 4096),
    {[P], <<>>} = hj212_frame:push(Rest0, B, 4096),
    ?assertEqual(?SEGMENT, maps:get(segment, P)).

resyncs_after_garbage(_) ->
    {[P], <<>>} = hj212_frame:push(<<16#DE,16#AD,16#BE,16#EF>>, ?UPLOAD, 4096),
    ?assertEqual(?SEGMENT, maps:get(segment, P)).

drops_bad_crc_and_keeps_next(_) ->
    <<Head:147/binary, _BadCrc:4/binary, Footer:2/binary>> = ?UPLOAD,
    Bad = <<Head/binary, "0000", Footer/binary>>,
    {[P], <<>>} = hj212_frame:push(<<>>, <<Bad/binary, ?UPLOAD/binary>>, 4096),
    ?assertEqual(?SEGMENT, maps:get(segment, P)).

reports_more_for_partial_length(_) ->
    ?assertEqual({[], <<"##01">>}, hj212_frame:push(<<>>, <<"##01">>, 4096)).

rejects_oversized_frame(_) ->
    Head = binary:part(?UPLOAD, 0, 10),
    ?assertEqual({error, frame_too_large},
                 hj212_frame:push(<<>>, Head, 100)).

drops_garbage_when_buffer_exceeds_limit(_) ->
    Garbage = binary:copy(<<16#AA>>, 64),
    ?assertEqual({error, buffer_too_large},
                 hj212_frame:push(<<>>, Garbage, 4096, 32)).
%% @doc `dlt376_frame': TCP stream framing under coalescing, splitting, noise and
%% size limits.
-module(dlt376_frame_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() -> [splits_two_frames_in_one_chunk,
          reassembles_a_frame_across_chunks,
          resyncs_after_garbage,
          drops_bad_checksum_and_keeps_next,
          reports_more_for_partial_header,
          rejects_oversized_frame,
          drops_garbage_when_buffer_exceeds_limit].

init_per_suite(Config) -> Config.
end_per_suite(_) -> ok.
init_per_testcase(_, Config) -> Config.
end_per_testcase(_, _) -> ok.

-define(SYNTH_A, <<16#68,16#28,16#00,16#28,16#00,16#68,16#41,
                  16#12,16#34,16#56,16#78,16#9A, 16#01,16#02,16#03,16#04,
                  16#F9,16#16>>).

-define(USER_DATA, <<1,2,3,4>>).

splits_two_frames_in_one_chunk(_) ->
    {Frames, Rest} = dlt376_frame:push(<<>>, <<?SYNTH_A/binary, ?SYNTH_A/binary>>,
                                      16391),
    ?assertEqual(2, length(Frames)),
    ?assertEqual(<<>>, Rest),
    [?assertEqual(?USER_DATA, maps:get(user_data, F)) || F <- Frames].

reassembles_a_frame_across_chunks(_) ->
    <<A:5/binary, B/binary>> = ?SYNTH_A,
    {[], Rest0} = dlt376_frame:push(<<>>, A, 16391),
    {[P], <<>>} = dlt376_frame:push(Rest0, B, 16391),
    ?assertEqual(?USER_DATA, maps:get(user_data, P)).

resyncs_after_garbage(_) ->
    {[P], <<>>} = dlt376_frame:push(<<16#DE,16#AD,16#BE,16#EF>>, ?SYNTH_A, 16391),
    ?assertEqual(?USER_DATA, maps:get(user_data, P)).

drops_bad_checksum_and_keeps_next(_) ->
    <<Head:16/binary, _Cs, 16#16>> = ?SYNTH_A,
    Bad = <<Head/binary, 16#00, 16#16>>,
    {[P], <<>>} = dlt376_frame:push(<<>>, <<Bad/binary, ?SYNTH_A/binary>>, 16391),
    ?assertEqual(?USER_DATA, maps:get(user_data, P)).

reports_more_for_partial_header(_) ->
    ?assertEqual({[], <<16#68,16#28,16#00>>},
                 dlt376_frame:push(<<>>, <<16#68,16#28,16#00>>, 16391)).

rejects_oversized_frame(_) ->
    Head = binary:part(?SYNTH_A, 0, 6),
    ?assertEqual({error, frame_too_large},
                 dlt376_frame:push(<<>>, Head, 10)).

drops_garbage_when_buffer_exceeds_limit(_) ->
    Garbage = binary:copy(<<16#AA>>, 64),
    ?assertEqual({error, buffer_too_large},
                 dlt376_frame:push(<<>>, Garbage, 16391, 32)).
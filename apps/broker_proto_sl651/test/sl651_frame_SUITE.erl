%% @doc `sl651_frame': TCP stream framing under coalescing, splitting, noise and
%% size limits.
-module(sl651_frame_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() -> [splits_two_frames_in_one_chunk,
          reassembles_a_frame_across_chunks,
          resyncs_after_garbage,
          rejects_oversized_frame,
          drops_garbage_when_buffer_exceeds_limit].

init_per_suite(C) -> C.
end_per_suite(_) -> ok.
init_per_testcase(_, C) -> C.
end_per_testcase(_, _) -> ok.

-define(MAX, 4096).

frame() ->
    F = #{mode => hex, central => <<1>>,
          station => <<16#30,16#31,16#32,16#33,16#34>>,
          password => <<0,0>>, function => 16#32, direction => up,
          body => <<1,2,3>>, transmission => m1_m2_m4, packet => undefined,
          end_of_text => etx, crc => 0},
    sl651_codec:encode(F).

splits_two_frames_in_one_chunk(_) ->
    F = frame(),
    {Frames, Rest} = sl651_frame:push(<<>>, <<F/binary, F/binary>>, ?MAX),
    ?assertEqual(2, length(Frames)),
    ?assertEqual(<<>>, Rest).

reassembles_a_frame_across_chunks(_) ->
    F = frame(),
    <<A:7/binary, B/binary>> = F,
    {[], Rest0} = sl651_frame:push(<<>>, A, ?MAX),
    {[Decoded], <<>>} = sl651_frame:push(Rest0, B, ?MAX),
    ?assertEqual(<<1,2,3>>, maps:get(body, Decoded)).

resyncs_after_garbage(_) ->
    F = frame(),
    {[Decoded], <<>>} = sl651_frame:push(<<16#DE,16#AD,16#BE,16#EF>>, F, ?MAX),
    ?assertEqual(<<1,2,3>>, maps:get(body, Decoded)).

rejects_oversized_frame(_) ->
    <<Head:13/binary, _Start:1/binary, _/binary>> =
        <<16#7e,16#7e,1,16#30,16#31,16#32,16#33,16#34,0,0,16#32,16#0f,16#ff,16#02>>,
    ?assertEqual({error, frame_too_large},
                 sl651_frame:push(Head, <<16#02>>, ?MAX)).

drops_garbage_when_buffer_exceeds_limit(_) ->
    Garbage = binary:copy(<<16#AA>>, 64),
    ?assertEqual({error, buffer_too_large},
                 sl651_frame:push(<<>>, Garbage, 32)).
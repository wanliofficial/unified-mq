%% @doc `jt905_frame': coalesced frames, split frames, noise resync and bounded
%% buffers over the 7E-escaped taxi stream.
-module(jt905_frame_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() -> [one_frame_is_returned,
          two_coalesced_frames_are_returned,
          split_frame_is_kept_until_complete,
          noise_before_a_frame_is_discarded,
          bad_checksum_frame_is_skipped_then_good_frame_decodes,
          oversized_buffer_fails].

init_per_suite(Config) -> Config.
end_per_suite(_) -> ok.
init_per_testcase(_, Config) -> Config.
end_per_testcase(_, _) -> ok.

one_frame_is_returned(_) ->
    Frame = frame(1),
    {[Packet], <<>>} = jt905_frame:push(<<>>, Frame, 8192, 65536),
    ?assertEqual(16#0200, maps:get(msg_id, Packet)).

two_coalesced_frames_are_returned(_) ->
    A = frame(1), B = frame(2),
    {[PA, PB], <<>>} = jt905_frame:push(<<>>, <<A/binary, B/binary>>, 8192, 65536),
    ?assertEqual(1, maps:get(msg_num, PA)),
    ?assertEqual(2, maps:get(msg_num, PB)).

split_frame_is_kept_until_complete(_) ->
    Frame = frame(3),
    N = byte_size(Frame),
    {[], Rest1} = jt905_frame:push(<<>>, binary:part(Frame, 0, N div 2), 8192, 65536),
    ?assertEqual(N div 2, byte_size(Rest1)),
    {[Packet], <<>>} =
        jt905_frame:push(Rest1, binary:part(Frame, N div 2, N - N div 2),
                         8192, 65536),
    ?assertEqual(3, maps:get(msg_num, Packet)).

noise_before_a_frame_is_discarded(_) ->
    {[Packet], <<>>} = jt905_frame:push(<<>>, <<"noise", (frame(4))/binary>>,
                                        8192, 65536),
    ?assertEqual(4, maps:get(msg_num, Packet)).

bad_checksum_frame_is_skipped_then_good_frame_decodes(_) ->
    Bad = corrupt(frame(5)),
    Good = frame(6),
    {[Packet], <<>>} = jt905_frame:push(<<>>, <<Bad/binary, Good/binary>>,
                                        8192, 65536),
    ?assertEqual(6, maps:get(msg_num, Packet)).

oversized_buffer_fails(_) ->
    ?assertEqual({error, buffer_too_large},
                 jt905_frame:push(<<>>, binary:copy(<<0>>, 10), 8, 8)).

frame(SN) ->
    jt905_codec:encode(#{msg_id => 16#0200,
                         isu => <<16#11,16#22,16#33,16#44,16#55,16#66>>,
                         msg_num => SN,
                         body => <<"body", SN:16>>}).

corrupt(Frame) ->
    N = byte_size(Frame),
    <<Prefix:(N - 2)/binary, _:8, 16#7E>> = Frame,
    <<Prefix/binary, 16#00, 16#7E>>.

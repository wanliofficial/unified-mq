%% @doc `jt809_frame': coalesced frames, split frames, noise resync and bounded
%% buffers over the 5B/5D-escaped stream.
-module(jt809_frame_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() -> [one_frame_is_returned,
          two_coalesced_frames_are_returned,
          split_frame_is_kept_until_complete,
          noise_before_a_frame_is_discarded,
          bad_crc_frame_is_skipped_then_good_frame_decodes,
          oversized_buffer_fails].

init_per_suite(Config) -> Config.
end_per_suite(_) -> ok.
init_per_testcase(_, Config) -> Config.
end_per_testcase(_, _) -> ok.

one_frame_is_returned(_) ->
    Frame = frame(1),
    {[Packet], <<>>} = jt809_frame:push(<<>>, Frame, 8192, 65536),
    ?assertEqual(16#1001, maps:get(business_type, Packet)).

two_coalesced_frames_are_returned(_) ->
    A = frame(1), B = frame(2),
    {[PA, PB], <<>>} = jt809_frame:push(<<>>, <<A/binary, B/binary>>, 8192, 65536),
    ?assertEqual(1, maps:get(msg_sn, PA)),
    ?assertEqual(2, maps:get(msg_sn, PB)).

split_frame_is_kept_until_complete(_) ->
    Frame = frame(3),
    N = byte_size(Frame),
    {[], Rest1} = jt809_frame:push(<<>>, binary:part(Frame, 0, N div 2), 8192, 65536),
    ?assertEqual(N div 2, byte_size(Rest1)),
    {[Packet], <<>>} = jt809_frame:push(Rest1, binary:part(Frame, N div 2, N - N div 2),
                                        8192, 65536),
    ?assertEqual(3, maps:get(msg_sn, Packet)).

noise_before_a_frame_is_discarded(_) ->
    {[Packet], <<>>} = jt809_frame:push(<<>>, <<"noise", (frame(4))/binary>>,
                                        8192, 65536),
    ?assertEqual(4, maps:get(msg_sn, Packet)).

bad_crc_frame_is_skipped_then_good_frame_decodes(_) ->
    Bad = corrupt(frame(5)),
    Good = frame(6),
    {[Packet], <<>>} = jt809_frame:push(<<>>, <<Bad/binary, Good/binary>>,
                                        8192, 65536),
    ?assertEqual(6, maps:get(msg_sn, Packet)).

oversized_buffer_fails(_) ->
    ?assertEqual({error, buffer_too_large},
                 jt809_frame:push(<<>>, binary:copy(<<0>>, 10), 8, 8)).

frame(SN) ->
    jt809_codec:encode(#{msg_sn => SN,
                         business_type => 16#1001,
                         gnss_center_id => 16#0133EFB8,
                         version => <<1,0,0>>,
                         encrypt_flag => 0,
                         encrypt_key => 16#270F,
                         body => <<"body", SN:16>>}).

corrupt(Frame) ->
    N = byte_size(Frame),
    <<Prefix:(N - 3)/binary, _:16, 16#5D>> = Frame,
    <<Prefix/binary, 16#00, 16#00, 16#5D>>.

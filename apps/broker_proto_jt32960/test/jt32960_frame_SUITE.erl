%% @doc `jt32960_frame': coalesced frames, split frames, a `##' inside a data
%% unit, noise resync and bounded buffers.
-module(jt32960_frame_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() -> [one_frame_is_returned,
          two_coalesced_frames_are_returned,
          split_frame_is_kept_until_complete,
          noise_before_a_frame_is_discarded,
          body_containing_magic_is_one_frame,
          bad_checksum_frame_is_skipped_then_good_frame_decodes,
          false_magic_with_implausible_length_resyncs,
          oversized_buffer_fails].

init_per_suite(Config) -> Config.
end_per_suite(_) -> ok.
init_per_testcase(_, Config) -> Config.
end_per_testcase(_, _) -> ok.

one_frame_is_returned(_) ->
    Frame = frame(1, <<"body">>),
    {[Packet], <<>>} = jt32960_frame:push(<<>>, Frame, 8192),
    ?assertEqual(16#02, maps:get(msg_id, Packet)).

two_coalesced_frames_are_returned(_) ->
    A = frame(1, <<"aa">>), B = frame(2, <<"bb">>),
    {[PA, PB], <<>>} = jt32960_frame:push(<<>>, <<A/binary, B/binary>>, 8192),
    ?assertEqual(<<"aa">>, maps:get(body, PA)),
    ?assertEqual(<<"bb">>, maps:get(body, PB)).

split_frame_is_kept_until_complete(_) ->
    Frame = frame(3, <<"split-body">>),
    N = byte_size(Frame),
    {[], Rest1} = jt32960_frame:push(<<>>, binary:part(Frame, 0, N div 2), 8192),
    ?assertEqual(N div 2, byte_size(Rest1)),
    {[Packet], <<>>} =
        jt32960_frame:push(Rest1, binary:part(Frame, N div 2, N - N div 2), 8192),
    ?assertEqual(<<"split-body">>, maps:get(body, Packet)).

noise_before_a_frame_is_discarded(_) ->
    {[Packet], <<>>} = jt32960_frame:push(<<>>, <<"noise", (frame(4, <<"x">>))/binary>>,
                                          8192),
    ?assertEqual(<<"x">>, maps:get(body, Packet)).

body_containing_magic_is_one_frame(_) ->
    %% `##' inside the data unit is not a frame start: the length wins.
    Body = <<"##inner##">>,
    Frame = frame(5, Body),
    {[Packet], <<>>} = jt32960_frame:push(<<>>, Frame, 8192),
    ?assertEqual(Body, maps:get(body, Packet)).

bad_checksum_frame_is_skipped_then_good_frame_decodes(_) ->
    Bad = corrupt(frame(6, <<"bad">>)),
    Good = frame(7, <<"good">>),
    {[Packet], <<>>} = jt32960_frame:push(<<>>, <<Bad/binary, Good/binary>>, 8192),
    ?assertEqual(<<"good">>, maps:get(body, Packet)).

false_magic_with_implausible_length_resyncs(_) ->
    False = <<"##", (binary:copy(<<16#FF>>, 22))/binary>>,
    Good = frame(8, <<"after">>),
    {[Packet], <<>>} = jt32960_frame:push(<<>>, <<False/binary, Good/binary>>, 8192),
    ?assertEqual(<<"after">>, maps:get(body, Packet)).

oversized_buffer_fails(_) ->
    ?assertEqual({error, buffer_too_large},
                 jt32960_frame:push(<<>>, binary:copy(<<0>>, 10), 8, 8)).

frame(_N, Body) ->
    jt32960_codec:encode(#{msg_id => 16#02,
                           ask_id => 16#01,
                           vin => <<"123456789">>,
                           encrypt_method => 16#01,
                           body => Body}).

corrupt(Frame) ->
    N = byte_size(Frame),
    <<Prefix:(N - 1)/binary, _:8>> = Frame,
    <<Prefix/binary, 16#00>>.

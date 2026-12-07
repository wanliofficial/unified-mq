%% @doc `jtactive_frame': coalesced chunks, split chunks, a magic inside a body,
%% noise resync and bounded buffers.
-module(jtactive_frame_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() -> [one_chunk_is_returned,
          two_coalesced_chunks_are_returned,
          split_chunk_is_kept_until_complete,
          noise_before_a_chunk_is_discarded,
          body_containing_magic_is_one_chunk,
          false_magic_with_implausible_length_resyncs,
          oversized_buffer_fails].

init_per_suite(Config) -> Config.
end_per_suite(_) -> ok.
init_per_testcase(_, Config) -> Config.
end_per_testcase(_, _) -> ok.

one_chunk_is_returned(_) ->
    Frame = chunk(0, <<"body">>),
    {[Packet], <<>>} = jtactive_frame:push(<<>>, Frame, 131072),
    ?assertEqual(<<"alarm.xlsx">>, maps:get(file_name_trimmed, Packet)).

two_coalesced_chunks_are_returned(_) ->
    A = chunk(0, <<"first">>), B = chunk(5, <<"second">>),
    {[PA, PB], <<>>} = jtactive_frame:push(<<>>, <<A/binary, B/binary>>, 131072),
    ?assertEqual(0, maps:get(offset, PA)),
    ?assertEqual(5, maps:get(offset, PB)).

split_chunk_is_kept_until_complete(_) ->
    Frame = chunk(0, <<"split-attachment">>),
    N = byte_size(Frame),
    {[], Rest1} = jtactive_frame:push(<<>>, binary:part(Frame, 0, N div 2), 131072),
    ?assertEqual(N div 2, byte_size(Rest1)),
    {[Packet], <<>>} =
        jtactive_frame:push(Rest1, binary:part(Frame, N div 2, N - N div 2), 131072),
    ?assertEqual(<<"split-attachment">>, maps:get(body, Packet)).

noise_before_a_chunk_is_discarded(_) ->
    {[Packet], <<>>} =
        jtactive_frame:push(<<>>, <<"noise", (chunk(0, <<"x">>))/binary>>, 131072),
    ?assertEqual(<<"x">>, maps:get(body, Packet)).

body_containing_magic_is_one_chunk(_) ->
    Body = <<16#30,16#31,16#63,16#64, "inside">>,
    Frame = chunk(0, Body),
    {[Packet], <<>>} = jtactive_frame:push(<<>>, Frame, 131072),
    ?assertEqual(Body, maps:get(body, Packet)).

false_magic_with_implausible_length_resyncs(_) ->
    False = <<16#30,16#31,16#63,16#64, (binary:copy(<<0>>, 54))/binary,
              16#FF,16#FF,16#FF,16#FF>>,
    Good = chunk(0, <<"after">>),
    {[Packet], <<>>} = jtactive_frame:push(<<>>, <<False/binary, Good/binary>>, 131072),
    ?assertEqual(<<"after">>, maps:get(body, Packet)).

oversized_buffer_fails(_) ->
    ?assertEqual({error, buffer_too_large},
                 jtactive_frame:push(<<>>, binary:copy(<<0>>, 10), 8, 8)).

chunk(Offset, Body) ->
    jtactive_codec:encode(#{file_name => <<"alarm.xlsx">>,
                            offset => Offset,
                            body => Body}).

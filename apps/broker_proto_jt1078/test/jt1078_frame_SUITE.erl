%% @doc `jt1078_frame': framing back-to-back media packets, split reads, noise
%% resynchronisation, corrupt-length recovery and buffer limits.
-module(jt1078_frame_SUITE).
-compile([export_all, nowarn_export_all]).
-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

all() -> [single_packet,
          two_packets_in_one_chunk,
          packet_across_chunks,
          resyncs_after_noise,
          resyncs_after_bad_data_type,
          reports_more_for_partial_packet,
          magic_split_across_chunks,
          rejects_oversized_buffer].

init_per_suite(Config) -> Config.
end_per_suite(_) -> ok.
init_per_testcase(_, Config) -> Config.
end_per_testcase(_, _) -> ok.

h(S) -> binary:decode_hex(list_to_binary(S)).

-define(VIDEO_P, "3031636481E20001011234567810011000000000000003E8028000280005000001AABB").
-define(BODY, <<0,0,1,16#AA,16#BB>>).

single_packet(_) ->
    {[P], <<>>} = jt1078_frame:push(<<>>, h(?VIDEO_P), 2048, 65536, 6),
    ?assertEqual(?BODY, maps:get(body, P)),
    ?assertEqual(1, maps:get(sn, P)).

two_packets_in_one_chunk(_) ->
    Wire = h(?VIDEO_P),
    {[A, B], <<>>} = jt1078_frame:push(<<>>, <<Wire/binary, Wire/binary>>,
                                       2048, 65536, 6),
    ?assertEqual(?BODY, maps:get(body, A)),
    ?assertEqual(?BODY, maps:get(body, B)).

packet_across_chunks(_) ->
    Wire = h(?VIDEO_P),
    <<First:9/binary, Rest/binary>> = Wire,
    {[], Held} = jt1078_frame:push(<<>>, First, 2048, 65536, 6),
    {[P], <<>>} = jt1078_frame:push(Held, Rest, 2048, 65536, 6),
    ?assertEqual(?BODY, maps:get(body, P)).

resyncs_after_noise(_) ->
    {[P], <<>>} = jt1078_frame:push(<<16#DE,16#AD,16#BE,16#EF>>, h(?VIDEO_P),
                                    2048, 65536, 6),
    ?assertEqual(?BODY, maps:get(body, P)).

resyncs_after_bad_data_type(_) ->
    %% A fake magic whose header claims DataType 5, followed by a good packet.
    Bad = <<16#30,16#31,16#63,16#64, 16#81, 16#80, 0, 0,
            0,0,0,0,0,0, 0, 16#50>>,
    {[P], <<>>} = jt1078_frame:push(<<>>, <<Bad/binary, (h(?VIDEO_P))/binary>>,
                                    2048, 65536, 6),
    ?assertEqual(?BODY, maps:get(body, P)).

reports_more_for_partial_packet(_) ->
    Partial = binary:part(h(?VIDEO_P), 0, 20),
    {[], Held} = jt1078_frame:push(<<>>, Partial, 2048, 65536, 6),
    ?assertEqual(Partial, Held).

magic_split_across_chunks(_) ->
    Wire = h(?VIDEO_P),
    <<Head:3/binary, Rest/binary>> = Wire,
    {[], Tail} = jt1078_frame:push(<<>>, Head, 2048, 65536, 6),
    ?assertEqual(Head, Tail),
    {[P], <<>>} = jt1078_frame:push(Tail, Rest, 2048, 65536, 6),
    ?assertEqual(?BODY, maps:get(body, P)).

rejects_oversized_buffer(_) ->
    Garbage = binary:copy(<<16#AA>>, 64),
    ?assertEqual({error, buffer_too_large},
                 jt1078_frame:push(<<>>, Garbage, 2048, 32, 6)).